//! Authenticated, service-scoped migration transport. Bulk data stays outside the Raft log.
use super::*;
use base64::Engine as _;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
const CHUNK: usize = 1024 * 1024;
#[cfg(test)]
#[path = "cluster_migration_tests.rs"]
mod tests;
impl MigrationRuntime {
    pub fn routes(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/peer/v1/mig/{mid}/{action}", post(handler))
            .with_state(self.clone())
    }
    fn local_transfer(&self, m: &Migration, source: bool) -> Arc<Mutex<LocalTransfer>> {
        self.local
            .entry(m.id.clone())
            .or_insert_with(|| {
                Arc::new(Mutex::new(LocalTransfer {
                    shipper: source.then(|| WalShipper::new(self.data.clone(), m.service, self.node.epoch())),
                    applier: (!source).then(|| ReplicaApplier::new(self.data.clone(), m.service)),
                    copied_blobs: HashMap::new(),
                    frozen: false,
                    final_segment: None,
                    _hold: self.data.holds().hold(m.service),
                }))
            })
            .clone()
    }
    async fn transfer_call(&self, m: &Migration, action: &str, body: Value) -> Result<Vec<u8>, ClusterApiError> {
        let addr = self
            .node
            .nodes()
            .await
            .map_err(store_error)?
            .into_iter()
            .find(|n| n.id == m.from)
            .ok_or_else(|| failure(409, "target_not_ready", "source left cluster"))?
            .advertise_addr;
        let mut body = body;
        body["epoch"] = json!(self.node.epoch().0);
        body["migration"] = json!(m);
        self.node
            .peer_client()
            .ok_or_else(|| failure(503, "migration_unavailable", "peer unavailable"))?
            .post_bytes(
                &addr,
                &format!("/peer/v1/mig/{}/{}", m.id, action),
                body.to_string().into_bytes(),
                Duration::from_secs(30),
            )
            .await
            .map_err(store_error)
    }
    async fn sync_target(
        &self,
        m: &Migration,
        final_sync: bool,
        expected_lsn: Option<Lsn>,
    ) -> Result<Value, ClusterApiError> {
        let local = self.local_transfer(m, false);
        let list = self.transfer_call(m, "blobs", json!({})).await?;
        let list: Value = serde_json::from_slice(&list).map_err(store_error)?;
        let objects = self.data.blob_objects_dir(m.service);
        tokio::fs::create_dir_all(&objects).await.map_err(store_error)?;
        for item in list
            .get("items")
            .and_then(Value::as_array)
            .ok_or_else(|| failure(409, "migration_manifest_invalid", "invalid blob manifest"))?
        {
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| failure(409, "migration_manifest_invalid", "missing blob name"))?;
            let size = item
                .get("size")
                .and_then(Value::as_u64)
                .ok_or_else(|| failure(409, "migration_manifest_invalid", "missing blob size"))?;
            if !rt_store::data::blob_file_name_ok(name) {
                return Err(failure(409, "migration_manifest_invalid", "invalid blob name"));
            }
            if local.lock().copied_blobs.get(name) == Some(&size) {
                continue;
            }
            let tmp = objects.join(format!(".migration-{}-{name}", m.id));
            let mut file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .await
                .map_err(store_error)?;
            let mut offset = 0;
            while offset < size {
                let bytes = self
                    .transfer_call(m, "blob", json!({"name":name,"offset":offset}))
                    .await?;
                let chunk: Value = serde_json::from_slice(&bytes).map_err(store_error)?;
                let body = base64::engine::general_purpose::STANDARD
                    .decode(
                        chunk
                            .get("body")
                            .and_then(Value::as_str)
                            .ok_or_else(|| failure(409, "migration_chunk_invalid", "missing chunk"))?,
                    )
                    .map_err(store_error)?;
                if body.is_empty()
                    || body.len() > CHUNK
                    || offset + body.len() as u64 > size
                    || chunk.get("sha256").and_then(Value::as_str) != Some(Digest::of(&body).hex().as_str())
                {
                    return Err(failure(
                        409,
                        "migration_chunk_invalid",
                        "blob chunk checksum or size mismatch",
                    ));
                }
                file.write_all(&body).await.map_err(store_error)?;
                offset += body.len() as u64;
                self.observe(MigrationObservation::Bytes {
                    kind: "blob",
                    bytes: body.len() as u64,
                });
            }
            file.sync_all().await.map_err(store_error)?;
            drop(file);
            tokio::fs::rename(&tmp, objects.join(name)).await.map_err(store_error)?;
            local.lock().copied_blobs.insert(name.to_owned(), size);
        }
        let applied = local
            .lock()
            .applier
            .as_ref()
            .map_or(Lsn::default(), ReplicaApplier::applied_lsn);
        let bytes = self
            .transfer_call(
                m,
                "data",
                json!({"epoch_applied":applied.epoch.0,"counter":applied.counter,"final":final_sync}),
            )
            .await?;
        let mut copied = 0_u64;
        if !bytes.is_empty() {
            let segment = decode_segment(&bytes)
                .ok_or_else(|| failure(409, "migration_segment_invalid", "invalid database segment"))?;
            copied = segment.pages.len() as u64 * u64::from(segment.page_size);
            let expected = Lsn {
                epoch: segment.epoch,
                counter: segment.to,
            };
            let apply = local.clone();
            tokio::task::spawn_blocking(move || {
                let mut transfer = apply.lock();
                #[expect(clippy::expect_used, reason = "local_transfer initializes the target applier")]
                let applier = transfer.applier.as_mut().expect("target transfer owns applier");
                applier.apply(segment)?;
                if applier.applied_lsn() != expected {
                    return Err(ReplicaError::Invalid("final LSN mismatch"));
                }
                Ok::<(), ReplicaError>(())
            })
            .await
            .map_err(store_error)?
            .map_err(store_error)?;
        }
        let queue = self.transfer_call(m, "queue", json!({"final":final_sync})).await?;
        self.observe(MigrationObservation::Bytes {
            kind: "data",
            bytes: copied,
        });
        self.observe(MigrationObservation::Bytes {
            kind: "queue",
            bytes: queue.len() as u64,
        });
        let queue: Value = serde_json::from_slice(&queue).map_err(store_error)?;
        self.queue.import_service(m.service, queue).await.map_err(store_error)?;
        let applied = local
            .lock()
            .applier
            .as_ref()
            .map_or(Lsn::default(), ReplicaApplier::applied_lsn);
        if final_sync && expected_lsn != Some(applied) {
            return Err(failure(
                409,
                "migration_lsn_mismatch",
                "target did not reach the source frozen LSN",
            ));
        }
        Ok(json!({"bytes":copied,"epoch":applied.epoch.0,"counter":applied.counter}))
    }
    async fn operation(&self, m: &Migration, action: &str, body: &Value) -> Result<Value, ClusterApiError> {
        if action == "queue"
            && body.get("final").and_then(Value::as_bool) == Some(true)
            && !self.local_transfer(m, true).lock().frozen
        {
            return Err(failure(
                409,
                "source_not_frozen",
                "final queue snapshot requires a frozen source",
            ));
        }
        match action {
            "prepare_source" => {
                // Materialize an empty database too: an absent source must not resurrect stale target data.
                self.data.pragma(m.service, "user_version").await.map_err(store_error)?;
                self.local_transfer(m, true);
                let bytes = match tokio::fs::metadata(self.data.db_path(m.service)).await {
                    Ok(metadata) => metadata.len(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                    Err(e) => return Err(store_error(e)),
                };
                let mut required = bytes.saturating_mul(2).saturating_add(64 * 1024 * 1024);
                match tokio::fs::read_dir(self.data.blob_objects_dir(m.service)).await {
                    Ok(mut entries) => {
                        while let Some(entry) = entries.next_entry().await.map_err(store_error)? {
                            if rt_store::data::blob_file_name_ok(&entry.file_name().to_string_lossy()) {
                                required = required.saturating_add(entry.metadata().await.map_err(store_error)?.len());
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(store_error(e)),
                }
                Ok(json!({"required_bytes":required}))
            }
            "prepare" => {
                let db = self.data.db_path(m.service);
                let root = db
                    .parent()
                    .ok_or_else(|| failure(409, "target_not_ready", "invalid data directory"))?;
                tokio::fs::create_dir_all(root).await.map_err(store_error)?;
                let required = body
                    .get("required_bytes")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| failure(409, "target_not_ready", "source size estimate missing"))?;
                let free = crate::wiring::free_disk_bytes(root)
                    .ok_or_else(|| failure(409, "target_not_ready", "target capacity could not be verified"))?;
                if free < required {
                    return Err(failure(409, "target_not_ready", "insufficient target disk capacity"));
                }
                self.queue.set_service_active(m.service, false);
                self.local_transfer(m, false);
                // Force the exact control catalog/artifacts onto B before prewarming.
                let addr = self
                    .node
                    .leader_addr()
                    .ok_or_else(|| failure(503, "not_leader", "no catalog leader"))?;
                let client = self
                    .node
                    .peer_client()
                    .ok_or_else(|| failure(503, "migration_unavailable", "peer unavailable"))?;
                let answer = client
                    .post_bytes(&addr, CATALOG_PATH, b"{}".to_vec(), CATALOG_PULL_TIMEOUT)
                    .await
                    .map_err(store_error)?;
                let hook = self
                    .catalog_hook
                    .get()
                    .ok_or_else(|| failure(409, "target_not_ready", "catalog reload hook is not ready"))?;
                let fetch = |digest: Digest| {
                    let client = client.clone();
                    let addr = addr.clone();
                    async move {
                        match client
                            .get_bytes(&addr, &BLOB_PATH.replace("{sha256}", &digest.hex()))
                            .await
                        {
                            Ok(b) if b.is_empty() && Digest::of(&b) != digest => Fetched::Absent,
                            Ok(b) => Fetched::Bytes(b),
                            Err(_) => Fetched::Failed,
                        }
                    }
                };
                let (_, missing) = apply_catalog(&answer, &self.meta, self.artifacts.as_ref(), &fetch, hook)
                    .await
                    .ok_or_else(|| failure(409, "target_not_ready", "catalog could not be applied"))?;
                if !missing.is_empty() {
                    return Err(failure(409, "target_not_ready", "artifact unavailable"));
                }
                Ok(json!({}))
            }
            "sync" => {
                let expected_lsn = body
                    .get("expected_lsn")
                    .map(|lsn| {
                        let epoch = lsn.get("epoch").and_then(Value::as_u64);
                        let counter = lsn.get("counter").and_then(Value::as_u64);
                        match (epoch, counter) {
                            (Some(epoch), Some(counter)) => Ok(Lsn {
                                epoch: rt_types::cluster::Epoch(epoch),
                                counter,
                            }),
                            _ => Err(failure(409, "migration_manifest_invalid", "invalid final LSN")),
                        }
                    })
                    .transpose()?;
                self.sync_target(
                    m,
                    body.get("final").and_then(Value::as_bool).unwrap_or(false),
                    expected_lsn,
                )
                .await
            }
            "warm" => {
                let hooks = self
                    .hooks
                    .get()
                    .ok_or_else(|| failure(409, "target_not_ready", "executor preparation unavailable"))?;
                (hooks.warm)(m.service)
                    .await
                    .map_err(|e| failure(409, "target_not_ready", e))?;
                Ok(json!({}))
            }
            "freeze" => {
                self.queue.set_service_active(m.service, false);
                self.adapter()?
                    .migration_freeze(
                        m.service,
                        m.expected_generation,
                        Duration::from_millis(u64::from(m.opts.drain_timeout_ms)),
                        Duration::from_millis(u64::from(m.opts.max_hold_ms)),
                    )
                    .await?;
                self.data.set_replica(m.service, true);
                let data = self.data.clone();
                let svc = m.service;
                tokio::task::spawn_blocking(move || data.release(svc))
                    .await
                    .map_err(store_error)?
                    .map_err(store_error)?;
                let transfer = self.local_transfer(m, true);
                let frozen = transfer.clone();
                let lsn = tokio::task::spawn_blocking(move || -> Result<Lsn, ReplicaError> {
                    let mut transfer = frozen.lock();
                    #[expect(clippy::expect_used, reason = "local_transfer initializes the source shipper")]
                    let shipper = transfer.shipper.as_mut().expect("source owns shipper");
                    let segment = if shipper.lsn().counter == 0 {
                        shipper.snapshot()?
                    } else {
                        shipper.incremental()?
                    };
                    let lsn = Lsn {
                        epoch: segment.epoch,
                        counter: segment.to,
                    };
                    transfer.final_segment = Some(segment);
                    transfer.frozen = true;
                    Ok(lsn)
                })
                .await
                .map_err(store_error)?
                .map_err(store_error)?;
                let state = if m.opts.handoff {
                    let hooks = self
                        .hooks
                        .get()
                        .ok_or_else(|| failure(409, "target_not_ready", "executor handoff unavailable"))?;
                    tokio::time::timeout(Duration::from_millis(200), (hooks.export)(m.service))
                        .await
                        .map_err(|_| failure(409, "migration_handoff_timeout", "application state export timed out"))?
                        .map_err(|e| failure(409, "migration_handoff_failed", e))?
                } else {
                    None
                };
                if state.as_ref().is_some_and(|b| b.len() > CHUNK) {
                    return Err(failure(
                        409,
                        "migration_handoff_oversize",
                        "application state exceeds 1 MiB",
                    ));
                }
                Ok(
                    json!({"state":state.map(|b|base64::engine::general_purpose::STANDARD.encode(b)),"lsn":{"epoch":lsn.epoch.0,"counter":lsn.counter}}),
                )
            }
            "handoff" => {
                if let Some(state) = body.get("state").and_then(Value::as_str) {
                    let state = base64::engine::general_purpose::STANDARD
                        .decode(state)
                        .map_err(store_error)?;
                    if state.len() > CHUNK {
                        return Err(failure(
                            409,
                            "migration_handoff_oversize",
                            "application state exceeds 1 MiB",
                        ));
                    }
                    let hooks = self
                        .hooks
                        .get()
                        .ok_or_else(|| failure(409, "target_not_ready", "executor handoff unavailable"))?;
                    (hooks.import)(m.service, state)
                        .await
                        .map_err(|e| failure(409, "migration_handoff_failed", e))?;
                }
                Ok(json!({}))
            }
            "activate" => {
                let p = self
                    .node
                    .migration_authority()
                    .placement(m.service)
                    .ok_or_else(|| failure(409, "placement_changed", "placement absent"))?;
                if p.primary != m.to || p.gen != m.expected_generation + 1 {
                    return Err(failure(409, "placement_changed", "target is not committed owner"));
                }
                self.data.set_replica(m.service, false);
                if self.local.contains_key(&m.id) {
                    let data = self.data.clone();
                    let svc = m.service;
                    tokio::task::spawn_blocking(move || data.release(svc))
                        .await
                        .map_err(store_error)?
                        .map_err(store_error)?;
                }
                self.adapter()?.migration_activate(m.service, p.gen).await?;
                self.queue.set_service_active(m.service, true);
                self.local.remove(&m.id);
                Ok(json!({}))
            }
            "release" => {
                let p = self
                    .node
                    .migration_authority()
                    .placement(m.service)
                    .ok_or_else(|| failure(409, "placement_changed", "placement absent"))?;
                if p.primary != m.to || p.gen != m.expected_generation + 1 {
                    return Err(failure(409, "placement_changed", "release refers to an old placement"));
                }
                self.data.set_replica(m.service, true);
                self.queue.set_service_active(m.service, false);
                self.adapter()?
                    .migration_release(m.service, m.expected_generation)
                    .await?;
                self.local.remove(&m.id);
                Ok(json!({}))
            }
            "resume" => {
                let current = self
                    .node
                    .migration_authority()
                    .migration(&m.id)
                    .ok_or_else(|| failure(409, "placement_changed", "abort not observed"))?;
                if !matches!(current.state, MigrationState::Aborting | MigrationState::Aborted)
                    || self
                        .node
                        .migration_authority()
                        .revoked(m.service, m.expected_generation)
                {
                    return Err(failure(409, "placement_changed", "source resumption is not authorized"));
                }
                let authority = self.node.migration_authority();
                let placement = authority.placement(m.service);
                let primary = placement
                    .as_ref()
                    .map(|p| p.primary.clone())
                    .or_else(|| self.node.leader_id());
                if placement.as_ref().map_or(0, |p| p.gen) != m.expected_generation
                    || primary.as_deref() != Some(m.from.as_str())
                    || authority
                        .active_migrations()
                        .iter()
                        .any(|active| active.service == m.service && active.id != m.id)
                {
                    return Err(failure(
                        409,
                        "placement_changed",
                        "source resumption refers to an old placement",
                    ));
                }
                self.data.set_replica(m.service, false);
                if self.local.contains_key(&m.id) {
                    let data = self.data.clone();
                    let svc = m.service;
                    tokio::task::spawn_blocking(move || data.release(svc))
                        .await
                        .map_err(store_error)?
                        .map_err(store_error)?;
                }
                self.adapter()?
                    .migration_resume(m.service, m.expected_generation)
                    .await?;
                self.queue.set_service_active(m.service, true);
                self.local.remove(&m.id);
                Ok(json!({}))
            }
            "discard" => {
                self.local.remove(&m.id);
                Ok(json!({}))
            }
            "queue" => self.queue.export_service(m.service).await.map_err(store_error),
            "blobs" => {
                let mut items = Vec::new();
                let path = self.data.blob_objects_dir(m.service);
                if path.exists() {
                    let mut entries = tokio::fs::read_dir(path).await.map_err(store_error)?;
                    while let Some(entry) = entries.next_entry().await.map_err(store_error)? {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if !rt_store::data::blob_file_name_ok(&name) {
                            continue;
                        }
                        let metadata = entry.metadata().await.map_err(store_error)?;
                        if !metadata.is_file() {
                            return Err(failure(409, "migration_manifest_invalid", "blob object is not a file"));
                        }
                        items.push(json!({"name":name,"size":metadata.len()}));
                    }
                }
                Ok(json!({"items":items}))
            }
            "blob" => {
                let name = body
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| rt_store::data::blob_file_name_ok(name))
                    .ok_or_else(|| failure(400, "invalid_blob", "invalid object name"))?;
                let offset = body
                    .get("offset")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| failure(400, "invalid_blob", "missing offset"))?;
                let mut file = tokio::fs::File::open(self.data.blob_objects_dir(m.service).join(name))
                    .await
                    .map_err(store_error)?;
                file.seek(std::io::SeekFrom::Start(offset)).await.map_err(store_error)?;
                let mut bytes = vec![0; CHUNK];
                let n = file.read(&mut bytes).await.map_err(store_error)?;
                bytes.truncate(n);
                Ok(
                    json!({"sha256":Digest::of(&bytes).hex(),"body":base64::engine::general_purpose::STANDARD.encode(bytes)}),
                )
            }
            _ => Err(failure(
                404,
                "migration_peer_route_not_found",
                "unknown migration operation",
            )),
        }
    }
}
// Checked only after acquiring the service operation lock: a queued request may
// have crossed an abort, cutover, or coordinator change while waiting.
fn action_in_phase(action: &str, state: MigrationState, final_sync: bool) -> bool {
    use MigrationState::*;
    match action {
        "prepare_source" | "prepare" => state == Preparing,
        "sync" => {
            if final_sync {
                state == FinalSync
            } else {
                matches!(state, CopyingData | CatchingUp)
            }
        }
        "data" | "queue" | "blobs" | "blob" => {
            if final_sync {
                state == FinalSync
            } else {
                matches!(state, CopyingData | CatchingUp | FinalSync)
            }
        }
        "warm" => state == Warming,
        "freeze" => state == Freezing,
        "handoff" => state == FinalSync,
        "activate" | "release" => matches!(state, Flipping | Committed),
        "resume" | "discard" => matches!(state, Aborting | Aborted | Failed),
        _ => false,
    }
}

async fn handler(
    State(runtime): State<Arc<MigrationRuntime>>,
    AxPath((mid, action)): AxPath<(String, String)>,
    req: AxRequest,
) -> axum::response::Response {
    let Some(peer) = req
        .extensions()
        .get::<PeerSan>()
        .and_then(|san| san.0.as_deref())
        .and_then(|san| san.strip_prefix("node-")?.strip_suffix(".rt-cluster"))
        .map(str::to_owned)
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 2 * CHUNK).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let Ok(body) = serde_json::from_slice::<Value>(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(requested) = serde_json::from_value::<Migration>(body.get("migration").cloned().unwrap_or(Value::Null))
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // A successful leader proposal guarantees local application, not application
    // on this peer. Never execute an operation against an older ownership revision.
    let known = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let known = runtime.node.migration_authority().migration(&mid);
            if known.as_ref().is_some_and(|m| m.revision >= requested.revision) {
                return known;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .ok()
    .flatten();
    let Some(m) = known else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"error":"migration is not committed here"})),
        )
            .into_response();
    };
    let transfer = matches!(action.as_str(), "data" | "queue" | "blobs" | "blob");
    let allowed = if transfer {
        peer == m.to || runtime.node.leader_id().as_deref() == Some(peer.as_str())
    } else {
        runtime.node.leader_id().as_deref() == Some(peer.as_str())
    };
    if !allowed
        || requested.id != mid
        || requested.service != m.service
        || requested.from != m.from
        || requested.to != m.to
        || requested.expected_generation != m.expected_generation
        || body.get("epoch").and_then(Value::as_u64) != Some(runtime.node.epoch().0)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let operation = runtime
        .operations
        .entry(m.service)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    let _operation = operation.lock().await;
    let final_sync = body.get("final").and_then(Value::as_bool).unwrap_or(false);
    let Some(mut m) = runtime.node.migration_authority().migration(&mid) else {
        return StatusCode::CONFLICT.into_response();
    };
    // The coordinator advances the phase through the log and calls this peer at once; this replica may
    // still be behind. Give replication a bounded moment before refusing an operation as out of phase.
    let replication_deadline = std::time::Instant::now() + Duration::from_secs(2);
    while !action_in_phase(&action, m.state, final_sync)
        && !m.state.terminal()
        && std::time::Instant::now() < replication_deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
        match runtime.node.migration_authority().migration(&mid) {
            Some(next) => m = next,
            None => return StatusCode::CONFLICT.into_response(),
        }
    }
    // Authorization is also time-sensitive; the original check preceded an await.
    let allowed_now = if transfer {
        peer == m.to || runtime.node.leader_id().as_deref() == Some(peer.as_str())
    } else {
        runtime.node.leader_id().as_deref() == Some(peer.as_str())
    };
    if !allowed_now || body.get("epoch").and_then(Value::as_u64) != Some(runtime.node.epoch().0) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let own = runtime.node.view().node_id;
    let source = matches!(
        action.as_str(),
        "prepare_source" | "freeze" | "release" | "resume" | "data" | "queue" | "blobs" | "blob"
    );
    if (source && own != m.from) || (!source && own != m.to) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !action_in_phase(
        &action,
        m.state,
        body.get("final").and_then(Value::as_bool).unwrap_or(false),
    ) {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"error":"migration operation is not valid in the current phase"})),
        )
            .into_response();
    }
    if action == "data" {
        let local = runtime.local_transfer(&m, true);
        let svc = m.service;
        let data = runtime.data.clone();
        if body.get("final").and_then(Value::as_bool) == Some(true) && !local.lock().frozen {
            return (
                StatusCode::CONFLICT,
                axum::Json(json!({"error":"final database delta requires a frozen source"})),
            )
                .into_response();
        }
        if body.get("final").and_then(Value::as_bool) == Some(true) {
            let transfer = local.lock();
            return match transfer.final_segment.as_ref() {
                Some(segment) => (StatusCode::OK, encode_segment(segment)).into_response(),
                None => (
                    StatusCode::CONFLICT,
                    axum::Json(json!({"error":"source final segment is unavailable"})),
                )
                    .into_response(),
            };
        }
        let epoch = body.get("epoch_applied").and_then(Value::as_u64).unwrap_or(0);
        let counter = body.get("counter").and_then(Value::as_u64).unwrap_or(0);
        let out = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, ReplicaError> {
            match std::fs::metadata(data.db_path(svc)) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(e.into()),
            }
            let mut transfer = local.lock();
            #[expect(clippy::expect_used, reason = "local_transfer initializes the source shipper")]
            let shipper = transfer.shipper.as_mut().expect("source transfer owns shipper");
            let lsn = shipper.lsn();
            let segment = if lsn.counter > 0 && epoch == lsn.epoch.0 && counter == lsn.counter {
                shipper.incremental()?
            } else {
                shipper.snapshot()?
            };
            Ok(encode_segment(&segment))
        })
        .await;
        return match out {
            Ok(Ok(bytes)) => (StatusCode::OK, bytes).into_response(),
            _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
    }
    match runtime.operation(&m, &action, &body).await {
        Ok(value) => axum::Json(value).into_response(),
        Err(e) => (
            StatusCode::from_u16(e.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            axum::Json(json!({"error":e.message,"code":e.code})),
        )
            .into_response(),
    }
}
