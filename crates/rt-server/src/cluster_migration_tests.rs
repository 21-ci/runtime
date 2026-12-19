use super::*;
use rt_store::{LocalArtifactStore, NewMessage, QueueStore};
use rt_types::{CompileMode, NewService, NewTenant, NewVersion, RuntimeKind, ServiceConfig};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_balance_does_not_replay_owner_or_invent_placement() {
    let (a, _b) = pair().await;
    let service = a.service().await;
    // Unplaced services are not balance candidates, even on a healthy leader.
    a.runtime.balance_once().await;
    a.runtime.balance_once().await;
    assert!(a.runtime.node.migration_authority().migrations(service).is_empty());
    assert!(a.runtime.node.migration_authority().placement(service).is_none());
    assert!(a.adapter.admit_service(service).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn freeze_waits_for_response_lifetime_and_abort_restores_admission() {
    let (a, _b) = pair().await;
    let service = a.service().await;
    let stream = rt_obs::ActiveStreamGuard::new(service);
    let error = a
        .adapter
        .migration_freeze(service, 0, Duration::from_millis(20), Duration::from_millis(50))
        .await
        .unwrap_err();
    assert_eq!(error.code, "drain_timeout");
    drop(stream);
    a.adapter.migration_resume(service, 0).await.unwrap();
    assert!(a.adapter.admit_service(service).await.is_ok());
    a.adapter
        .migration_freeze(service, 0, Duration::from_millis(20), Duration::from_millis(50))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_copy_budget_stops_after_accounting_actual_bytes() {
    let (a, b) = pair().await;
    let service = a.service().await;
    let migration = pending(&a, &b, service);
    a.runtime
        .command(MigrationCommand::Start {
            migration: migration.clone(),
        })
        .await
        .unwrap();
    a.runtime.copy_budgets.insert(migration.id.clone(), 8);
    let error = a.runtime.progress(&migration.id, 9, 0).await.unwrap_err();
    assert_eq!(error.code, "migration_copy_budget");
    assert_eq!(
        a.runtime.record(service, &migration.id).unwrap().progress.bytes_copied,
        9
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_freeze_rechecks_abort_after_service_lock() {
    let (a, b) = pair().await;
    let service = a.service().await;
    let mut m = pending(&a, &b, service);
    a.runtime
        .command(MigrationCommand::Start { migration: m.clone() })
        .await
        .unwrap();
    for state in [
        MigrationState::Preparing,
        MigrationState::CopyingData,
        MigrationState::CatchingUp,
        MigrationState::Warming,
        MigrationState::Freezing,
    ] {
        m = a.runtime.transition(&m.id, state, None, None).await.unwrap();
    }
    let operation = a
        .runtime
        .operations
        .entry(service)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    let guard = operation.lock().await;
    let freeze = request(&a.runtime, &m, "freeze", Some(&m.from), json!({}));
    tokio::pin!(freeze);
    // Poll the handler into the held service lock, without timing assumptions.
    tokio::select! {
        biased;
        response = &mut freeze => panic!("freeze bypassed operation lock: {}", response.status()),
        _ = async {} => {}
    }
    a.runtime
        .transition(&m.id, MigrationState::Aborting, None, None)
        .await
        .unwrap();
    drop(guard);
    assert_eq!(freeze.await.status(), StatusCode::CONFLICT);
    assert!(a.adapter.admit_service(service).await.is_ok());
    a.runtime.abort(&m.id).await.unwrap();
    assert_eq!(a.runtime.record(service, &m.id).unwrap().state, MigrationState::Aborted);
    assert_eq!(
        request(&a.runtime, &m, "freeze", Some(&m.from), json!({}))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert!(a.adapter.admit_service(service).await.is_ok());
}

#[test]
fn peer_phase_guard_allows_sync_and_cleanup_replay_only_in_safe_phases() {
    use MigrationState::*;
    for state in [Aborting, Aborted, Failed, Flipping, Committed] {
        for action in [
            "freeze",
            "warm",
            "prepare",
            "prepare_source",
            "sync",
            "handoff",
            "data",
            "queue",
            "blobs",
            "blob",
        ] {
            assert!(!action_in_phase(action, state, false), "{action} in {state:?}");
        }
    }
    for state in [CopyingData, CatchingUp] {
        assert!(action_in_phase("sync", state, false));
        assert!(action_in_phase("data", state, false));
        assert!(!action_in_phase("sync", state, true));
    }
    assert!(action_in_phase("sync", FinalSync, true));
    assert!(!action_in_phase("sync", FinalSync, false));
    for state in [Aborting, Aborted, Failed] {
        assert!(action_in_phase("resume", state, false));
        assert!(action_in_phase("discard", state, false));
        assert!(!action_in_phase("release", state, false));
    }
    for state in [Flipping, Committed] {
        assert!(action_in_phase("activate", state, false));
        assert!(action_in_phase("release", state, false));
        assert!(!action_in_phase("resume", state, false));
    }
    assert!(action_in_phase("freeze", Freezing, false));
    assert!(action_in_phase("warm", Warming, false));
    assert!(action_in_phase("handoff", FinalSync, false));
}

struct Host {
    runtime: Arc<MigrationRuntime>,
    adapter: Arc<ClusterAdapter>,
    addr: SocketAddr,
    _dir: tempfile::TempDir,
}
impl Host {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cfg = rt_config::ClusterConfig {
            peer_listen: "127.0.0.1:0".into(),
            allow_loopback: true,
            ..Default::default()
        };
        let node = ClusterNode::open(dir.path(), &cfg).await.unwrap();
        let adapter = Arc::new(ClusterAdapter::new(node.clone(), dir.path(), "127.0.0.1:0"));
        let data = LocalServiceData::open(rt_store::DataConfig::new(dir.path().join("data"))).unwrap();
        let queue = SqliteQueueStore::open(&dir.path().join("queue.db"), 3).unwrap();
        let meta = SqliteMetaStore::open(&dir.path().join("meta.db")).unwrap();
        let artifacts: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("artifacts")).unwrap();
        let runtime = MigrationRuntime::new(&adapter, data.clone(), queue.clone(), meta.clone(), artifacts.clone());
        adapter.queue.set(queue).ok().unwrap();
        runtime.catalog_hook.set(Arc::new(|| Box::pin(async {}))).ok().unwrap();
        runtime
            .hooks
            .set(MigrationHooks {
                warm: Arc::new(|_| Box::pin(async { Ok(()) })),
                export: Arc::new(|_| Box::pin(async { Ok(Some(b"state".to_vec())) })),
                import: Arc::new(|_, state| {
                    Box::pin(async move {
                        if state == b"state" {
                            Ok(())
                        } else {
                            Err("wrong state".into())
                        }
                    })
                }),
            })
            .ok()
            .unwrap();
        let routes = peer_routes(
            node.clone(),
            data,
            artifacts,
            meta,
            Arc::new(ReplicationSync::new(adapter.clone(), runtime.meta.clone())),
            Router::new(),
            Router::new(),
        )
        .merge(runtime.routes())
        .merge(adapter.data_plane_routes());
        let addr = node
            .serve_peers_with("127.0.0.1:0".parse().unwrap(), routes)
            .await
            .unwrap();
        Self {
            runtime,
            adapter,
            addr,
            _dir: dir,
        }
    }
    async fn service(&self) -> ServiceId {
        let r = &self.runtime;
        let tenant = r
            .meta
            .create_tenant(NewTenant {
                name: "migration-test".into(),
                plan: "free".into(),
                overrides: None,
            })
            .await
            .unwrap();
        let svc = r
            .meta
            .create_service(
                TenantScope::Tenant(tenant.id),
                tenant.id,
                NewService {
                    slug: "migration-test".into(),
                    runtime: RuntimeKind::Deno,
                    name: None,
                    profile: None,
                    environment: rt_types::DEFAULT_ENVIRONMENT.into(),
                    project: rt_types::DEFAULT_PROJECT.into(),
                    config: ServiceConfig::default(),
                },
            )
            .await
            .unwrap();
        let digest = r
            .artifacts
            .put(bytes::Bytes::from_static(b"export default {};"))
            .await
            .unwrap();
        let version = r
            .meta
            .add_version(
                svc.id,
                NewVersion {
                    source_digest: digest,
                    compile: CompileMode::Lazy,
                },
            )
            .await
            .unwrap();
        r.meta.set_live(svc.id, version.number, None).await.unwrap();
        let id = svc.id;
        self.adapter
            .services
            .set(Arc::new(ArcSwap::from_pointee(HashMap::from([(id, Arc::new(svc))]))))
            .ok()
            .unwrap();
        id
    }
}
async fn pair() -> (Host, Host) {
    let a = Host::new().await;
    a.runtime
        .node
        .create(CreateClusterRequest {
            name: "migration-test".into(),
            advertise_addr: a.addr.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    a.adapter.refresh_mode();
    let b = Host::new().await;
    let token = a
        .runtime
        .node
        .issue_token(JoinTokenRequest {
            role: NodeRole::Replica,
            ttl_secs: Some(900),
        })
        .await
        .unwrap()
        .token;
    b.runtime
        .node
        .join(JoinClusterRequest {
            token,
            address: Some(a.addr.to_string()),
            advertise_addr: b.addr.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    b.adapter.refresh_mode();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if a.runtime
                .node
                .nodes()
                .await
                .unwrap()
                .iter()
                .any(|node| node.id == b.adapter.node_id && node.state == rt_types::cluster::NodeState::Up)
                && b.runtime.node.leader_id().is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    (a, b)
}
fn pending(a: &Host, b: &Host, service: ServiceId) -> Migration {
    Migration {
        id: migration_id(),
        service,
        from: a.adapter.node_id.clone(),
        to: b.adapter.node_id.clone(),
        state: MigrationState::Pending,
        revision: 0,
        expected_generation: 0,
        started_at: now(),
        updated_at: now(),
        opts: MigrationOptions {
            handoff: true,
            ..Default::default()
        },
        progress: MigrationProgress::default(),
        pause_ms: None,
        error: None,
    }
}
async fn request(
    r: &Arc<MigrationRuntime>,
    m: &Migration,
    action: &str,
    peer: Option<&str>,
    mut body: Value,
) -> Response<Body> {
    body["migration"] = json!(m);
    body["epoch"] = json!(r.node.epoch().0);
    let mut req = AxRequest::builder()
        .method("POST")
        .uri(format!("/peer/v1/mig/{}/{}", m.id, action))
        .body(Body::from(body.to_string()))
        .unwrap();
    if let Some(peer) = peer {
        req.extensions_mut()
            .insert(PeerSan(Some(format!("node-{peer}.rt-cluster"))));
    }
    r.routes().oneshot(req).await.unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_copies_data_queue_and_handoff_then_fences_source() {
    let (a, b) = pair().await;
    let service = a.service().await;
    a.runtime.data.pragma(service, "user_version").await.unwrap();
    let objects = a.runtime.data.blob_objects_dir(service);
    tokio::fs::create_dir_all(&objects).await.unwrap();
    let blob_name = "a-b-c";
    tokio::fs::write(objects.join(blob_name), b"migration blob")
        .await
        .unwrap();
    a.runtime
        .queue
        .enqueue(service, NewMessage::new(bytes::Bytes::from_static(b"queued")))
        .await
        .unwrap();
    let m = pending(&a, &b, service);
    a.runtime
        .command(MigrationCommand::Start { migration: m.clone() })
        .await
        .unwrap();
    if let Err(error) = a.runtime.drive(&m.id, false).await {
        // The replica may not yet have applied Flip when activation first arrives.
        // The durable Flipping state must be recoverable, never rolled back.
        assert_eq!(error.code, "migration_store_error");
        tokio::time::timeout(Duration::from_secs(5), async {
            while a.runtime.record(service, &m.id).ok().map(|r| r.state) != Some(MigrationState::Flipping) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            while b.runtime.node.migration_authority().placement(service).is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        a.runtime.drive(&m.id, true).await.unwrap();
    }
    let committed = a.runtime.record(service, &m.id).unwrap();
    assert_eq!(committed.state, MigrationState::Committed);
    assert!(!a.runtime.manages(service));
    assert_eq!(
        a.runtime.node.migration_authority().placement(service).unwrap().primary,
        m.to
    );
    assert!(a.adapter.admit_service(service).await.is_err());
    assert!(b.adapter.admit_service(service).await.is_ok());
    assert_eq!(
        b.runtime.queue.lease(service, 1, Duration::from_secs(5)).await.unwrap()[0].body,
        bytes::Bytes::from_static(b"queued")
    );
    assert_eq!(
        a.runtime
            .control(Some(service), MigrationAction::Abort(m.id.clone()))
            .await
            .unwrap_err()
            .code,
        "migration_committed"
    );
    assert_eq!(
        a.runtime
            .control(Some(service), MigrationAction::Get(m.id.clone()))
            .await
            .unwrap()["state"],
        "committed"
    );
    assert_eq!(a.adapter.placement_status().await.unwrap()["items"][0]["gen"], 1);
    assert_eq!(
        tokio::fs::read(b.runtime.data.blob_objects_dir(service).join(blob_name))
            .await
            .unwrap(),
        b"migration blob"
    );
    let rollback = a
        .runtime
        .control(Some(service), MigrationAction::Rollback(m.id.clone()))
        .await
        .unwrap();
    let rollback_id = rollback["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let record = a.runtime.record(service, rollback_id).unwrap();
            if record.state.terminal() {
                assert_eq!(record.state, MigrationState::Committed, "{record:?}");
                break;
            }
            a.runtime.spawn(rollback_id.to_owned(), true);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        a.runtime.node.migration_authority().placement(service).unwrap().primary,
        m.from
    );
    assert!(a.adapter.admit_service(service).await.is_ok());
    assert!(b.adapter.admit_service(service).await.is_err());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_replication_reports_only_verified_generations() {
    let (a, b) = pair().await;
    let service = a.service().await;
    a.runtime.data.pragma(service, "user_version").await.unwrap();
    let svc = a
        .runtime
        .meta
        .get_service(TenantScope::Operator, service)
        .await
        .unwrap()
        .unwrap();
    let services = Arc::new(ArcSwap::from_pointee(HashMap::from([(service, Arc::new(svc))])));
    b.adapter.services.set(services.clone()).ok().unwrap();
    let task = tokio::spawn(run_replication(
        b.adapter.clone(),
        b.runtime.data.clone(),
        services,
        b.runtime.meta.clone(),
        b.runtime.artifacts.clone(),
        Arc::new(|| Box::pin(async {})),
    ));
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reports = a.adapter.placement_status().await.unwrap();
            if reports["items"][0]["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["node"] == b.adapter.node_id && item["status"] == "data_synced_cold")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(b
        .runtime
        .meta
        .get_service(TenantScope::Operator, service)
        .await
        .unwrap()
        .is_some());
    b.adapter.is_warm.set(Arc::new(|_| true)).ok().unwrap();
    let reports = a.adapter.placement_status().await.unwrap();
    assert!(reports["items"][0]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["node"] == b.adapter.node_id && item["status"] == "cached_ready"));
    task.abort();
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_aborts_before_flip_and_restores_admission() {
    let (a, b) = pair().await;
    let service = a.service().await;
    let m = pending(&a, &b, service);
    a.runtime
        .command(MigrationCommand::Start { migration: m.clone() })
        .await
        .unwrap();
    a.runtime
        .transition(&m.id, MigrationState::Preparing, None, None)
        .await
        .unwrap();
    a.runtime.drive(&m.id, true).await.unwrap();
    assert_eq!(a.runtime.record(service, &m.id).unwrap().state, MigrationState::Failed);
    assert!(a.adapter.admit_service(service).await.is_ok());
    assert_eq!(
        a.runtime
            .control(Some(service), MigrationAction::Rollback(m.id))
            .await
            .unwrap_err()
            .code,
        "migration_not_committed"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn placement_configuration_and_dry_run_validate_without_starting() {
    let (a, b) = pair().await;
    let service = a.service().await;
    let runtime = &a.runtime;
    let request = |to: String| {
        MigrationAction::Create(MigrationRequest {
            to,
            opts: MigrationOptions {
                dry_run: true,
                ..Default::default()
            },
        })
    };
    assert_eq!(
        runtime
            .control(Some(service), request("unknown".into()))
            .await
            .unwrap_err()
            .code,
        "invalid_target"
    );
    assert_eq!(
        runtime
            .control(Some(service), request(a.adapter.node_id.clone()))
            .await
            .unwrap_err()
            .code,
        "invalid_target"
    );
    assert_eq!(
        runtime.control(None, MigrationAction::List).await.unwrap_err().code,
        "invalid_service"
    );
    assert_eq!(
        runtime
            .control(Some(ServiceId::new()), MigrationAction::List)
            .await
            .unwrap_err()
            .code,
        "service_not_found"
    );
    assert_eq!(
        runtime
            .control(
                Some(service),
                MigrationAction::Configure {
                    standbys: Some(vec![a.adapter.node_id.clone()]),
                    pinned: None,
                }
            )
            .await
            .unwrap_err()
            .code,
        "invalid_target"
    );
    runtime
        .control(
            Some(service),
            MigrationAction::Configure {
                standbys: Some(vec![b.adapter.node_id.clone(), b.adapter.node_id.clone()]),
                pinned: Some(true),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        runtime
            .control(Some(service), request(b.adapter.node_id.clone()))
            .await
            .unwrap_err()
            .code,
        "service_pinned"
    );
    runtime
        .control(
            Some(service),
            MigrationAction::Configure {
                standbys: None,
                pinned: Some(false),
            },
        )
        .await
        .unwrap();
    let check = runtime
        .control(Some(service), request(b.adapter.node_id.clone()))
        .await
        .unwrap();
    assert!(check["checks"]
        .as_array()
        .unwrap()
        .iter()
        .all(|check| check["ok"] == true));
    assert_eq!(
        runtime.control(Some(service), MigrationAction::List).await.unwrap()["items"],
        json!([])
    );
    assert_eq!(
        runtime
            .control(Some(service), MigrationAction::Get("missing".into()))
            .await
            .unwrap_err()
            .code,
        "migration_not_found"
    );
    let placement = runtime.control(None, MigrationAction::Placements).await.unwrap();
    assert_eq!(placement["items"][0]["standbys"], json!([b.adapter.node_id]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_authorization_and_transfer_errors() {
    let (a, b) = pair().await;
    let service = a.service().await;
    let m = pending(&a, &b, service);
    a.runtime
        .command(MigrationCommand::Start { migration: m.clone() })
        .await
        .unwrap();
    for peer in [None, Some("outsider")] {
        assert_eq!(
            request(&a.runtime, &m, "queue", peer, json!({})).await.status(),
            StatusCode::FORBIDDEN
        );
    }
    a.runtime
        .transition(&m.id, MigrationState::Preparing, None, None)
        .await
        .unwrap();
    a.runtime
        .transition(&m.id, MigrationState::CopyingData, None, None)
        .await
        .unwrap();
    assert_eq!(
        request(&a.runtime, &m, "queue", Some(&m.to), json!({})).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        request(&a.runtime, &m, "data", Some(&m.to), json!({"final":true}))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        request(&a.runtime, &m, "queue", Some(&m.to), json!({"final":true}))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        request(
            &a.runtime,
            &m,
            "blob",
            Some(&m.to),
            json!({"name":"../escape","offset":0})
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(&a.runtime, &m, "prepare", Some(&m.from), json!({}))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut forged = m.clone();
    forged.service = ServiceId::new();
    assert_eq!(
        request(&a.runtime, &forged, "queue", Some(&m.to), json!({}))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        b.runtime
            .operation(
                &m,
                "handoff",
                &json!({"state":base64::engine::general_purpose::STANDARD.encode(b"wrong")})
            )
            .await
            .unwrap_err()
            .code,
        "migration_handoff_failed"
    );
    assert_eq!(
        b.runtime
            .operation(
                &m,
                "handoff",
                &json!({"state":base64::engine::general_purpose::STANDARD.encode(vec![0; CHUNK + 1])})
            )
            .await
            .unwrap_err()
            .code,
        "migration_handoff_oversize"
    );
    assert_eq!(
        b.runtime
            .operation(&m, "handoff", &json!({"state":"!"}))
            .await
            .unwrap_err()
            .code,
        "migration_store_error"
    );
    assert_eq!(
        b.runtime
            .operation(&m, "unrecognized", &json!({}))
            .await
            .unwrap_err()
            .code,
        "migration_peer_route_not_found"
    );
    assert_eq!(
        a.runtime.operation(&m, "release", &json!({})).await.unwrap_err().code,
        "placement_changed"
    );
    assert_eq!(
        b.runtime.operation(&m, "activate", &json!({})).await.unwrap_err().code,
        "placement_changed"
    );
    assert_eq!(
        b.runtime.operation(&m, "prepare", &json!({})).await.unwrap_err().code,
        "target_not_ready"
    );
    assert_eq!(
        b.runtime
            .operation(&m, "sync", &json!({"expected_lsn":{}}))
            .await
            .unwrap_err()
            .code,
        "migration_manifest_invalid"
    );
    assert_eq!(
        a.runtime.operation(&m, "resume", &json!({})).await.unwrap_err().code,
        "placement_changed"
    );
    a.runtime
        .control(Some(service), MigrationAction::Abort(m.id.clone()))
        .await
        .unwrap();
    assert_eq!(
        a.runtime
            .control(Some(service), MigrationAction::Abort(m.id.clone()))
            .await
            .unwrap()["state"],
        "aborted"
    );
    assert_eq!(
        request(&a.runtime, &m, "queue", Some(&m.to), json!({})).await.status(),
        StatusCode::CONFLICT
    );
}
