//! Leader-driven per-service migration. The irreversible boundary is a single Raft Flip command.
use super::*;
use rt_api::cluster::migration_api::MigrationAction;
use rt_cluster::raft::migration::MigrationCommand;
use rt_store::{MetaStore, ServiceDataStore, SqliteQueueStore, TenantScope};
use rt_types::migration::{
    Migration, MigrationOptions, MigrationProgress, MigrationRequest, MigrationState, ServicePlacement,
};
use std::sync::Weak;

#[path = "cluster_migration_peer.rs"]
mod transfer;

type HookFuture<T> = std::pin::Pin<Box<dyn Future<Output = Result<T, String>> + Send>>;
/// Executor hooks are installed by wiring; preparation must not admit tenant traffic.
pub struct MigrationHooks {
    pub warm: Arc<dyn Fn(ServiceId) -> HookFuture<()> + Send + Sync>,
    pub export: Arc<dyn Fn(ServiceId) -> HookFuture<Option<Vec<u8>>> + Send + Sync>,
    pub import: Arc<dyn Fn(ServiceId, Vec<u8>) -> HookFuture<()> + Send + Sync>,
}
/// Bounded-label observation events for the node's existing Prometheus registry.
pub enum MigrationObservation {
    Phase { phase: MigrationState, seconds: f64 },
    Pause { seconds: f64 },
    Result { result: &'static str },
    Bytes { kind: &'static str, bytes: u64 },
    Catchup,
}
struct LocalTransfer {
    shipper: Option<WalShipper>,
    applier: Option<ReplicaApplier>,
    copied_blobs: HashMap<String, u64>,
    frozen: bool,
    final_segment: Option<Segment>,
    _hold: rt_store::snapshot::ServiceHold,
}
pub struct MigrationRuntime {
    adapter: Weak<ClusterAdapter>,
    node: ClusterNode,
    data: Arc<LocalServiceData>,
    queue: Arc<SqliteQueueStore>,
    meta: Arc<SqliteMetaStore>,
    artifacts: Arc<dyn ArtifactStore>,
    local: DashMap<String, Arc<Mutex<LocalTransfer>>>,
    running: DashMap<String, ()>,
    copy_budgets: DashMap<String, u64>,
    operations: DashMap<ServiceId, Arc<tokio::sync::Mutex<()>>>,
    phase_started: DashMap<String, Instant>,
    pub observer: OnceLock<Arc<dyn Fn(MigrationObservation) + Send + Sync>>,
    pub hooks: OnceLock<MigrationHooks>,
    pub catalog_hook: OnceLock<CatalogHook>,
}
fn failure(status: u16, code: &'static str, message: impl Into<String>) -> ClusterApiError {
    ClusterApiError::new(status, code, message)
}
fn store_error(e: impl std::fmt::Display) -> ClusterApiError {
    failure(500, "migration_store_error", e.to_string())
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
fn migration_id() -> String {
    let mut bytes = rand::random::<[u8; 16]>();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}
impl MigrationRuntime {
    pub fn new(
        adapter: &Arc<ClusterAdapter>,
        data: Arc<LocalServiceData>,
        queue: Arc<SqliteQueueStore>,
        meta: Arc<SqliteMetaStore>,
        artifacts: Arc<dyn ArtifactStore>,
    ) -> Arc<Self> {
        Arc::new(Self {
            adapter: Arc::downgrade(adapter),
            node: adapter.node.clone(),
            data,
            queue,
            meta,
            artifacts,
            local: DashMap::new(),
            running: DashMap::new(),
            copy_budgets: DashMap::new(),
            operations: DashMap::new(),
            phase_started: DashMap::new(),
            observer: OnceLock::new(),
            hooks: OnceLock::new(),
            catalog_hook: OnceLock::new(),
        })
    }
    fn observe(&self, event: MigrationObservation) {
        if let Some(observer) = self.observer.get() {
            observer(event);
        }
    }
    async fn progress(&self, id: &str, bytes: u64, lag_ms: u64) -> Result<(), ClusterApiError> {
        let m = self
            .node
            .migration_authority()
            .migration(id)
            .ok_or_else(|| failure(404, "migration_not_found", "migration not found"))?;
        let exhausted = self
            .copy_budgets
            .get(id)
            .is_some_and(|budget| m.progress.bytes_copied.saturating_add(bytes) > *budget);
        let progress = MigrationProgress {
            bytes_copied: m.progress.bytes_copied.saturating_add(bytes),
            bytes_total: m
                .progress
                .bytes_total
                .max(m.progress.bytes_copied.saturating_add(bytes)),
            lag_bytes: bytes,
            lag_ms,
        };
        self.command(MigrationCommand::Progress {
            id: id.into(),
            expected_revision: m.revision,
            progress,
            now_ms: now(),
        })
        .await?;
        if exhausted {
            return Err(failure(409, "migration_copy_budget", "automatic copy budget exhausted"));
        }
        Ok(())
    }

    pub fn manages(&self, service: ServiceId) -> bool {
        let authority = self.node.migration_authority();
        authority.migrations(service).iter().any(|m| !m.state.terminal())
    }
    fn adapter(&self) -> Result<Arc<ClusterAdapter>, ClusterApiError> {
        self.adapter
            .upgrade()
            .ok_or_else(|| failure(503, "migration_unavailable", "node is shutting down"))
    }
    fn record(&self, service: ServiceId, id: &str) -> Result<Migration, ClusterApiError> {
        self.node
            .migration_authority()
            .migration(id)
            .filter(|m| m.service == service)
            .ok_or_else(|| failure(404, "migration_not_found", "migration not found"))
    }
    async fn command(&self, command: MigrationCommand) -> Result<(), ClusterApiError> {
        self.node.migration_command(command).await.map_err(|e| {
            let code = match &e {
                ClusterError::Invalid(s) if s == "migration_in_progress" => "migration_in_progress",
                ClusterError::Invalid(s) if s == "service_pinned" => "service_pinned",
                ClusterError::Invalid(s) if s == "placement_changed" => "placement_changed",
                ClusterError::Invalid(s) if s == "migration_revision_changed" => "migration_revision_changed",
                _ => "migration_conflict",
            };
            match e {
                ClusterError::NoQuorum => failure(412, "cluster_degraded", "cluster has no quorum"),
                ClusterError::NotLeader { .. } => failure(503, "not_leader", "control leader changed"),
                _ => failure(if code == "service_pinned" { 423 } else { 409 }, code, e.to_string()),
            }
        })
    }
    async fn transition(
        &self,
        id: &str,
        state: MigrationState,
        pause_ms: Option<u32>,
        error: Option<String>,
    ) -> Result<Migration, ClusterApiError> {
        let m = self
            .node
            .migration_authority()
            .migration(id)
            .ok_or_else(|| failure(404, "migration_not_found", "migration not found"))?;
        self.command(MigrationCommand::Transition {
            id: id.to_owned(),
            expected_revision: m.revision,
            state,
            now_ms: now(),
            pause_ms,
            error,
        })
        .await?;
        let updated = self.record(m.service, id)?;
        if let Some(started) = self.phase_started.insert(id.to_owned(), Instant::now()) {
            self.observe(MigrationObservation::Phase {
                phase: m.state,
                seconds: started.elapsed().as_secs_f64(),
            });
        }
        if state.terminal() {
            self.phase_started.remove(id);
            self.observe(MigrationObservation::Result {
                result: match state {
                    MigrationState::Committed => "committed",
                    MigrationState::Aborted => "aborted",
                    _ => "failed",
                },
            });
        }
        let kind = match state {
            MigrationState::Committed => "migration.committed",
            MigrationState::Aborted => "migration.aborted",
            MigrationState::Failed => "migration.failed",
            _ => "migration.phase",
        };
        self.node.migration_event(
            kind,
            json!({"migration":id,"service":m.service,"phase":state,"pause_ms":pause_ms}),
        );
        Ok(updated)
    }
    pub async fn control(
        self: &Arc<Self>,
        service: Option<ServiceId>,
        action: MigrationAction,
    ) -> Result<Value, ClusterApiError> {
        if matches!(&action, MigrationAction::Placements) {
            return self.adapter()?.placement_status().await;
        }
        let service = service.ok_or_else(|| failure(400, "invalid_service", "service is required"))?;
        self.meta
            .get_service(TenantScope::Operator, service)
            .await
            .map_err(store_error)?
            .ok_or_else(|| failure(404, "service_not_found", "service not found"))?;
        match action {
            MigrationAction::Create(req) => self.create(service, req).await,
            MigrationAction::List => Ok(json!({"items":self.node.migration_authority().migrations(service)})),
            MigrationAction::Get(id) => Ok(json!(self.record(service, &id)?)),
            MigrationAction::Abort(id) => {
                let m = self.record(service, &id)?;
                if m.state == MigrationState::Aborted {
                    return Ok(json!(m));
                }
                if !m.state.can_abort() && m.state != MigrationState::Aborting {
                    return Err(failure(409, "migration_committed", "migration cannot be aborted"));
                }
                if m.state != MigrationState::Aborting {
                    self.transition(&id, MigrationState::Aborting, None, None).await?;
                }
                self.abort(&id).await?;
                Ok(json!(self.record(service, &id)?))
            }
            MigrationAction::Rollback(id) => {
                let m = self.record(service, &id)?;
                if m.state != MigrationState::Committed {
                    return Err(failure(
                        409,
                        "migration_not_committed",
                        "rollback requires a committed migration",
                    ));
                }
                self.create(
                    service,
                    MigrationRequest {
                        to: m.from,
                        opts: MigrationOptions::default(),
                    },
                )
                .await
            }
            MigrationAction::Configure { standbys, pinned } => {
                let mut p = self
                    .node
                    .migration_authority()
                    .placement(service)
                    .unwrap_or(ServicePlacement {
                        service,
                        primary: self
                            .node
                            .leader_id()
                            .ok_or_else(|| failure(503, "not_leader", "no leader"))?,
                        standbys: Vec::new(),
                        gen: 0,
                        pinned: false,
                    });
                if let Some(mut nodes) = standbys {
                    nodes.sort();
                    nodes.dedup();
                    if nodes.contains(&p.primary) {
                        return Err(failure(400, "invalid_target", "primary cannot also be a standby"));
                    }
                    p.standbys = nodes;
                }
                if let Some(pin) = pinned {
                    p.pinned = pin;
                }
                self.command(MigrationCommand::Configure {
                    expected_generation: p.gen,
                    placement: p.clone(),
                })
                .await?;
                Ok(json!(p))
            }
            MigrationAction::Placements => unreachable!(),
        }
    }
    async fn create(self: &Arc<Self>, service: ServiceId, req: MigrationRequest) -> Result<Value, ClusterApiError> {
        self.create_budgeted(service, req, None).await
    }
    async fn create_budgeted(
        self: &Arc<Self>,
        service: ServiceId,
        req: MigrationRequest,
        budget: Option<u64>,
    ) -> Result<Value, ClusterApiError> {
        if !self.node.is_fenced_leader() {
            return Err(failure(503, "not_leader", "migration requires the control leader"));
        }
        if !self.node.view().has_quorum {
            return Err(failure(412, "cluster_degraded", "cluster has no quorum"));
        }
        let placement = self.node.migration_authority().placement(service);
        let from = placement
            .as_ref()
            .map(|p| p.primary.clone())
            .or_else(|| self.node.leader_id())
            .ok_or_else(|| failure(503, "not_leader", "no primary"))?;
        let nodes = self.node.nodes().await.map_err(store_error)?;
        let target = nodes
            .iter()
            .find(|n| n.id == req.to)
            .ok_or_else(|| failure(400, "invalid_target", "unknown target"))?;
        if target.role == NodeRole::Witness || req.to == from {
            return Err(failure(400, "invalid_target", "target must be a different data node"));
        }
        if target.state != rt_types::cluster::NodeState::Up {
            return Err(failure(409, "target_not_ready", "target is not ready"));
        }
        if placement.as_ref().is_some_and(|p| p.pinned) {
            return Err(failure(423, "service_pinned", "service placement is pinned"));
        }
        let svc = self
            .meta
            .get_service(TenantScope::Operator, service)
            .await
            .map_err(store_error)?
            .ok_or_else(|| failure(404, "service_not_found", "service not found"))?;
        // Stream topics are namespace-shared: moving a cursor does not transfer their log ownership.
        if !svc.config.events.consume.is_empty() {
            return Err(failure(
                409,
                "migration_streams_unsupported",
                "services with stream consumers cannot migrate",
            ));
        }
        if svc.live_version.is_none() {
            return Err(failure(409, "target_not_ready", "service has no live version"));
        }
        if self
            .node
            .migration_authority()
            .active_migrations()
            .iter()
            .any(|m| m.service == service)
        {
            return Err(failure(
                409,
                "migration_in_progress",
                "service already has an active migration",
            ));
        }
        if req.opts.dry_run {
            return Ok(
                json!({"checks":[{"name":"target","ok":true,"detail":"healthy data node"},{"name":"placement","ok":true,"detail":"service can migrate"}]}),
            );
        }
        let m = Migration {
            id: migration_id(),
            service,
            from,
            to: req.to,
            state: MigrationState::Pending,
            revision: 0,
            expected_generation: placement.map_or(0, |p| p.gen),
            started_at: now(),
            updated_at: now(),
            opts: req.opts,
            progress: MigrationProgress::default(),
            pause_ms: None,
            error: None,
        };
        self.command(MigrationCommand::Start { migration: m.clone() }).await?;
        self.node.migration_event(
            "migration.started",
            json!({"migration":m.id,"service":m.service,"from":m.from,"to":m.to}),
        );
        if let Some(budget) = budget {
            self.copy_budgets.insert(m.id.clone(), budget);
        }
        self.spawn(m.id.clone(), false);
        Ok(json!(m))
    }
    fn spawn(self: &Arc<Self>, id: String, recovery: bool) {
        if self.running.insert(id.clone(), ()).is_some() {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            let result = this.drive(&id, recovery).await;
            if let Err(e) = result {
                tracing::warn!(migration=%id,code=e.code,error=%e.message,"migration coordinator failed");
                if this.node.is_fenced_leader() {
                    if let Some(m) = this.node.migration_authority().migration(&id) {
                        if m.state.can_abort()
                            && this
                                .transition(&id, MigrationState::Aborting, None, Some(e.message.clone()))
                                .await
                                .is_ok()
                        {
                            let _ = this.abort(&id).await;
                        }
                    }
                }
            }
            this.running.remove(&id);
            this.copy_budgets.remove(&id);
        });
    }
    pub async fn run(self: Arc<Self>) {
        let automatic = std::env::var("RT_AUTO_BALANCE").is_ok_and(|v| v == "1");
        let mut last_balance = Instant::now();
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        loop {
            tick.tick().await;
            if !self.node.is_fenced_leader() {
                continue;
            }
            for m in self.node.migration_authority().active_migrations() {
                self.spawn(m.id, true);
            }
            self.fail_over_dead_primaries().await;
            if automatic && last_balance.elapsed() >= Duration::from_secs(60) {
                last_balance = Instant::now();
                self.balance_once().await;
            }
        }
    }
    /// Deliberately serialized and rate-limited. Reconciliation never replays owner work:
    /// it submits an ordinary migration, whose recovery either aborts or completes the flip.
    async fn balance_once(self: &Arc<Self>) {
        let view = self.node.view();
        if !self.node.is_fenced_leader() || !view.has_quorum {
            return;
        }
        let authority = self.node.migration_authority();
        if !authority.active_migrations().is_empty() {
            return;
        }
        let Ok(nodes) = self.node.nodes().await else { return };
        let timestamp = now();
        let ttl = i64::from(view.settings.heartbeat_ms).saturating_mul(3);
        let mut recent_moves = 0usize;
        let mut copied = 0u64;
        let placements = authority.placements();
        let Ok(adapter) = self.adapter() else { return };
        let Ok(readiness) = adapter.placement_status().await else {
            return;
        };
        for placement in &placements {
            for migration in authority.migrations(placement.service) {
                if timestamp.saturating_sub(migration.started_at) < 3_600_000 {
                    recent_moves += 1;
                    copied = copied.saturating_add(migration.progress.bytes_total);
                }
            }
        }
        // One copy at a time, four attempts/hour, and no further copies after 256 MiB/hour.
        if recent_moves >= 4 || copied >= 256 * 1024 * 1024 {
            return;
        }
        for placement in placements {
            if placement.pinned
                || authority
                    .migrations(placement.service)
                    .iter()
                    .any(|m| timestamp.saturating_sub(m.updated_at) < 900_000)
            {
                continue;
            }
            let Some(source) = nodes.iter().find(|n| n.id == placement.primary) else {
                continue;
            };
            for target in &nodes {
                if !super::balance::eligible(source, target, timestamp, ttl) {
                    continue;
                }
                // Require an existing resident replica; never create a new residency implicitly.
                if !placement.standbys.contains(&target.id) {
                    continue;
                }
                let ready = readiness["items"].as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item["service"] == placement.service.to_string()
                            && item["gen"] == placement.gen
                            && item["nodes"].as_array().is_some_and(|reports| {
                                reports
                                    .iter()
                                    .any(|report| report["node"] == target.id && report["status"] == "cached_ready")
                            })
                    })
                });
                if !ready {
                    continue;
                }
                let epoch = self.node.epoch();
                if !self.node.is_fenced_leader() || !self.node.view().has_quorum {
                    return;
                }
                let request = MigrationRequest {
                    to: target.id.clone(),
                    opts: MigrationOptions::default(),
                };
                if self.node.epoch() != epoch {
                    return;
                }
                let _ = self
                    .create_budgeted(placement.service, request, Some(256 * 1024 * 1024 - copied))
                    .await;
                return;
            }
        }
    }
    /// Promote a standby for every placed service whose primary node is down. The leader's own
    /// standby copy is preferred: it has the freshest replicated data it can vouch for.
    async fn fail_over_dead_primaries(&self) {
        if !self.node.view().has_quorum {
            return;
        }
        let Ok(adapter) = self.adapter() else { return };
        let me = adapter.node_id.clone();
        let authority = self.node.migration_authority();
        let Ok(nodes) = self.node.nodes().await else { return };
        let state = |id: &str| nodes.iter().find(|n| n.id == id).map(|n| (n.state, n.role));
        for p in authority.placements() {
            if p.pinned || state(&p.primary).is_none_or(|(s, _)| s != rt_types::cluster::NodeState::Down) {
                continue;
            }
            let usable = |id: &&String| {
                state(id).is_some_and(|(s, role)| s == rt_types::cluster::NodeState::Up && role != NodeRole::Witness)
            };
            let Some(to) = p
                .standbys
                .iter()
                .find(|id| **id == me && usable(id))
                .or_else(|| p.standbys.iter().find(usable))
            else {
                continue;
            };
            let result = self
                .command(MigrationCommand::Failover {
                    service: p.service,
                    expected_generation: p.gen,
                    from: p.primary.clone(),
                    to: to.clone(),
                })
                .await;
            match result {
                Ok(()) => {
                    tracing::warn!(service = %p.service, from = %p.primary, to = %to, "primary down; standby promoted")
                }
                Err(e) => tracing::debug!(service = %p.service, code = e.code, "failover not applied"),
            }
        }
    }
    async fn drive(&self, id: &str, recovery: bool) -> Result<(), ClusterApiError> {
        use MigrationState::*;
        let mut m = self
            .node
            .migration_authority()
            .migration(id)
            .ok_or_else(|| failure(404, "migration_not_found", "migration not found"))?;
        if m.state == Flipping {
            return self.finish(&m, None).await;
        }
        if m.state == Aborting {
            return self.abort(id).await;
        }
        if recovery && m.state != Pending {
            self.transition(
                id,
                Aborting,
                None,
                Some("control leader restarted before cutover".into()),
            )
            .await?;
            return self.abort(id).await;
        }
        let epoch = self.node.epoch();
        self.transition(id, Preparing, None, None).await?;
        let source = self.peer(&m, &m.from, "prepare_source", json!({})).await?;
        self.peer(&m, &m.to, "prepare", source).await?;
        self.transition(id, CopyingData, None, None).await?;
        let copied = self.peer(&m, &m.to, "sync", json!({})).await?;
        let bytes = copied
            .get("bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| failure(409, "migration_manifest_invalid", "target did not report copied bytes"))?;
        self.progress(id, bytes, 0).await?;
        self.transition(id, CatchingUp, None, None).await?;
        let deadline = Instant::now() + Duration::from_secs(600);
        let mut converged = 0;
        while converged < 3 {
            if Instant::now() > deadline {
                return Err(failure(
                    409,
                    "migration_cannot_converge",
                    "write rate prevents convergence",
                ));
            }
            let round_started = Instant::now();
            let out = self.peer(&m, &m.to, "sync", json!({})).await?;
            let lag = out.get("bytes").and_then(Value::as_u64).ok_or_else(|| {
                failure(
                    409,
                    "migration_manifest_invalid",
                    "target did not report its residual delta",
                )
            })?;
            let lag_ms = round_started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            self.observe(MigrationObservation::Catchup);
            self.progress(id, lag, lag_ms).await?;
            if lag <= m.opts.max_lag_bytes && lag_ms < 200 {
                converged += 1;
            } else {
                converged = 0;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.transition(id, Warming, None, None).await?;
        self.peer(&m, &m.to, "warm", json!({})).await?;
        self.transition(id, Freezing, None, None).await?;
        let paused = Instant::now();
        let handoff = self.peer(&m, &m.from, "freeze", json!({})).await?;
        self.node
            .migration_event("migration.paused", json!({"migration":id,"service":m.service}));
        self.transition(id, FinalSync, None, None).await?;
        self.peer(
            &m,
            &m.to,
            "sync",
            json!({"final":true,"expected_lsn":handoff.get("lsn")}),
        )
        .await?;
        if m.opts.handoff {
            self.peer(&m, &m.to, "handoff", handoff).await?;
        }
        if self.node.epoch() != epoch {
            return Err(failure(
                409,
                "migration_coordinator_changed",
                "coordinator epoch changed",
            ));
        }
        if paused.elapsed() > Duration::from_millis(u64::from(m.opts.max_hold_ms)) {
            return Err(failure(
                409,
                "migration_freeze_timeout",
                "freeze exceeded maximum request hold",
            ));
        }
        m = self.record(m.service, id)?;
        self.command(MigrationCommand::Revoke {
            service: m.service,
            generation: m.expected_generation,
            owner: m.from.clone(),
        })
        .await?;
        self.command(MigrationCommand::Flip {
            id: id.into(),
            expected_revision: m.revision,
            now_ms: now(),
        })
        .await?;
        self.node.migration_event(
            "migration.flipped",
            json!({"migration":id,"service":m.service,"primary":m.to,"gen":m.expected_generation+1}),
        );
        m = self.record(m.service, id)?;
        self.finish(&m, Some(paused)).await
    }
    async fn finish(&self, m: &Migration, paused: Option<Instant>) -> Result<(), ClusterApiError> {
        self.peer(m, &m.to, "activate", json!({})).await?;
        let pause_ms = paused.map(|t| t.elapsed().as_millis().min(u128::from(u32::MAX)) as u32);
        if let Some(paused) = paused {
            self.observe(MigrationObservation::Pause {
                seconds: paused.elapsed().as_secs_f64(),
            });
        }
        self.peer(m, &m.from, "release", json!({})).await?;
        self.transition(&m.id, MigrationState::Committed, pause_ms, None)
            .await?;
        Ok(())
    }
    async fn abort(&self, id: &str) -> Result<(), ClusterApiError> {
        let m = self
            .node
            .migration_authority()
            .migration(id)
            .ok_or_else(|| failure(404, "migration_not_found", "migration not found"))?;
        if m.state == MigrationState::Aborted {
            return Ok(());
        }
        if m.state != MigrationState::Aborting {
            return Err(failure(409, "migration_committed", "cannot abort after flip"));
        }
        // Keep Aborting durable until source admission is restored: a coordinator crash retries cleanup.
        self.command(MigrationCommand::Resume {
            id: id.into(),
            expected_revision: m.revision,
        })
        .await?;
        self.peer(&m, &m.from, "resume", json!({})).await?;
        self.peer(&m, &m.to, "discard", json!({})).await?;
        self.transition(
            id,
            if m.error.is_some() {
                MigrationState::Failed
            } else {
                MigrationState::Aborted
            },
            None,
            m.error.clone(),
        )
        .await?;
        Ok(())
    }
    async fn peer(&self, m: &Migration, node: &str, action: &str, body: Value) -> Result<Value, ClusterApiError> {
        let nodes = self.node.nodes().await.map_err(store_error)?;
        let addr = nodes
            .iter()
            .find(|n| n.id == node)
            .map(|n| n.advertise_addr.clone())
            .ok_or_else(|| failure(409, "target_not_ready", "node left cluster"))?;
        let mut body = body;
        body["migration"] = json!(m);
        body["epoch"] = json!(self.node.epoch().0);
        let client = self
            .node
            .peer_client()
            .ok_or_else(|| failure(503, "migration_unavailable", "peer client unavailable"))?;
        let timeout = Duration::from_millis(u64::from(m.opts.drain_timeout_ms) + 30_000);
        let bytes = client
            .post_bytes(
                &addr,
                &format!("/peer/v1/mig/{}/{}", m.id, action),
                body.to_string().into_bytes(),
                timeout,
            )
            .await
            .map_err(|e| store_error(format!("migration {action}: {e}")))?;
        let value: Value = serde_json::from_slice(&bytes).map_err(store_error)?;
        if let Some(e) = value.get("error") {
            return Err(failure(
                409,
                "migration_peer_error",
                e.as_str().unwrap_or("migration peer refused operation"),
            ));
        }
        Ok(value)
    }
}
