//! `meta.db`: tenants, keys, services, versions, env, sealed secrets, hosts, schedules, usage,
//! events, cache frequencies.
//!
//! Other crates use [`MetaStore`], never SQL. Migrations are forward-only, embedded in the
//! binary and checked at startup ([`MIGRATIONS`]). SQLite settings: WAL, `synchronous=NORMAL`,
//! prepared-statement cache (RP-07). Cross-tenant lookups through a tenant-scoped
//! [`TenantScope`] behave as `NotFound`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use rt_types::{
    ApiKey, BuildFailure, BuildState, CompileMode, Digest, Etag, EventId, HostMapping, HostStatus, KeyId,
    MigrationEntry, MigrationFile, NewKey, NewProject, NewSchedule, NewService, NewSwitch, NewTenant, NewVersion,
    NodeEvent, Profile, Project, ProjectId, ProjectPatch, PublicBlock, RouteEntry, RouteSnapshot, Schedule, ScheduleId,
    ScheduleKind, SecretsVersion, Service, ServiceConfig, ServiceId, ServicePatch, Switch, SwitchId, SwitchKind,
    SwitchPatch, SwitchState, Tenant, TenantId, UnixMs, UsageBatch, Version, VersionNo, VersionOrigin,
};
use rt_types::{
    GrantEffect, GrantScope, NewSdkRelease, Sdk, SdkChannel, SdkGrant, SdkRelease, SdkSnapshot, SdkState, SdkTarget,
};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use crate::error::{Result, StoreError};
use crate::sqlutil::{
    bad_col, is_unique_violation, json_col, migrate, now_ms, open_reader, page_limit, paginate, parse_col, to_json, Db,
};

/// Forward-only migrations: `(version, sql)`. The newest version is the schema version.
pub const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/meta_0001_init.sql")),
    (2, include_str!("../migrations/meta_0002_switches.sql")),
    (3, include_str!("../migrations/meta_0003_backups.sql")),
    (4, include_str!("../migrations/meta_0004_version_migrations.sql")),
    (5, include_str!("../migrations/meta_0005_version_deploy.sql")),
    (6, include_str!("../migrations/meta_0006_pending_imports.sql")),
    (7, include_str!("../migrations/meta_0007_secret_refs.sql")),
    (8, include_str!("../migrations/meta_0008_telemetry.sql")),
    (9, include_str!("../migrations/meta_0009_project_config.sql")),
    (10, include_str!("../migrations/meta_0010_public_block.sql")),
    (11, include_str!("../migrations/meta_0011_tls_custom.sql")),
    (12, include_str!("../migrations/meta_0012_project_egress.sql")),
];

/// The persisted part of the anonymous daily report.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelemetryState {
    pub install_id: Option<String>,
    pub first_start_ms: Option<i64>,
    pub last_sent_ms: Option<i64>,
    pub console_users: Option<u64>,
    pub console_users_at: Option<i64>,
}

/// Counts of the daily report, without the system tenant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TelemetryCounts {
    pub projects: u64,
    pub services: u64,
    pub organizations: u64,
}

/// Whose view a call has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantScope {
    /// Operator (root token): any tenant. `x-rt-tenant` narrows to `Tenant`.
    Operator,
    Tenant(TenantId),
}

/// Cursor pagination (`?limit=50&cursor=…`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageReq {
    pub limit: u32,
    /// Opaque; from a previous `next_cursor`.
    pub cursor: Option<String>,
}

impl Default for PageReq {
    fn default() -> Self {
        Self {
            limit: 50,
            cursor: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TenantPatch {
    pub name: Option<String>,
    pub plan: Option<String>,
    pub overrides: Option<serde_json::Value>,
    pub disabled: Option<bool>,
}

/// Filters for `list_services`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServiceFilter {
    /// Exact slug match (0 or 1 result).
    pub slug: Option<String>,
    /// Services of this project, by slug or `prj_` id.
    pub project: Option<String>,
    /// Services in this environment.
    pub environment: Option<String>,
    /// A key's scope: only services of these projects (`None` = any project).
    pub project_ids: Option<Vec<ProjectId>>,
    /// A key's scope: only services in these environments (`None` = any environment).
    pub environments: Option<Vec<String>>,
    /// Leave out branches and previews. An exact `slug` always finds its service.
    pub hide_scratch: bool,
    /// Only the scratch services of this parent.
    pub scratch_of: Option<ServiceId>,
}

/// A tenant-wide bound on warm floors: `scaling.min_instances` summed over the tenant's services,
/// each counted at most `per_service` (what the scheduler keeps under the plan's `max_instances`),
/// stays within `total`. Checked in the transaction that writes the service
/// ([`MetaStore::create_service_capped`], [`MetaStore::patch_service_capped`]), so two requests
/// at once cannot both fit. A write that sets no floor (0) always fits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WarmFloorCap {
    /// 0 = no cap.
    pub total: u32,
    /// 0 = no per-service bound.
    pub per_service: u32,
}

impl WarmFloorCap {
    pub const NONE: WarmFloorCap = WarmFloorCap {
        total: 0,
        per_service: 0,
    };

    /// What a service with floor `min` counts.
    pub fn clamp(&self, min: u32) -> u32 {
        if self.per_service == 0 {
            min
        } else {
            min.min(self.per_service)
        }
    }
}

/// `StoreError::WarmFloorTotal` unless `tenant`'s floors (with `svc`'s replaced by `min`) fit `cap`.
fn check_warm_floor_total(
    c: &Connection,
    tenant: TenantId,
    svc: Option<ServiceId>,
    min: u32,
    cap: WarmFloorCap,
) -> Result<()> {
    if cap.total == 0 || min == 0 {
        return Ok(());
    }
    let mut total = u64::from(cap.clamp(min));
    let mut stmt = c.prepare_cached(
        "SELECT id, COALESCE(json_extract(config, '$.scaling.min_instances'), 0) FROM services WHERE tenant_id = ?1",
    )?;
    let mut rows = stmt.query([tenant.to_string()])?;
    let except = svc.map(|s| s.to_string());
    while let Some(r) = rows.next()? {
        let id: String = r.get(0)?;
        if except.as_deref() == Some(id.as_str()) {
            continue;
        }
        let m: i64 = r.get(1)?;
        total += u64::from(cap.clamp(u32::try_from(m.max(0)).unwrap_or(u32::MAX)));
    }
    if total > u64::from(cap.total) {
        return Err(StoreError::WarmFloorTotal { total, cap: cap.total });
    }
    Ok(())
}

/// A tenant's pending custom-host claim that ended (deleted or expired), remembered so that a new
/// claim of the same host by the same tenant cannot restart the verification TTL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostRelease {
    pub host: String,
    pub tenant: TenantId,
    /// When the released claim was first made.
    pub created_at_ms: UnixMs,
    pub verify_token: Option<String>,
    pub released_at_ms: UnixMs,
}

/// A secret whose value is synced from an external source (R15).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretRef {
    pub service: ServiceId,
    pub name: String,
    pub path: String,
    pub field: String,
    pub kv_version: Option<i64>,
    pub last_synced_at_ms: Option<UnixMs>,
    pub last_error: Option<String>,
}

/// A [`SecretRef`] with the service facts its full path is built from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretRefTarget {
    pub secret: SecretRef,
    pub tenant: TenantId,
    pub project: ProjectId,
    pub environment: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretMeta {
    pub name: String,
    pub updated_at_ms: UnixMs,
}

/// One `usage` row (per tenant, service, UTC day).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRow {
    pub tenant: TenantId,
    pub service: ServiceId,
    /// `YYYY-MM-DD` (UTC).
    pub day: String,
    pub invocations: u64,
    pub cpu_ms: u64,
    pub egress_bytes: u64,
    pub storage_bytes: i64,
}

/// What a tenant holds right now ([`MetaStore::tenant_counts`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TenantCounts {
    pub projects: u64,
    pub custom_hosts: u64,
    pub branches: u64,
    pub previews: u64,
    /// Most secrets any one service of the tenant has.
    pub busiest_service_secrets: u64,
}

#[async_trait]
pub trait MetaStore: Send + Sync {
    /// Applied schema version.
    /// Compat settings of a service (flags enable `nodejs_compat`).
    async fn service_compat(&self, _id: ServiceId) -> Result<ServiceCompat> {
        Ok(ServiceCompat::default())
    }
    /// Set (`Some`) or clear (`None`) the public-ingress block of a service. The default refuses.
    async fn set_service_public_block(&self, _id: ServiceId, _block: Option<PublicBlock>) -> Result<()> {
        Err(StoreError::Invalid("public block unsupported".into()))
    }
    async fn schema_version(&self) -> Result<u32>;

    // ---- tenants & keys ----------------------------------------------------------------------
    async fn create_tenant(&self, t: NewTenant) -> Result<Tenant>;
    async fn get_tenant(&self, id: TenantId) -> Result<Option<Tenant>>;
    async fn list_tenants(&self, page: PageReq) -> Result<Page<Tenant>>;
    async fn update_tenant(&self, id: TenantId, patch: TenantPatch) -> Result<Tenant>;
    /// `purge` also deletes the tenant's services, data and keys (`DELETE …?purge=1`).
    async fn delete_tenant(&self, id: TenantId, purge: bool) -> Result<()>;

    /// Persist a key issued by `rt-sec` (`KeyHasher::issue`).
    async fn create_key(&self, tenant: TenantId, k: NewKey) -> Result<ApiKey>;
    async fn find_key(&self, id: KeyId) -> Result<Option<ApiKey>>;
    async fn list_keys(&self, tenant: TenantId) -> Result<Vec<ApiKey>>;
    /// Mark revoked; `false` if it did not exist for this tenant.
    async fn revoke_key(&self, tenant: TenantId, id: KeyId) -> Result<bool>;
    async fn touch_key(&self, id: KeyId, at_ms: UnixMs) -> Result<()>;
    /// Persist a key minted by the key `parent` (`POST /v1/keys`), so revoking `parent` revokes it.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn create_child_key(&self, tenant: TenantId, k: NewKey, parent: Option<KeyId>) -> Result<ApiKey> {
        let _ = parent;
        self.create_key(tenant, k).await
    }
    // LCOV_EXCL_STOP
    /// [`MetaStore::create_child_key`] unless `tenant` already holds `max_live` keys that are
    /// neither revoked nor expired at `now_ms` (`Conflict("quota_exceeded")`): counted in the
    /// transaction that inserts, so requests at once cannot overshoot the cap.
    async fn create_child_key_capped(
        &self,
        tenant: TenantId,
        k: NewKey,
        parent: Option<KeyId>,
        max_live: u64,
        now_ms: UnixMs,
    ) -> Result<ApiKey>;
    /// Keys of `tenant` that are neither revoked nor expired at `now_ms`.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn count_live_keys(&self, tenant: TenantId, now_ms: UnixMs) -> Result<u64> {
        let keys = self.list_keys(tenant).await?;
        Ok(keys
            .iter()
            .filter(|k| !k.revoked && k.expires_at_ms.is_none_or(|at| at > now_ms))
            .count() as u64)
    }
    // LCOV_EXCL_STOP
    /// Revoke `id` and every not-yet-revoked key it minted, transitively, in one transaction.
    /// Returns the keys revoked (`id` first); empty when `id` is not a live key of `tenant`.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn revoke_key_tree(&self, tenant: TenantId, id: KeyId) -> Result<Vec<KeyId>> {
        Ok(if self.revoke_key(tenant, id).await? {
            vec![id]
        } else {
            Vec::new()
        })
    }
    // LCOV_EXCL_STOP
    /// Which of `ids` are projects of `tenant` (a key's project list is checked against this).
    async fn tenant_projects_among(&self, tenant: TenantId, ids: &[ProjectId]) -> Result<Vec<ProjectId>>;

    // ---- projects (D-B3) ---------------------------------------------------------------------
    /// Every tenant has a `default` project (created with the tenant, and again on demand when it
    /// was deleted while empty). `Conflict("project_slug_taken")` for a slug in use by the tenant,
    /// `Conflict("quota_exceeded")` at [`rt_types::MAX_PROJECTS_PER_TENANT`].
    async fn create_project(&self, tenant: TenantId, p: NewProject) -> Result<Project>;
    /// The tenant's project with this slug; another tenant's behaves as missing.
    async fn get_project(&self, tenant: TenantId, slug: &str) -> Result<Option<Project>>;
    async fn get_project_by_id(&self, tenant: TenantId, id: ProjectId) -> Result<Option<Project>>;
    /// Ordered by slug; the cursor is the last slug returned.
    async fn list_projects(&self, tenant: TenantId, page: PageReq) -> Result<Page<Project>>;
    /// `Conflict("environment_in_use")` when the new list drops an environment a service is in.
    async fn update_project(&self, tenant: TenantId, slug: &str, patch: ProjectPatch) -> Result<Project>;
    /// `Conflict("project_not_empty")` while any service is in the project.
    async fn delete_project(&self, tenant: TenantId, slug: &str) -> Result<()>;

    // ---- services & versions -----------------------------------------------------------------
    async fn create_service(&self, scope: TenantScope, tenant: TenantId, s: NewService) -> Result<Service>;
    /// [`MetaStore::create_service`] that keeps the tenant's warm floors within `cap`, checked in
    /// the same transaction (`StoreError::WarmFloorTotal`).
    async fn create_service_capped(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
    ) -> Result<Service>;
    /// [`MetaStore::create_service_capped`] that also refuses the tenant's service past
    /// `max_services` (`Conflict("quota_exceeded")`; 0 = no limit). The count and the insert are
    /// one transaction, so concurrent creates cannot overshoot the plan (QUOTA-001).
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn create_service_limited(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
        max_services: u32,
    ) -> Result<Service> {
        if max_services > 0 && self.count_services(tenant).await? >= u64::from(max_services) {
            return Err(StoreError::Conflict("quota_exceeded"));
        }
        self.create_service_capped(scope, tenant, s, cap).await
    }
    // LCOV_EXCL_STOP
    /// [`Self::create_service_limited`] for a preview, also under `max_scratch` previews
    /// (`Conflict("scratch_limit")`; 0 = no limit), in the same transaction.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn create_preview_limited(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
        max_services: u32,
        _max_scratch: u32,
    ) -> Result<Service> {
        self.create_service_limited(scope, tenant, s, cap, max_services).await
    }
    // LCOV_EXCL_STOP
    async fn get_service(&self, scope: TenantScope, id: ServiceId) -> Result<Option<Service>>;
    /// `filter.slug` supports `GET /v1/services?slug=<slug>` (contracts C-9).
    async fn list_services(&self, scope: TenantScope, filter: ServiceFilter, page: PageReq) -> Result<Page<Service>>;
    async fn count_services(&self, tenant: TenantId) -> Result<u64>;
    /// The most schedules any one service of `tenant` has (`plan.max_schedules` is per service).
    async fn busiest_service_schedules(&self, tenant: TenantId) -> Result<u64>;
    /// `if_match`: the ETag the caller read (`412` on mismatch). Bumps the ETag.
    async fn patch_service(
        &self,
        scope: TenantScope,
        id: ServiceId,
        patch: ServicePatch,
        if_match: Option<Etag>,
    ) -> Result<Service>;
    /// [`MetaStore::patch_service`] that keeps the tenant's warm floors within `cap` when the
    /// patch sets `scaling`, checked in the same transaction (`StoreError::WarmFloorTotal`).
    async fn patch_service_capped(
        &self,
        scope: TenantScope,
        id: ServiceId,
        patch: ServicePatch,
        if_match: Option<Etag>,
        cap: WarmFloorCap,
    ) -> Result<Service>;
    async fn delete_service(&self, scope: TenantScope, id: ServiceId, keep_data: bool) -> Result<()>;
    /// Scratch services whose `expires_at` has passed, at most `limit`, of any tenant.
    async fn expired_scratch(&self, now: UnixMs, limit: u32) -> Result<Vec<Service>>;
    /// Add `environment` to the project (one transaction, so concurrent adds keep each other's).
    /// `true` when it was added here; a project past its environment cap is `Invalid`.
    async fn add_project_environment(&self, tenant: TenantId, project: &str, environment: &str) -> Result<bool>;
    /// Remove `environment` from the project unless a service is still in it.
    async fn drop_project_environment(&self, tenant: TenantId, project: &str, environment: &str) -> Result<()>;

    async fn add_version(&self, id: ServiceId, v: NewVersion) -> Result<Version>;
    /// [`MetaStore::add_version`] with the validator's list of migrations, in one transaction.
    async fn add_version_with_migrations(
        &self,
        id: ServiceId,
        v: NewVersion,
        files: Vec<MigrationFile>,
    ) -> Result<Version>;
    /// Give a version with no list one (WASM, which has no source tree). Write-once:
    /// `Conflict("migrations_already_set")`, also for an adopted version; `Conflict("version_is_live")`.
    async fn set_version_migrations(&self, id: ServiceId, v: VersionNo, files: Vec<MigrationFile>) -> Result<()>;
    /// The SQL of a version's migrations; empty without any.
    async fn version_migration_files(&self, id: ServiceId, v: VersionNo) -> Result<Vec<MigrationFile>>;
    /// Record what a deploy says about a new version: its claimed `meta` and, for
    /// `activate: "after_build"`, who asked to make it live.
    async fn set_version_deploy(
        &self,
        id: ServiceId,
        v: VersionNo,
        meta: Option<serde_json::Value>,
        activate_by: Option<String>,
    ) -> Result<()>;
    /// Take the next number for a version whose archive is about to be fetched (`from-url`): no
    /// source yet, shown as `fetching`, refused by flips and left alone by version GC.
    async fn reserve_fetching_version(&self, id: ServiceId) -> Result<Version>;
    /// Give a `fetching` version its source; it goes on as an upload would. `NotFound` unless it is
    /// still `fetching` (the service was deleted).
    async fn fill_fetching_version(
        &self,
        id: ServiceId,
        n: VersionNo,
        v: NewVersion,
        files: Vec<MigrationFile>,
    ) -> Result<Version>;
    /// At startup: the tasks of `fetching` versions died with the process. They become `failed`
    /// (`fetch_failed`) and any `after_build` activation is dropped. Returns how many.
    async fn fail_interrupted_fetches(&self) -> Result<u64>;
    /// Before an import creates its service: a durable note, so that a crash leaves no half service.
    async fn import_begin(&self, tenant: TenantId, slug: String) -> Result<String>;
    /// The import's service exists.
    async fn import_bind(&self, import: String, service: ServiceId) -> Result<()>;
    /// The import ended, either way.
    async fn import_end(&self, import: String) -> Result<()>;
    /// Imports left open, with the service each made. A note without a bound service names one only
    /// if it matches the slug, is at least as new as the note and has no versions: a service that
    /// was there before the import never qualifies.
    async fn open_imports(&self) -> Result<Vec<(String, Option<ServiceId>)>>;
    /// Clear and return the pending `after_build` activation: exactly one caller gets it.
    async fn take_version_activation(&self, id: ServiceId, v: VersionNo) -> Result<Option<String>>;
    async fn get_version(&self, id: ServiceId, v: VersionNo) -> Result<Option<Version>>;
    async fn list_versions(&self, id: ServiceId) -> Result<Vec<Version>>;
    async fn set_build_state(
        &self,
        id: ServiceId,
        v: VersionNo,
        state: BuildState,
        failure: Option<BuildFailure>,
        lock_digest: Option<Digest>,
    ) -> Result<()>;
    /// `409 version_not_ready` for `Failed`; `Pending` is accepted (lazy compile).
    async fn set_live(&self, id: ServiceId, v: VersionNo, if_match: Option<Etag>) -> Result<Service>;
    /// Builds started by `tenant` since `since_ms` (`plan.builds_per_hour`).
    async fn count_builds_since(&self, tenant: TenantId, since_ms: UnixMs) -> Result<u64>;
    /// Delete old versions beyond `keep` (never `live`); returns the artifact digests nothing
    /// references any more: sources, their `rt.lock`s, and the vendored modules of those locks
    /// that no remaining lock lists ([`MetaStore::record_lock_modules`]).
    /// The `from_version` of the service's last 3 switches is kept too (rollback targets).
    async fn gc_versions(&self, id: ServiceId, keep: u32) -> Result<Vec<Digest>>;
    /// Add to `parent` a version with the digests of `source`'s version, read here and never
    /// taken from a caller. Reuses the row when that origin was already adopted. `NotFound` when
    /// `source` is missing or in another tenant or project, `Conflict("version_not_ready")` unless
    /// the source is `ready`, `Conflict("runtime_mismatch")` across runtimes.
    async fn adopt_version(&self, parent: ServiceId, source: ServiceId, source_version: VersionNo) -> Result<Version>;
    /// Start a tracked flip in `preparing`. `NotFound` without the service or `to_version`,
    /// `Conflict("switch_in_progress")` while another is `preparing` or `migrating`.
    async fn create_switch(&self, id: ServiceId, s: NewSwitch) -> Result<Switch>;
    /// The commit point of a flip, one writer transaction: the row's `to_version` becomes live and
    /// the row records what was live before. With another version to wait for the row is
    /// `draining` until `drain_deadline_ms`; otherwise (nothing live before, or the same version)
    /// it is `completed`. Refusals change nothing: the errors of [`MetaStore::set_live`],
    /// `NotFound` unless the switch belongs to `id`, `Conflict("switch_not_open")` unless the row
    /// is `preparing` or `migrating`.
    async fn flip_switch(
        &self,
        id: ServiceId,
        switch: SwitchId,
        if_match: Option<Etag>,
        drain_deadline_ms: UnixMs,
    ) -> Result<(Service, Switch)>;
    /// `NotFound` unless the switch belongs to `id`.
    async fn update_switch(&self, id: ServiceId, switch: SwitchId, patch: SwitchPatch) -> Result<Switch>;
    /// `None` unless the switch belongs to `id`.
    async fn get_switch(&self, id: ServiceId, switch: SwitchId) -> Result<Option<Switch>>;
    /// Newest first; the cursor is the last id returned.
    async fn list_switches(&self, id: ServiceId, page: PageReq) -> Result<Page<Switch>>;
    /// At startup, close what a crash left open: `preparing|migrating` become `failed` with
    /// `error = interrupted`, `draining` becomes `completed`, both flagged `interrupted`. The live
    /// version is not touched. Returns how many rows changed.
    async fn recover_switches(&self) -> Result<u64>;
    /// True while any version (source or lock) or any recorded lock (module) still references
    /// `digest` (artifact refcount is computed live).
    async fn digest_referenced(&self, digest: &Digest) -> Result<bool>;
    /// Record the vendored module artifacts `lock` lists, after a successful build stored them
    /// (idempotent). Until then GC never frees a module. The default records nothing, so modules
    /// of such a store are never freed.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn record_lock_modules(&self, lock: &Digest, modules: &[Digest]) -> Result<()> {
        let _ = (lock, modules);
        Ok(())
    }
    // LCOV_EXCL_STOP
    /// Record the digest of the bundle a successful build of version `v` produced (audit,
    /// `Version::bundle_digest`). `NotFound` for an unknown version. The default records nothing.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn set_bundle_digest(&self, id: ServiceId, v: VersionNo, bundle: Digest) -> Result<()> {
        let _ = (id, v, bundle);
        Ok(())
    }
    // LCOV_EXCL_STOP
    /// The `rt.lock` digest of a successful build of `source` (any service), if one exists: a
    /// rebuild of the same source must reproduce it (BLD-06).
    async fn lock_for_source(&self, source: &Digest) -> Result<Option<Digest>>;

    /// All routable services (live version set) + verified hosts, as one immutable snapshot.
    async fn route_snapshot(&self) -> Result<RouteSnapshot>;

    // ---- env, sealed secrets -----------------------------------------------------------------
    async fn get_env(&self, id: ServiceId) -> Result<Vec<(String, String)>>;
    /// Replace the whole map (`PUT …/env`).
    async fn put_env(&self, id: ServiceId, env: Vec<(String, String)>) -> Result<SecretsVersion>;
    async fn list_secrets(&self, id: ServiceId) -> Result<Vec<SecretMeta>>;
    /// `sealed` is `rt_sec::Sealed::to_bytes()`.
    async fn put_secret(&self, id: ServiceId, name: &str, sealed: Vec<u8>) -> Result<SecretsVersion>;
    /// Compare-and-swap: replace secret `name` with `sealed` only while its stored bytes still
    /// equal `expected` (`rt secrets reseal` must not undo a write or delete that happened after
    /// it read the value). `false` when the secret changed or is gone.
    async fn replace_secret_if(&self, id: ServiceId, name: &str, expected: Vec<u8>, sealed: Vec<u8>) -> Result<bool>;
    async fn delete_secret(&self, id: ServiceId, name: &str) -> Result<SecretsVersion>;
    async fn get_sealed_secrets(&self, id: ServiceId) -> Result<Vec<(String, Vec<u8>)>>;
    async fn secrets_version(&self, id: ServiceId) -> Result<SecretsVersion>;
    /// Make secret `name` follow `path` and `field`.
    async fn put_secret_ref(&self, id: ServiceId, name: &str, path: &str, field: &str) -> Result<()>;
    /// `false` when it was no ref. The sealed value stays.
    async fn delete_secret_ref(&self, id: ServiceId, name: &str) -> Result<bool>;
    async fn list_secret_refs(&self, id: ServiceId) -> Result<Vec<SecretRef>>;
    /// Record a sync's outcome. `synced` also clears the error; an error leaves the last sync time.
    async fn set_secret_ref_status(
        &self,
        id: ServiceId,
        name: &str,
        kv_version: Option<i64>,
        synced_at_ms: Option<UnixMs>,
        error: Option<&str>,
    ) -> Result<()>;
    /// Refs after `after`, in (service, name) order, for the sync's round robin.
    async fn scan_secret_refs(&self, after: Option<(ServiceId, String)>, limit: u32) -> Result<Vec<SecretRefTarget>>;

    // ---- hosts -------------------------------------------------------------------------------
    async fn put_host(&self, h: HostMapping) -> Result<()>;
    async fn delete_host(&self, id: ServiceId, host: &str) -> Result<bool>;
    async fn list_hosts(&self, id: ServiceId) -> Result<Vec<HostMapping>>;
    async fn find_host(&self, host: &str) -> Result<Option<HostMapping>>;
    /// Every `pending_verification` claim (DNS TXT verification job, claim expiry).
    async fn pending_hosts(&self) -> Result<Vec<HostMapping>>;
    /// Flip `host` to `active` if it is still `service`'s pending claim with `token` (the DNS TXT
    /// record matched). `false` when the claim changed or is gone meanwhile.
    async fn activate_host(&self, host: &str, service: ServiceId, token: &str) -> Result<bool>;
    /// Delete the pending claims made before `created_before_ms` (`hosts.pending_ttl`); returns
    /// what was deleted. Active mappings never expire.
    async fn expire_pending_hosts(&self, created_before_ms: UnixMs) -> Result<Vec<HostMapping>>;
    /// Remember that a tenant's pending claim ended (replaces an earlier record for the pair).
    async fn record_host_release(&self, r: HostRelease) -> Result<()>;
    /// The remembered end of `tenant`'s last pending claim of `host`, if any.
    async fn host_release(&self, host: &str, tenant: TenantId) -> Result<Option<HostRelease>>;
    /// Forget releases recorded before `released_before_ms`; returns how many.
    async fn prune_host_releases(&self, released_before_ms: UnixMs) -> Result<u64>;
    /// Pending claims held by `tenant`'s services (`hosts.max_pending_per_tenant`).
    async fn count_pending_hosts(&self, tenant: TenantId) -> Result<u64>;
    /// What a tenant holds, for control-time plan caps and `GET /v1/usage`.
    async fn tenant_counts(&self, tenant: TenantId) -> Result<TenantCounts>;

    // ---- schedules ---------------------------------------------------------------------------
    async fn create_schedule(&self, id: ServiceId, s: NewSchedule) -> Result<Schedule>;
    async fn list_schedules(&self, id: ServiceId) -> Result<Vec<Schedule>>;
    async fn all_schedules(&self) -> Result<Vec<Schedule>>;
    async fn update_schedule(&self, id: ServiceId, sch: ScheduleId, s: NewSchedule) -> Result<Schedule>;
    async fn delete_schedule(&self, id: ServiceId, sch: ScheduleId) -> Result<bool>;
    async fn set_schedule_next_due(&self, sch: ScheduleId, next_due_ms: Option<UnixMs>) -> Result<()>;

    // ---- operator SDKs ----------------------------------------------
    /// Create the tenant `id` (the system tenant) with its `default` project when it does not
    /// exist; nothing changes when it does.
    async fn ensure_tenant(&self, id: TenantId, name: &str, plan: &str) -> Result<()>;
    async fn get_sdk(&self, name: &str) -> Result<Option<Sdk>>;
    async fn list_sdks(&self) -> Result<Vec<Sdk>>;
    /// Register the SDK `name` on its system service, or make a removed one active again.
    async fn upsert_sdk(&self, name: &str, service: ServiceId, description: Option<String>) -> Result<Sdk>;
    /// `Conflict("sdk_release_exists")` when the version was published before.
    async fn add_sdk_release(&self, r: NewSdkRelease) -> Result<SdkRelease>;
    /// Oldest first.
    async fn list_sdk_releases(&self, sdk: &str) -> Result<Vec<SdkRelease>>;
    async fn get_sdk_release(&self, sdk: &str, version: &str) -> Result<Option<SdkRelease>>;
    async fn list_sdk_channels(&self, sdk: &str) -> Result<Vec<SdkChannel>>;
    /// Point `channel` at the release `version` (`NotFound` when there is none); the version it
    /// pointed to becomes `previous`.
    async fn set_sdk_channel(&self, sdk: &str, channel: &str, version: &str) -> Result<SdkChannel>;
    /// Mark the SDK removed; `false` when there is none.
    async fn remove_sdk(&self, name: &str) -> Result<bool>;
    async fn list_sdk_grants(&self) -> Result<Vec<SdkGrant>>;
    /// Replace the grant of `(scope, sdk)`; one with no effect, requirement or channel is deleted
    /// (`None`).
    async fn put_sdk_grant(&self, g: SdkGrant) -> Result<Option<SdkGrant>>;

    // ---- usage, events, cache frequencies ----------------------------------------------------
    async fn add_usage(&self, day: &str, batch: UsageBatch) -> Result<()>;
    async fn get_usage(&self, tenant: TenantId, from_day: &str, to_day: &str) -> Result<Vec<UsageRow>>;
    async fn append_event(&self, ev: NodeEvent) -> Result<()>;
    async fn list_events(&self, service: ServiceId, page: PageReq) -> Result<Page<NodeEvent>>;
    async fn event_by_id(&self, id: EventId) -> Result<Option<NodeEvent>>;
    /// Events of the whole node after the id `after`, oldest first, optionally of these `kinds`
    /// only. One read over the primary key; `next_cursor` is the last id returned.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn list_events_after(
        &self,
        after: Option<String>,
        kinds: Vec<String>,
        limit: u32,
    ) -> Result<Page<NodeEvent>> {
        let _ = (after, kinds, limit);
        Ok(Page {
            items: Vec::new(),
            next_cursor: None,
        })
    }
    // LCOV_EXCL_STOP
    async fn save_cache_freq(&self, snapshot: Vec<u8>) -> Result<()>;
    async fn load_cache_freq(&self) -> Result<Option<Vec<u8>>>;

    async fn telemetry_state(&self) -> Result<TelemetryState>;
    /// Record the first start once and return the state.
    async fn telemetry_note_start(&self, now_ms: i64) -> Result<TelemetryState>;
    /// Store `candidate` unless an id exists; the id in force either way.
    async fn telemetry_install_id(&self, candidate: String) -> Result<String>;
    async fn telemetry_mark_sent(&self, now_ms: i64) -> Result<()>;
    async fn telemetry_set_console_users(&self, users: u64, now_ms: i64) -> Result<()>;
    async fn telemetry_counts(&self) -> Result<TelemetryCounts>;
}

/// Read-only connections of a file-backed `meta.db` ([`SqliteMetaStore::open`]).
pub const META_READERS: usize = 4;

/// `meta.db` tables that stay node-local under catalog replication.
pub const CATALOG_LOCAL_TABLES: &[&str] = &["node_secrets", "telemetry_state", "cache_freq"];

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Body of [`SqliteMetaStore::catalog_restore`]; `src` is attached, foreign keys are off.
fn restore_from_src(c: &Connection) -> Result<Vec<String>> {
    let schema = |db: &str| -> Result<i64> { Ok(c.query_row(&format!("PRAGMA {db}.user_version"), [], |r| r.get(0))?) };
    let (mine, theirs) = (schema("main")?, schema("src")?);
    if mine != theirs {
        return Err(StoreError::Invalid(format!(
            "catalog schema {theirs} does not match local schema {mine}"
        )));
    }
    let tables: Vec<String> = {
        let mut st = c.prepare(
            "SELECT name FROM main.sqlite_master WHERE type = 'table' \
             AND (name NOT LIKE 'sqlite_%' OR name = 'sqlite_sequence') \
             AND name IN (SELECT name FROM src.sqlite_master WHERE type = 'table')",
        )?;
        let rows = st.query_map([], |r| r.get::<_, String>(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };
    c.execute_batch("BEGIN IMMEDIATE")?;
    let copy = (|| -> Result<()> {
        for t in tables.iter().filter(|t| !CATALOG_LOCAL_TABLES.contains(&t.as_str())) {
            let q = quote_ident(t);
            let cols: Vec<String> = {
                let mut st = c.prepare(&format!("SELECT name FROM pragma_table_info({})", quote_lit(t)))?;
                let rows = st.query_map([], |r| r.get::<_, String>(0))?;
                rows.map(|r| r.map(|n| quote_ident(&n)))
                    .collect::<std::result::Result<Vec<_>, _>>()?
            };
            let cols = cols.join(", ");
            c.execute(&format!("DELETE FROM main.{q}"), [])?;
            c.execute(&format!("INSERT INTO main.{q} ({cols}) SELECT {cols} FROM src.{q}"), [])?;
        }
        Ok(())
    })();
    if let Err(e) = copy {
        let _ = c.execute_batch("ROLLBACK");
        return Err(e);
    }
    c.execute_batch("COMMIT")?;
    let mut st = c.prepare(
        "SELECT source_digest FROM versions \
         UNION SELECT lock_digest FROM versions WHERE lock_digest IS NOT NULL \
         UNION SELECT bundle_digest FROM versions WHERE bundle_digest IS NOT NULL \
         UNION SELECT module_digest FROM lock_modules",
    )?;
    let rows = st.query_map([], |r| r.get::<_, String>(0))?;
    Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
}

fn quote_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `rusqlite`-backed [`MetaStore`]. Writes run on one writer thread (the only read-write
/// connection); reads run on [`META_READERS`] read-only connections, each on its own thread, so
/// the control API, route snapshots and usage flushes do not serialize behind each other (WAL).
pub struct SqliteMetaStore {
    pub(crate) db: Arc<Db>,
    /// Bumped by every write; reported as `RouteSnapshot::generation`.
    generation: Arc<AtomicU64>,
}

impl SqliteMetaStore {
    /// The count and the insert are one transaction, so concurrent creates cannot overshoot.
    async fn insert_service(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
        max_services: u32,
        max_scratch: u32,
    ) -> Result<Service> {
        if let TenantScope::Tenant(t) = scope {
            if t != tenant {
                return Err(StoreError::NotFound);
            }
        }
        if s.slug.is_empty() {
            return Err(StoreError::Invalid("slug is empty".into()));
        }
        if !rt_types::valid_environment(&s.environment) {
            return Err(StoreError::Invalid(
                "environment must match ^[a-z][a-z0-9-]{0,31}$".into(),
            ));
        }
        self.write(move |c| {
            require_tenant(c, tenant)?;
            if max_services > 0 {
                let n: i64 = c.query_row("SELECT count(*) FROM services WHERE tenant_id = ?1", [tenant.to_string()], |r| r.get(0))?;
                if u64::try_from(n).unwrap_or(u64::MAX) >= u64::from(max_services) {
                    return Err(StoreError::Conflict("quota_exceeded"));
                }
            }
            if max_scratch > 0 {
                let n: i64 = c.query_row(
                    "SELECT count(*) FROM services WHERE tenant_id = ?1 AND json_extract(config, '$.scratch.kind') = 'preview'",
                    [tenant.to_string()],
                    |r| r.get(0),
                )?;
                if u64::try_from(n).unwrap_or(u64::MAX) >= u64::from(max_scratch) {
                    return Err(StoreError::Conflict("scratch_limit"));
                }
            }
            check_warm_floor_total(c, tenant, None, s.config.scaling.min_instances.unwrap_or(0), cap)?;
            let now = now_ms();
            let project = project_for_service(c, tenant, &s.project, &s.environment)?;
            let svc = Service {
                id: ServiceId::new(),
                tenant_id: tenant,
                slug: s.slug,
                runtime: s.runtime,
                name: s.name,
                profile: s.profile,
                environment: s.environment,
                project_id: project.id,
                project: project.slug.clone(),
                config: s.config,
                public_block: None,
                live_version: None,
                etag: Etag(1),
                created_at_ms: now,
                updated_at_ms: now,
            };
            c.execute(
                "INSERT INTO services (id, tenant_id, slug, runtime, name, profile, config, etag, created_at, updated_at, environment, project_id) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?8, ?9, ?10)",
                params![
                    svc.id.to_string(),
                    tenant.to_string(),
                    svc.slug,
                    svc.runtime.as_str(),
                    svc.name,
                    svc.profile.map(Profile::as_str),
                    to_json(&svc.config)?,
                    now,
                    svc.environment,
                    svc.project_id.to_string()
                ],
            )
            .map_err(|e| if is_unique_violation(&e) { StoreError::Conflict("slug_taken") } else { e.into() })?;
            Ok(svc)
        })
        .await
    }

    /// Make the next operations of this store fail as `faults` plans (tests, TK-002).
    pub fn inject_faults(&self, faults: Arc<crate::faults::Faults>) {
        self.db.inject_faults(faults);
    }

    /// Open or create `meta.db`, apply [`MIGRATIONS`], set WAL/pragmas. Refuses a database whose
    /// schema is newer than this binary.
    pub fn open(path: &Path) -> Result<Arc<Self>> {
        Self::open_with_readers(path, META_READERS)
    }

    /// [`SqliteMetaStore::open`] with `readers` read-only connections (0: reads use the writer).
    pub fn open_with_readers(path: &Path, readers: usize) -> Result<Arc<Self>> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let conn = Connection::open(path)?;
        conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0))?;
        Self::init(conn, Some((path, readers)))
    }

    /// In-memory database (tests). Reads and writes share the one connection.
    pub fn open_in_memory() -> Result<Arc<Self>> {
        Self::init(Connection::open_in_memory()?, None)
    }

    fn init(mut conn: Connection, file: Option<(&Path, usize)>) -> Result<Arc<Self>> {
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.set_prepared_statement_cache_capacity(128);
        migrate(&mut conn, MIGRATIONS)?;
        // Readers open after the migration, so they never see an older schema.
        let readers = match file {
            Some((path, n)) => (0..n).map(|_| open_reader(path, 128)).collect::<Result<Vec<_>>>()?,
            None => Vec::new(),
        };
        Ok(Arc::new(Self {
            db: Db::new("rt-meta", conn, readers)?,
            generation: Arc::new(AtomicU64::new(1)),
        }))
    }

    /// Transactional write; bumps the route generation on success.
    async fn write<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T> + Send + 'static,
    {
        let out = self.db.write(f).await?;
        self.generation.fetch_add(1, Ordering::Relaxed);
        Ok(out)
    }
}

// ---- constants & validation ------------------------------------------------------------------

const MAX_ENV_ENTRIES: usize = 100;
const MAX_ENV_VALUE_BYTES: usize = 32 * 1024;
/// Sealed value = 12-byte nonce + ciphertext + 16-byte tag around a plaintext of at most 32 KB.
const MAX_SEALED_BYTES: usize = MAX_ENV_VALUE_BYTES + 64;
const MAX_SCHEDULE_PAYLOAD_BYTES: usize = 64 * 1024;

fn valid_env_name(n: &str) -> bool {
    let b = n.as_bytes();
    !b.is_empty()
        && b.len() <= 255
        && (b[0] == b'_' || b[0].is_ascii_uppercase())
        && b.iter()
            .all(|c| *c == b'_' || c.is_ascii_uppercase() || c.is_ascii_digit())
        && !n.starts_with("RT_")
}

fn check_env_name(n: &str) -> Result<()> {
    if valid_env_name(n) {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "invalid name `{n}`: expected [A-Z_][A-Z0-9_]* without the RT_ prefix"
        )))
    }
}

fn normalize_host(h: &str) -> String {
    h.trim().trim_end_matches('.').to_ascii_lowercase()
}

// ---- row mappers -----------------------------------------------------------------------------

const TENANT_COLS: &str = "id, name, plan, overrides, created_at, disabled";

fn tenant_row(r: &Row<'_>) -> rusqlite::Result<Tenant> {
    Ok(Tenant {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        name: r.get(1)?,
        plan: r.get(2)?,
        overrides: json_col(&r.get::<_, String>(3)?, 3)?,
        created_at_ms: r.get(4)?,
        disabled: r.get::<_, i64>(5)? != 0,
    })
}

/// A key's scope comes from its rows: `all_*` = `None`, otherwise the project and environment
/// rows (an empty list when there are none).
const KEY_COLS: &str =
    "id, tenant_id, name, secret_hmac, scopes, all_projects, all_environments, expires_at, created_at, \
     last_used_at, revoked_at, parent_key_id, \
     (SELECT json_group_array(project_id) FROM api_key_projects WHERE key_id = api_keys.id), \
     (SELECT json_group_array(environment) FROM api_key_environments WHERE key_id = api_keys.id)";

fn key_row(r: &Row<'_>) -> rusqlite::Result<ApiKey> {
    let all_projects = r.get::<_, i64>(5)? != 0;
    let all_environments = r.get::<_, i64>(6)? != 0;
    Ok(ApiKey {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        tenant_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        name: r.get(2)?,
        hmac: r.get(3)?,
        scopes: json_col(&r.get::<_, String>(4)?, 4)?,
        project_ids: match all_projects {
            true => None,
            false => Some(json_col::<Vec<ProjectId>>(&r.get::<_, String>(12)?, 12)?),
        },
        environments: match all_environments {
            true => None,
            false => Some(json_col::<Vec<String>>(&r.get::<_, String>(13)?, 13)?),
        },
        expires_at_ms: r.get(7)?,
        created_at_ms: r.get(8)?,
        last_used_at_ms: r.get(9)?,
        revoked: r.get::<_, Option<i64>>(10)?.is_some(),
        parent_key_id: r.get::<_, Option<String>>(11)?.map(|p| parse_col(&p, 11)).transpose()?,
    })
}

/// `live_version` is the number of the version flagged live (`versions.is_live`); the project's
/// slug comes from its row. Both are correlated subqueries, so the query needs no join.
const SERVICE_COLS: &str = "id, tenant_id, slug, runtime, name, profile, config, \
     (SELECT number FROM versions WHERE versions.service_id = services.id AND versions.is_live = 1), \
     etag, created_at, updated_at, environment, project_id, (SELECT slug FROM projects WHERE projects.id = services.project_id), public_block";

fn service_row(r: &Row<'_>) -> rusqlite::Result<Service> {
    Ok(Service {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        tenant_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        slug: r.get(2)?,
        runtime: parse_col(&r.get::<_, String>(3)?, 3)?,
        name: r.get(4)?,
        profile: r
            .get::<_, Option<String>>(5)?
            .map(|p| parse_col::<Profile>(&p, 5))
            .transpose()?,
        config: json_col(&r.get::<_, String>(6)?, 6)?,
        live_version: r.get::<_, Option<i64>>(7)?.map(|n| VersionNo(n as u32)),
        etag: Etag(r.get::<_, i64>(8)? as u64),
        created_at_ms: r.get(9)?,
        updated_at_ms: r.get(10)?,
        environment: r.get(11)?,
        project_id: parse_col(&r.get::<_, String>(12)?, 12)?,
        project: r.get(13)?,
        public_block: r.get::<_, Option<String>>(14)?.map(|j| json_col(&j, 14)).transpose()?,
    })
}

/// `environments` is the project's list in position order, as a JSON array.
const PROJECT_COLS: &str = "id, tenant_id, slug, name, \
     (SELECT json_group_array(name) FROM (SELECT name FROM project_environments WHERE project_id = projects.id ORDER BY position)), \
     created_at, updated_at, egress";

fn project_row(r: &Row<'_>) -> rusqlite::Result<Project> {
    Ok(Project {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        tenant_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        slug: r.get(2)?,
        name: r.get(3)?,
        environments: json_col(&r.get::<_, String>(4)?, 4)?,
        created_at_ms: r.get(5)?,
        updated_at_ms: r.get(6)?,
        egress: r.get::<_, Option<String>>(7)?.map(|j| json_col(&j, 7)).transpose()?,
    })
}

const VERSION_COLS: &str =
    "service_id, number, source_digest, lock_digest, build_state, pending_reason, failure, created_at, bundle_digest, origin, migrations, meta";

const SWITCH_COLS: &str = "id, service_id, kind, state, source_service, source_version, from_version, to_version, \
     error, interrupted, drain_deadline, created_by, created_at, updated_at";

fn switch_kind_str(k: SwitchKind) -> &'static str {
    match k {
        SwitchKind::Promote => "promote",
        SwitchKind::Switch => "switch",
        SwitchKind::Rollback => "rollback",
    }
}

/// The live flag and the service's etag, inside the caller's transaction.
fn set_live_tx(c: &Connection, id: ServiceId, v: VersionNo, if_match: Option<Etag>) -> Result<Service> {
    let cur = require_service(c, id)?;
    if if_match.is_some_and(|e| e != cur.etag) {
        return Err(StoreError::PreconditionFailed);
    }
    let state: Option<(String, Option<String>)> = c
        .query_row(
            "SELECT build_state, pending_reason FROM versions WHERE service_id = ?1 AND number = ?2",
            params![id.to_string(), v.0],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match state {
        None => return Err(StoreError::NotFound),
        Some((state, reason)) => {
            if state == "failed" || reason.as_deref() == Some(rt_types::PENDING_FETCHING) {
                return Err(StoreError::Conflict("version_not_ready"));
            }
        }
    }
    let now = now_ms();
    // One live version per service (`versions_one_live`): clear the old flag first.
    c.execute(
        "UPDATE versions SET is_live = 0 WHERE service_id = ?1 AND is_live = 1",
        [id.to_string()],
    )?;
    c.execute(
        "UPDATE versions SET is_live = 1 WHERE service_id = ?1 AND number = ?2",
        params![id.to_string(), v.0],
    )?;
    c.execute(
        "UPDATE services SET etag = etag + 1, updated_at = ?2 WHERE id = ?1",
        params![id.to_string(), now],
    )?;
    Ok(Service {
        live_version: Some(v),
        etag: Etag(cur.etag.0 + 1),
        updated_at_ms: now,
        ..cur
    })
}

fn switch_state_str(s: SwitchState) -> &'static str {
    match s {
        SwitchState::Preparing => "preparing",
        SwitchState::Migrating => "migrating",
        SwitchState::Draining => "draining",
        SwitchState::Completed => "completed",
        SwitchState::DrainTimedOut => "drain_timed_out",
        SwitchState::Failed => "failed",
    }
}

fn switch_row(r: &Row<'_>) -> rusqlite::Result<Switch> {
    let kind = match r.get::<_, String>(2)?.as_str() {
        "promote" => SwitchKind::Promote,
        "switch" => SwitchKind::Switch,
        "rollback" => SwitchKind::Rollback,
        // LCOV_EXCL_START: the column's CHECK admits only the names above
        other => return Err(bad_col(2, format!("unknown switch kind `{other}`"))),
        // LCOV_EXCL_STOP
    };
    let state = match r.get::<_, String>(3)?.as_str() {
        "preparing" => SwitchState::Preparing,
        "migrating" => SwitchState::Migrating,
        "draining" => SwitchState::Draining,
        "completed" => SwitchState::Completed,
        "drain_timed_out" => SwitchState::DrainTimedOut,
        "failed" => SwitchState::Failed,
        // LCOV_EXCL_START: the column's CHECK admits only the names above
        other => return Err(bad_col(3, format!("unknown switch state `{other}`"))),
        // LCOV_EXCL_STOP
    };
    let source = match (r.get::<_, Option<String>>(4)?, r.get::<_, Option<i64>>(5)?) {
        (Some(service), Some(version)) => Some(VersionOrigin {
            service: parse_col(&service, 4)?,
            version: VersionNo(version as u32),
        }),
        _ => None,
    };
    Ok(Switch {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        service_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        kind,
        state,
        source,
        from_version: r.get::<_, Option<i64>>(6)?.map(|v| VersionNo(v as u32)),
        to_version: VersionNo(r.get::<_, i64>(7)? as u32),
        error: r.get(8)?,
        interrupted: r.get::<_, i64>(9)? != 0,
        drain_deadline_ms: r.get(10)?,
        created_by: r.get(11)?,
        created_at_ms: r.get(12)?,
        updated_at_ms: r.get(13)?,
    })
}

fn active_switch_conflict(e: rusqlite::Error) -> StoreError {
    if is_unique_violation(&e) {
        StoreError::Conflict("switch_in_progress")
    } else {
        e.into() // LCOV_EXCL_LINE: a constraint other than the active index cannot fail on these rows
    }
}

fn state_str(s: BuildState) -> &'static str {
    match s {
        BuildState::Pending => "pending",
        BuildState::Building => "building",
        BuildState::Ready => "ready",
        BuildState::Failed => "failed",
    }
}

fn state_from(s: &str, col: usize) -> rusqlite::Result<BuildState> {
    match s {
        "pending" => Ok(BuildState::Pending),
        "building" => Ok(BuildState::Building),
        "ready" => Ok(BuildState::Ready),
        "failed" => Ok(BuildState::Failed),
        other => Err(bad_col(col, format!("unknown build state `{other}`"))),
    }
}

/// The two columns of a list of migrations: `NULL` for none.
fn migration_cols(files: &[MigrationFile]) -> Result<(Option<String>, Option<String>)> {
    if files.is_empty() {
        return Ok((None, None));
    }
    let list: Vec<MigrationEntry> = files.iter().map(MigrationFile::entry).collect();
    Ok((Some(to_json(&list)?), Some(to_json(&files)?)))
}

fn version_row(r: &Row<'_>) -> rusqlite::Result<Version> {
    Ok(Version {
        service_id: parse_col(&r.get::<_, String>(0)?, 0)?,
        number: VersionNo(r.get::<_, i64>(1)? as u32),
        source_digest: parse_col(&r.get::<_, String>(2)?, 2)?,
        lock_digest: r
            .get::<_, Option<String>>(3)?
            .map(|d| parse_col::<Digest>(&d, 3))
            .transpose()?,
        build_state: state_from(&r.get::<_, String>(4)?, 4)?,
        pending_reason: r.get(5)?,
        failure: r
            .get::<_, Option<String>>(6)?
            .map(|f| json_col::<BuildFailure>(&f, 6))
            .transpose()?,
        created_at_ms: r.get(7)?,
        bundle_digest: r
            .get::<_, Option<String>>(8)?
            .map(|d| parse_col::<Digest>(&d, 8))
            .transpose()?,
        origin: r
            .get::<_, Option<String>>(9)?
            .map(|o| json_col::<VersionOrigin>(&o, 9))
            .transpose()?,
        migrations: r
            .get::<_, Option<String>>(10)?
            .map(|m| json_col::<Vec<MigrationEntry>>(&m, 10))
            .transpose()?
            .unwrap_or_default(),
        meta: r
            .get::<_, Option<String>>(11)?
            .map(|m| json_col::<serde_json::Value>(&m, 11))
            .transpose()?,
    })
}

fn host_status_str(s: HostStatus) -> &'static str {
    match s {
        HostStatus::PendingVerification => "pending_verification",
        HostStatus::Active => "active",
    }
}

fn host_row(r: &Row<'_>) -> rusqlite::Result<HostMapping> {
    let status = match r.get::<_, String>(2)?.as_str() {
        "active" => HostStatus::Active,
        "pending_verification" => HostStatus::PendingVerification,
        other => return Err(bad_col(2, format!("unknown host status `{other}`"))),
    };
    Ok(HostMapping {
        host: r.get(0)?,
        service_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        status,
        verify_token: r.get(3)?,
        created_at_ms: r.get(4)?,
    })
}

const HOST_COLS: &str = "host, service_id, status, verify_token, created_at";

/// The schedule's kind and the columns that hold it: `(kind, every_seconds, cron, timezone)`.
fn schedule_columns(kind: &ScheduleKind) -> (&'static str, Option<i64>, Option<String>, Option<String>) {
    match kind {
        ScheduleKind::Interval { every_seconds } => (
            "interval",
            Some(i64::try_from(*every_seconds).unwrap_or(i64::MAX)),
            None,
            None,
        ),
        ScheduleKind::Cron { expr, tz } => ("cron", None, Some(expr.clone()), Some(tz.clone())),
    }
}

const SCHEDULE_COLS: &str = "id, service_id, kind, every_seconds, cron, timezone, payload, enabled, next_due_at";

fn schedule_row(r: &Row<'_>) -> rusqlite::Result<Schedule> {
    let kind = match r.get::<_, String>(2)?.as_str() {
        "interval" => ScheduleKind::Interval {
            every_seconds: r
                .get::<_, Option<i64>>(3)?
                .ok_or_else(|| bad_col(3, "missing every_seconds"))? as u64,
        },
        "cron" => ScheduleKind::Cron {
            expr: r
                .get::<_, Option<String>>(4)?
                .ok_or_else(|| bad_col(4, "missing cron"))?,
            tz: r
                .get::<_, Option<String>>(5)?
                .ok_or_else(|| bad_col(5, "missing timezone"))?,
        },
        other => return Err(bad_col(2, format!("unknown schedule kind `{other}`"))),
    };
    Ok(Schedule {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        service_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        kind,
        payload: json_col(&r.get::<_, String>(6)?, 6)?,
        enabled: r.get::<_, i64>(7)? != 0,
        next_due_ms: r.get(8)?,
    })
}

const EVENT_COLS: &str = "id, ts, tenant_id, service_id, kind, data";

fn event_row(r: &Row<'_>) -> rusqlite::Result<NodeEvent> {
    Ok(NodeEvent {
        id: parse_col(&r.get::<_, String>(0)?, 0)?,
        ts_ms: r.get(1)?,
        tenant: r
            .get::<_, Option<String>>(2)?
            .map(|t| parse_col::<TenantId>(&t, 2))
            .transpose()?,
        service: r
            .get::<_, Option<String>>(3)?
            .map(|s| parse_col::<ServiceId>(&s, 3))
            .transpose()?,
        kind: r.get(4)?,
        data: json_col(&r.get::<_, String>(5)?, 5)?,
    })
}

// ---- query helpers ---------------------------------------------------------------------------

const SDK_COLS: &str = "name, service_id, description, state, created_at, removed_at";

fn sdk_row(r: &Row<'_>) -> rusqlite::Result<Sdk> {
    Ok(Sdk {
        name: r.get(0)?,
        service_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        description: r.get(2)?,
        state: if r.get::<_, String>(3)? == "removed" {
            SdkState::Removed
        } else {
            SdkState::Active
        },
        created_at_ms: r.get(4)?,
        removed_at_ms: r.get(5)?,
    })
}

const SDK_RELEASE_COLS: &str = "sdk, version, version_no, members, contract, created_at";

fn sdk_release_row(r: &Row<'_>) -> rusqlite::Result<SdkRelease> {
    Ok(SdkRelease {
        sdk: r.get(0)?,
        version: r.get(1)?,
        version_no: VersionNo(r.get::<_, i64>(2)? as u32),
        members: json_col(&r.get::<_, String>(3)?, 3)?,
        contract: r.get(4)?,
        created_at_ms: r.get(5)?,
    })
}

const SDK_CHANNEL_COLS: &str = "sdk, channel, version, previous, updated_at";

fn sdk_channel_row(r: &Row<'_>) -> rusqlite::Result<SdkChannel> {
    Ok(SdkChannel {
        sdk: r.get(0)?,
        channel: r.get(1)?,
        version: r.get(2)?,
        previous: r.get(3)?,
        updated_at_ms: r.get(4)?,
    })
}

const SDK_GRANT_COLS: &str = "scope_kind, scope_id, sdk, effect, version_req, channel, created_by, updated_at";

fn sdk_grant_row(r: &Row<'_>) -> rusqlite::Result<SdkGrant> {
    let kind: String = r.get(0)?;
    let id: String = r.get(1)?;
    let scope = GrantScope::from_parts(&kind, &id).map_err(|e| bad_col(1, e))?;
    let effect = match r.get::<_, Option<String>>(3)?.as_deref() {
        Some("allow") => Some(GrantEffect::Allow),
        Some("deny") => Some(GrantEffect::Deny),
        _ => None,
    };
    Ok(SdkGrant {
        scope,
        sdk: r.get(2)?,
        effect,
        version_req: r.get(4)?,
        channel: r.get(5)?,
        created_by: r.get(6)?,
        updated_at_ms: r.get(7)?,
    })
}

/// The SDK part of the route snapshot: what the data plane binds calls with.
fn sdk_snapshot(c: &Connection) -> Result<SdkSnapshot> {
    let sdks = c
        .prepare_cached(&format!("SELECT {SDK_COLS} FROM sdks ORDER BY name"))?
        .query_map([], sdk_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let releases = c
        .prepare_cached(
            "SELECT r.sdk, r.version, k.service_id, r.version_no, v.source_digest, s.runtime, r.members \
             FROM sdk_releases r JOIN sdks k ON k.name = r.sdk \
             JOIN versions v ON v.service_id = k.service_id AND v.number = r.version_no \
             JOIN services s ON s.id = k.service_id ORDER BY r.sdk, r.created_at",
        )?
        .query_map([], |r| {
            Ok(SdkTarget {
                sdk: r.get(0)?,
                version: r.get(1)?,
                service: parse_col(&r.get::<_, String>(2)?, 2)?,
                version_no: VersionNo(r.get::<_, i64>(3)? as u32),
                digest: parse_col(&r.get::<_, String>(4)?, 4)?,
                runtime: parse_col(&r.get::<_, String>(5)?, 5)?,
                members: json_col(&r.get::<_, String>(6)?, 6)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let channels = c
        .prepare_cached(&format!(
            "SELECT {SDK_CHANNEL_COLS} FROM sdk_channels ORDER BY sdk, channel"
        ))?
        .query_map([], sdk_channel_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let grants = sdk_snapshot_grants(c)?;
    Ok(SdkSnapshot {
        sdks,
        releases,
        channels,
        grants,
    })
}

fn sdk_snapshot_grants(c: &Connection) -> Result<Vec<SdkGrant>> {
    Ok(c.prepare_cached(&format!(
        "SELECT {SDK_GRANT_COLS} FROM sdk_grants ORDER BY scope_kind, scope_id, sdk"
    ))?
    .query_map([], sdk_grant_row)?
    .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn sdk_by_name(c: &Connection, name: &str) -> Result<Option<Sdk>> {
    Ok(
        c.prepare_cached(&format!("SELECT {SDK_COLS} FROM sdks WHERE name = ?1"))?
            .query_row([name], sdk_row)
            .optional()?,
    )
}

fn tenant_by_id(c: &Connection, id: TenantId) -> Result<Option<Tenant>> {
    Ok(
        c.prepare_cached(&format!("SELECT {TENANT_COLS} FROM tenants WHERE id = ?1"))?
            .query_row([id.to_string()], tenant_row)
            .optional()?,
    )
}

/// Insert a key of `tenant` (minted by `parent`).
fn insert_key(c: &Connection, tenant: TenantId, k: NewKey, parent: Option<KeyId>) -> Result<ApiKey> {
    require_tenant(c, tenant)?;
    // The parent must still be live in this transaction: a revocation that committed after the
    // parent authenticated would otherwise miss the new child (KEY-035).
    if let Some(p) = parent {
        let live: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM api_keys WHERE id = ?1 AND tenant_id = ?2 AND revoked_at IS NULL)",
            params![p.to_string(), tenant.to_string()],
            |r| r.get(0),
        )?;
        if !live {
            return Err(StoreError::NotFound);
        }
    }
    let scopes = to_json(&k.scopes)?;
    let created = now_ms();
    let key = k.id.to_string();
    c.execute(
        "INSERT INTO api_keys (id, tenant_id, name, secret_hmac, scopes, all_projects, all_environments, expires_at, \
           created_at, revoked_at, parent_key_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10)",
        params![
            key,
            tenant.to_string(),
            k.name,
            k.hmac,
            scopes,
            k.project_ids.is_none(),
            k.environments.is_none(),
            k.expires_at_ms,
            created,
            parent.map(|p| p.to_string())
        ],
    )
    .map_err(|e| {
        if is_unique_violation(&e) {
            StoreError::Conflict("key_exists")
        } else {
            e.into()
        }
    })?;
    for p in k.project_ids.iter().flatten() {
        c.execute(
            "INSERT OR IGNORE INTO api_key_projects (key_id, tenant_id, project_id) VALUES (?1, ?2, ?3)",
            params![key, tenant.to_string(), p.to_string()],
        )?;
    }
    for e in k.environments.iter().flatten() {
        c.execute(
            "INSERT OR IGNORE INTO api_key_environments (key_id, environment) VALUES (?1, ?2)",
            params![key, e],
        )?;
    }
    Ok(ApiKey {
        id: k.id,
        tenant_id: tenant,
        name: k.name,
        scopes: k.scopes,
        project_ids: k.project_ids,
        environments: k.environments,
        expires_at_ms: k.expires_at_ms,
        created_at_ms: created,
        last_used_at_ms: None,
        revoked: false,
        parent_key_id: parent,
        hmac: k.hmac,
    })
}

/// Keys of `tenant` neither revoked nor expired at `now_ms`.
fn live_keys(c: &Connection, tenant: TenantId, now_ms: UnixMs) -> Result<u64> {
    let n: i64 = c
        .prepare_cached(
            "SELECT count(*) FROM api_keys WHERE tenant_id = ?1 AND revoked_at IS NULL \
             AND (expires_at IS NULL OR expires_at > ?2)",
        )?
        .query_row(params![tenant.to_string(), now_ms], |r| r.get(0))?;
    Ok(u64::try_from(n).unwrap_or(0))
}

fn require_tenant(c: &Connection, id: TenantId) -> Result<Tenant> {
    tenant_by_id(c, id)?.ok_or(StoreError::NotFound)
}

/// Tenant-scoped lookup: a service of another tenant behaves as missing.
fn service_by_id(c: &Connection, scope: TenantScope, id: ServiceId) -> Result<Option<Service>> {
    let svc: Option<Service> = c
        .prepare_cached(&format!("SELECT {SERVICE_COLS} FROM services WHERE id = ?1"))?
        .query_row([id.to_string()], service_row)
        .optional()?;
    Ok(svc.filter(|s| match scope {
        TenantScope::Operator => true,
        TenantScope::Tenant(t) => s.tenant_id == t,
    }))
}

fn require_service(c: &Connection, id: ServiceId) -> Result<Service> {
    service_by_id(c, TenantScope::Operator, id)?.ok_or(StoreError::NotFound)
}

fn project_by_slug(c: &Connection, tenant: TenantId, slug: &str) -> Result<Option<Project>> {
    Ok(c.prepare_cached(&format!(
        "SELECT {PROJECT_COLS} FROM projects WHERE tenant_id = ?1 AND slug = ?2"
    ))?
    .query_row(params![tenant.to_string(), slug], project_row)
    .optional()?)
}

fn insert_project(c: &Connection, p: &Project) -> Result<()> {
    c.execute(
        "INSERT INTO projects (id, tenant_id, slug, name, created_at, updated_at, egress) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            p.id.to_string(),
            p.tenant_id.to_string(),
            p.slug,
            p.name,
            p.created_at_ms,
            p.updated_at_ms,
            p.egress.as_ref().map(to_json).transpose()?
        ],
    )
    .map_err(|e| {
        if is_unique_violation(&e) {
            StoreError::Conflict("project_slug_taken")
        } else {
            e.into()
        }
    })?;
    set_project_environments(c, p.id, &p.environments)
}

/// Makes `names` the project's environments, in order. Environments not listed are deleted, so the
/// caller checks first that no service is in one (the foreign key would refuse it).
fn set_project_environments(c: &Connection, project: ProjectId, names: &[String]) -> Result<()> {
    let id = project.to_string();
    for (position, name) in names.iter().enumerate() {
        c.execute(
            "INSERT INTO project_environments (project_id, name, position) VALUES (?1, ?2, ?3) \
             ON CONFLICT (project_id, name) DO UPDATE SET position = excluded.position",
            params![id, name, position as i64],
        )?;
    }
    let keep = to_json(&names)?;
    c.execute(
        "DELETE FROM project_environments WHERE project_id = ?1 AND name NOT IN (SELECT value FROM json_each(?2))",
        params![id, keep],
    )?;
    Ok(())
}

/// The `default` project every tenant has: its id derives from the tenant's (the schema
/// migration derives the same ids in SQL).
fn default_project_row(tenant: TenantId, now: UnixMs) -> Project {
    Project {
        id: rt_types::default_project_id(tenant),
        tenant_id: tenant,
        slug: rt_types::DEFAULT_PROJECT.to_string(),
        name: "Default".to_string(),
        environments: rt_types::default_project_environments(),
        egress: None,
        created_at_ms: now,
        updated_at_ms: now,
    }
}

/// A display name: not blank, at most [`rt_types::MAX_PROJECT_NAME_LEN`] characters, trimmed.
fn check_project_name(name: &str) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > rt_types::MAX_PROJECT_NAME_LEN {
        return Err(StoreError::Invalid(format!(
            "`name` must be 1 to {} characters",
            rt_types::MAX_PROJECT_NAME_LEN
        )));
    }
    Ok(name.to_string())
}

/// The project a service of `tenant` is created in: it must exist (the `default` one is created
/// on demand) and list `environment`.
fn project_for_service(c: &Connection, tenant: TenantId, project: &str, environment: &str) -> Result<Project> {
    let found = match project_by_ref(c, tenant, project)? {
        Some(p) => p,
        None if project == rt_types::DEFAULT_PROJECT => {
            let p = default_project_row(tenant, now_ms());
            insert_project(c, &p)?;
            p
        }
        None => return Err(StoreError::Invalid(format!("project `{project}` does not exist"))),
    };
    if !found.environments.iter().any(|e| e == environment) {
        return Err(StoreError::Invalid(format!(
            "`{environment}` is not an environment of project `{}`",
            found.slug
        )));
    }
    Ok(found)
}

/// A tenant's project named by its id (`prj_…`) or its slug.
fn project_by_ref(c: &Connection, tenant: TenantId, project: &str) -> Result<Option<Project>> {
    match project.parse::<ProjectId>() {
        Ok(id) if project.starts_with("prj_") => Ok(c
            .prepare_cached(&format!(
                "SELECT {PROJECT_COLS} FROM projects WHERE id = ?1 AND tenant_id = ?2"
            ))?
            .query_row(params![id.to_string(), tenant.to_string()], project_row)
            .optional()?),
        _ => project_by_slug(c, tenant, project),
    }
}

fn secret_ref_row(r: &Row<'_>) -> rusqlite::Result<SecretRef> {
    let id: String = r.get(0)?;
    Ok(SecretRef {
        service: id
            .parse()
            .map_err(|_| rusqlite::Error::InvalidColumnType(0, "id".into(), rusqlite::types::Type::Text))?,
        name: r.get(1)?,
        path: r.get(2)?,
        field: r.get(3)?,
        kv_version: r.get(4)?,
        last_synced_at_ms: r.get(5)?,
        last_error: r.get(6)?,
    })
}

/// Adds one to the generation of the service's env and secrets.
fn bump_secrets_version(c: &Connection, id: ServiceId) -> Result<SecretsVersion> {
    c.execute(
        "UPDATE services SET secrets_version = secrets_version + 1 WHERE id = ?1",
        [id.to_string()],
    )?;
    let v: i64 = c.query_row(
        "SELECT secrets_version FROM services WHERE id = ?1",
        [id.to_string()],
        |r| r.get(0),
    )?;
    Ok(SecretsVersion(v as u64))
}

fn load_schedule(c: &Connection, id: ScheduleId) -> Result<Option<Schedule>> {
    Ok(
        c.prepare_cached(&format!("SELECT {SCHEDULE_COLS} FROM schedules WHERE id = ?1"))?
            .query_row([id.to_string()], schedule_row)
            .optional()?,
    )
}

fn check_schedule(s: &NewSchedule) -> Result<()> {
    if let ScheduleKind::Interval { every_seconds: 0 } = s.kind {
        return Err(StoreError::Invalid("interval must be at least 1 second".into()));
    }
    if let ScheduleKind::Cron { expr, .. } = &s.kind {
        if expr.trim().is_empty() {
            return Err(StoreError::Invalid("cron expression is empty".into()));
        }
    }
    if to_json(&s.payload)?.len() > MAX_SCHEDULE_PAYLOAD_BYTES {
        return Err(StoreError::Invalid("schedule payload exceeds 64 KB".into()));
    }
    Ok(())
}

/// An artifact digest is in use while a version names it (source or lock) or a recorded lock
/// lists it (vendored module).
const DIGEST_REFERENCED_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM versions WHERE source_digest = ?1 OR lock_digest = ?1) \
     OR EXISTS(SELECT 1 FROM lock_modules WHERE module_digest = ?1)";

fn clamp_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

#[async_trait]
impl MetaStore for SqliteMetaStore {
    async fn service_compat(&self, id: ServiceId) -> Result<ServiceCompat> {
        SqliteMetaStore::service_compat(self, id).await
    }

    async fn set_service_public_block(&self, id: ServiceId, block: Option<PublicBlock>) -> Result<()> {
        SqliteMetaStore::set_service_public_block(self, id, block).await
    }

    async fn schema_version(&self) -> Result<u32> {
        self.db
            .read(|c| Ok(c.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))?))
            .await
    }

    // ---- tenants & keys ----------------------------------------------------------------------

    async fn create_tenant(&self, t: NewTenant) -> Result<Tenant> {
        self.write(move |c| {
            let tenant = Tenant {
                id: TenantId::new(),
                name: t.name,
                plan: t.plan,
                overrides: t.overrides.unwrap_or(serde_json::Value::Null),
                created_at_ms: now_ms(),
                disabled: false,
            };
            c.execute(
                "INSERT INTO tenants (id, name, plan, overrides, created_at, disabled) VALUES (?1, ?2, ?3, ?4, ?5, 0)",
                params![
                    tenant.id.to_string(),
                    tenant.name,
                    tenant.plan,
                    to_json(&tenant.overrides)?,
                    tenant.created_at_ms
                ],
            )?;
            insert_project(c, &default_project_row(tenant.id, tenant.created_at_ms))?;
            Ok(tenant)
        })
        .await
    }

    async fn get_tenant(&self, id: TenantId) -> Result<Option<Tenant>> {
        self.db.read(move |c| tenant_by_id(c, id)).await
    }

    async fn list_tenants(&self, page: PageReq) -> Result<Page<Tenant>> {
        self.db
            .read(move |c| {
                let limit = page_limit(page.limit);
                let rows = c
                    .prepare_cached(&format!(
                        "SELECT {TENANT_COLS} FROM tenants WHERE id > ?1 ORDER BY id LIMIT ?2"
                    ))?
                    .query_map(params![page.cursor.unwrap_or_default(), limit as i64 + 1], tenant_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |t| t.id.to_string()))
            })
            .await
    }

    async fn update_tenant(&self, id: TenantId, patch: TenantPatch) -> Result<Tenant> {
        self.write(move |c| {
            let cur = require_tenant(c, id)?;
            let t = Tenant {
                name: patch.name.unwrap_or(cur.name),
                plan: patch.plan.unwrap_or(cur.plan),
                overrides: patch.overrides.unwrap_or(cur.overrides),
                disabled: patch.disabled.unwrap_or(cur.disabled),
                ..cur
            };
            c.execute(
                "UPDATE tenants SET name = ?2, plan = ?3, overrides = ?4, disabled = ?5 WHERE id = ?1",
                params![
                    id.to_string(),
                    t.name,
                    t.plan,
                    to_json(&t.overrides)?,
                    i64::from(t.disabled)
                ],
            )?;
            Ok(t)
        })
        .await
    }

    async fn delete_tenant(&self, id: TenantId, purge: bool) -> Result<()> {
        self.write(move |c| {
            require_tenant(c, id)?;
            let key = id.to_string();
            if !purge {
                let n: i64 = c.query_row("SELECT count(*) FROM services WHERE tenant_id = ?1", [&key], |r| {
                    r.get(0)
                })?;
                if n > 0 {
                    return Err(StoreError::Conflict("tenant_not_empty"));
                }
            } else {
                c.execute("DELETE FROM usage WHERE tenant_id = ?1", [&key])?;
                c.execute("DELETE FROM events WHERE tenant_id = ?1", [&key])?;
            }
            // Services, versions, env, secrets, hosts, schedules and keys cascade.
            c.execute("DELETE FROM tenants WHERE id = ?1", [&key])?;
            Ok(())
        })
        .await
    }

    async fn create_key(&self, tenant: TenantId, k: NewKey) -> Result<ApiKey> {
        self.create_child_key(tenant, k, None).await
    }

    async fn create_child_key(&self, tenant: TenantId, k: NewKey, parent: Option<KeyId>) -> Result<ApiKey> {
        self.write(move |c| insert_key(c, tenant, k, parent)).await
    }

    async fn create_child_key_capped(
        &self,
        tenant: TenantId,
        k: NewKey,
        parent: Option<KeyId>,
        max_live: u64,
        now_ms: UnixMs,
    ) -> Result<ApiKey> {
        self.write(move |c| {
            if live_keys(c, tenant, now_ms)? >= max_live {
                return Err(StoreError::Conflict("quota_exceeded"));
            }
            insert_key(c, tenant, k, parent)
        })
        .await
    }

    async fn find_key(&self, id: KeyId) -> Result<Option<ApiKey>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached(&format!("SELECT {KEY_COLS} FROM api_keys WHERE id = ?1"))?
                        .query_row([id.to_string()], key_row)
                        .optional()?,
                )
            })
            .await
    }

    async fn list_keys(&self, tenant: TenantId) -> Result<Vec<ApiKey>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {KEY_COLS} FROM api_keys WHERE tenant_id = ?1 ORDER BY id"
                ))?
                .query_map([tenant.to_string()], key_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn revoke_key(&self, tenant: TenantId, id: KeyId) -> Result<bool> {
        self.write(move |c| {
            let n = c.execute(
                "UPDATE api_keys SET revoked_at = COALESCE(revoked_at, ?3) WHERE id = ?1 AND tenant_id = ?2",
                params![id.to_string(), tenant.to_string(), now_ms()],
            )?;
            Ok(n > 0)
        })
        .await
    }

    async fn count_live_keys(&self, tenant: TenantId, now_ms: UnixMs) -> Result<u64> {
        self.db.read(move |c| live_keys(c, tenant, now_ms)).await
    }

    async fn revoke_key_tree(&self, tenant: TenantId, id: KeyId) -> Result<Vec<KeyId>> {
        self.write(move |c| {
            // The root must be live; its descendants are collected whatever their state (a revoked
            // middle key does not shield the keys below it) and the live ones revoked.
            let ids: Vec<String> = c
                .prepare_cached(
                    "WITH RECURSIVE tree(id) AS ( \
                       SELECT id FROM api_keys WHERE id = ?1 AND tenant_id = ?2 AND revoked_at IS NULL \
                       UNION SELECT k.id FROM api_keys k JOIN tree t ON k.parent_key_id = t.id \
                         WHERE k.tenant_id = ?2) \
                     UPDATE api_keys SET revoked_at = ?3 WHERE revoked_at IS NULL AND id IN (SELECT id FROM tree) \
                     RETURNING id",
                )?
                .query_map(params![id.to_string(), tenant.to_string(), now_ms()], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut out = Vec::with_capacity(ids.len());
            out.push(id);
            for raw in &ids {
                let k: KeyId = parse_col(raw, 0)?;
                if k != id {
                    out.push(k);
                }
            }
            Ok(if ids.is_empty() { Vec::new() } else { out })
        })
        .await
    }

    async fn tenant_projects_among(&self, tenant: TenantId, ids: &[ProjectId]) -> Result<Vec<ProjectId>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let raw = to_json(&ids.iter().map(ToString::to_string).collect::<Vec<_>>())?;
        self.db
            .read(move |c| {
                let found: Vec<String> = c
                    .prepare_cached(
                        "SELECT id FROM projects WHERE tenant_id = ?1 AND id IN (SELECT value FROM json_each(?2))",
                    )?
                    .query_map(params![tenant.to_string(), raw], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                found.iter().map(|s| Ok(parse_col::<ProjectId>(s, 0)?)).collect()
            })
            .await
    }

    async fn touch_key(&self, id: KeyId, at_ms: UnixMs) -> Result<()> {
        self.db
            .call(move |c| {
                c.prepare_cached("UPDATE api_keys SET last_used_at = ?2 WHERE id = ?1")?
                    .execute(params![id.to_string(), at_ms])?;
                Ok(())
            })
            .await
    }

    // ---- projects ----------------------------------------------------------------------------

    async fn create_project(&self, tenant: TenantId, p: NewProject) -> Result<Project> {
        if !rt_types::valid_project_slug(&p.slug) {
            return Err(StoreError::Invalid("slug must match ^[a-z][a-z0-9-]{1,62}$".into()));
        }
        let name = match &p.name {
            Some(n) => check_project_name(n)?,
            None => p.slug.clone(),
        };
        rt_types::check_project_environments(&p.environments).map_err(StoreError::Invalid)?;
        if let Some(egress) = &p.egress {
            egress.validate().map_err(StoreError::Invalid)?;
        }
        self.write(move |c| {
            require_tenant(c, tenant)?;
            let n: i64 = c.query_row(
                "SELECT count(*) FROM projects WHERE tenant_id = ?1",
                [tenant.to_string()],
                |r| r.get(0),
            )?;
            if usize::try_from(n).unwrap_or(usize::MAX) >= rt_types::MAX_PROJECTS_PER_TENANT {
                return Err(StoreError::Conflict("quota_exceeded"));
            }
            let now = now_ms();
            let project = Project {
                id: ProjectId::new(),
                tenant_id: tenant,
                slug: p.slug,
                name,
                environments: p.environments,
                egress: p.egress,
                created_at_ms: now,
                updated_at_ms: now,
            };
            insert_project(c, &project)?;
            Ok(project)
        })
        .await
    }

    async fn get_project(&self, tenant: TenantId, slug: &str) -> Result<Option<Project>> {
        let slug = slug.to_string();
        self.db.read(move |c| project_by_slug(c, tenant, &slug)).await
    }

    async fn get_project_by_id(&self, tenant: TenantId, id: ProjectId) -> Result<Option<Project>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {PROJECT_COLS} FROM projects WHERE id = ?1 AND tenant_id = ?2"
                ))?
                .query_row(params![id.to_string(), tenant.to_string()], project_row)
                .optional()?)
            })
            .await
    }

    async fn list_projects(&self, tenant: TenantId, page: PageReq) -> Result<Page<Project>> {
        self.db
            .read(move |c| {
                let limit = page_limit(page.limit);
                let rows = c
                    .prepare_cached(&format!(
                        "SELECT {PROJECT_COLS} FROM projects WHERE tenant_id = ?1 AND slug > ?2 ORDER BY slug LIMIT ?3"
                    ))?
                    .query_map(
                        params![tenant.to_string(), page.cursor.unwrap_or_default(), limit as i64 + 1],
                        project_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |p| p.slug.clone()))
            })
            .await
    }

    async fn update_project(&self, tenant: TenantId, slug: &str, patch: ProjectPatch) -> Result<Project> {
        let name = patch.name.as_deref().map(check_project_name).transpose()?;
        if let Some(Some(egress)) = &patch.egress {
            egress.validate().map_err(StoreError::Invalid)?;
        }
        if let Some(envs) = &patch.environments {
            rt_types::check_project_environments(envs).map_err(StoreError::Invalid)?;
        }
        let slug = slug.to_string();
        self.write(move |c| {
            let cur = project_by_slug(c, tenant, &slug)?.ok_or(StoreError::NotFound)?;
            if let Some(envs) = &patch.environments {
                let used = c
                    .prepare_cached("SELECT DISTINCT environment FROM services WHERE project_id = ?1")?
                    .query_map([cur.id.to_string()], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if used.iter().any(|e| !envs.contains(e)) {
                    return Err(StoreError::Conflict("environment_in_use"));
                }
                set_project_environments(c, cur.id, envs)?;
            }
            let updated = Project {
                name: name.unwrap_or(cur.name),
                environments: patch.environments.unwrap_or(cur.environments),
                egress: patch.egress.unwrap_or(cur.egress),
                updated_at_ms: now_ms(),
                ..cur
            };
            c.execute(
                "UPDATE projects SET name = ?2, updated_at = ?3, egress = ?4 WHERE id = ?1",
                params![
                    updated.id.to_string(),
                    updated.name,
                    updated.updated_at_ms,
                    updated.egress.as_ref().map(to_json).transpose()?
                ],
            )?;
            Ok(updated)
        })
        .await
    }

    async fn delete_project(&self, tenant: TenantId, slug: &str) -> Result<()> {
        let slug = slug.to_string();
        self.write(move |c| {
            let cur = project_by_slug(c, tenant, &slug)?.ok_or(StoreError::NotFound)?;
            let n: i64 = c.query_row(
                "SELECT count(*) FROM services WHERE project_id = ?1",
                [cur.id.to_string()],
                |r| r.get(0),
            )?;
            if n > 0 {
                return Err(StoreError::Conflict("project_not_empty"));
            }
            c.execute("DELETE FROM projects WHERE id = ?1", [cur.id.to_string()])?;
            Ok(())
        })
        .await
    }

    // ---- services & versions -----------------------------------------------------------------

    async fn create_service(&self, scope: TenantScope, tenant: TenantId, s: NewService) -> Result<Service> {
        self.create_service_capped(scope, tenant, s, WarmFloorCap::NONE).await
    }

    async fn create_service_capped(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
    ) -> Result<Service> {
        self.create_service_limited(scope, tenant, s, cap, 0).await
    }

    async fn create_service_limited(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
        max_services: u32,
    ) -> Result<Service> {
        self.insert_service(scope, tenant, s, cap, max_services, 0).await
    }

    async fn create_preview_limited(
        &self,
        scope: TenantScope,
        tenant: TenantId,
        s: NewService,
        cap: WarmFloorCap,
        max_services: u32,
        max_scratch: u32,
    ) -> Result<Service> {
        self.insert_service(scope, tenant, s, cap, max_services, max_scratch)
            .await
    }

    async fn get_service(&self, scope: TenantScope, id: ServiceId) -> Result<Option<Service>> {
        self.db.read(move |c| service_by_id(c, scope, id)).await
    }

    async fn list_services(&self, scope: TenantScope, filter: ServiceFilter, page: PageReq) -> Result<Page<Service>> {
        self.db
            .read(move |c| {
                let limit = page_limit(page.limit);
                let mut sql = format!("SELECT {SERVICE_COLS} FROM services WHERE id > ?");
                let mut args: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(page.cursor.unwrap_or_default())];
                if let TenantScope::Tenant(t) = scope {
                    sql.push_str(" AND tenant_id = ?");
                    args.push(Box::new(t.to_string()));
                }
                let has_slug = filter.slug.is_some();
                if let Some(slug) = filter.slug {
                    sql.push_str(" AND slug = ?");
                    args.push(Box::new(slug));
                }
                if let Some(project) = filter.project {
                    sql.push_str(" AND project_id = (SELECT id FROM projects WHERE tenant_id = services.tenant_id AND (id = ? OR slug = ?))");
                    args.push(Box::new(project.clone()));
                    args.push(Box::new(project));
                }
                if let Some(environment) = filter.environment {
                    sql.push_str(" AND environment = ?");
                    args.push(Box::new(environment));
                }
                // A key's scope: only services of its projects and environments.
                if let Some(ids) = &filter.project_ids {
                    let list = to_json(&ids.iter().map(ToString::to_string).collect::<Vec<_>>())?;
                    sql.push_str(" AND project_id IN (SELECT value FROM json_each(?))");
                    args.push(Box::new(list));
                }
                if let Some(envs) = &filter.environments {
                    sql.push_str(" AND environment IN (SELECT value FROM json_each(?))");
                    args.push(Box::new(to_json(envs)?));
                }
                if filter.hide_scratch && !has_slug {
                    sql.push_str(" AND json_extract(config, '$.scratch') IS NULL");
                }
                if let Some(of) = filter.scratch_of {
                    sql.push_str(" AND json_extract(config, '$.scratch.of') = ?");
                    args.push(Box::new(of.to_string()));
                }
                sql.push_str(" ORDER BY id LIMIT ?");
                args.push(Box::new(limit as i64 + 1));
                let rows = c
                    .prepare_cached(&sql)?
                    .query_map(rusqlite::params_from_iter(args.iter().map(|a| a.as_ref())), service_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |s| s.id.to_string()))
            })
            .await
    }

    async fn count_services(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c
                    .prepare_cached("SELECT count(*) FROM services WHERE tenant_id = ?1")?
                    .query_row([tenant.to_string()], |r| r.get(0))?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    async fn busiest_service_schedules(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c
                    .prepare_cached(
                        "SELECT COALESCE(MAX(n), 0) FROM (SELECT count(*) AS n FROM schedules sc \
                         JOIN services s ON s.id = sc.service_id WHERE s.tenant_id = ?1 GROUP BY sc.service_id)",
                    )?
                    .query_row([tenant.to_string()], |r| r.get(0))?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    async fn patch_service(
        &self,
        scope: TenantScope,
        id: ServiceId,
        patch: ServicePatch,
        if_match: Option<Etag>,
    ) -> Result<Service> {
        self.patch_service_capped(scope, id, patch, if_match, WarmFloorCap::NONE)
            .await
    }

    async fn patch_service_capped(
        &self,
        scope: TenantScope,
        id: ServiceId,
        patch: ServicePatch,
        if_match: Option<Etag>,
        cap: WarmFloorCap,
    ) -> Result<Service> {
        self.write(move |c| {
            let cur = service_by_id(c, scope, id)?.ok_or(StoreError::NotFound)?;
            if if_match.is_some_and(|e| e != cur.etag) {
                return Err(StoreError::PreconditionFailed);
            }
            let mut config = cur.config.clone();
            if let Some(v) = patch.limits {
                config.limits = v;
            }
            if let Some(v) = patch.scaling {
                check_warm_floor_total(c, cur.tenant_id, Some(id), v.min_instances.unwrap_or(0), cap)?;
                config.scaling = v;
            }
            if let Some(v) = patch.access {
                config.access = v;
            }
            if let Some(v) = patch.triggers {
                config.triggers = v;
            }
            if let Some(v) = patch.ingress {
                config.ingress = v;
            }
            if let Some(v) = patch.egress {
                config.egress = v;
            }
            if let Some(v) = patch.call {
                config.call = v;
            }
            if let Some(v) = patch.wasm {
                config.wasm = v;
            }
            if let Some(v) = patch.deno {
                config.deno = v;
            }
            if let Some(v) = patch.durable {
                config.durable = v;
            }
            if let Some(v) = patch.ws {
                config.ws = v;
            }
            if let Some(v) = patch.events {
                config.events = v;
            }
            if let Some(v) = patch.async_invoke {
                config.async_invoke = v;
            }
            config.enforce_scratch_policy();
            if patch.environment.as_deref().is_some_and(|e| !rt_types::valid_environment(e)) {
                return Err(StoreError::Invalid("environment must match ^[a-z][a-z0-9-]{0,31}$".into()));
            }
            // D-B3: a new environment must be one of the service's project.
            if let Some(env) = patch.environment.as_deref().filter(|e| *e != cur.environment) {
                project_for_service(c, cur.tenant_id, &cur.project_id.to_string(), env)?;
            }
            let svc = Service {
                name: patch.name.or(cur.name),
                profile: patch.profile.or(cur.profile),
                environment: patch.environment.unwrap_or(cur.environment),
                config,
                etag: Etag(cur.etag.0 + 1),
                updated_at_ms: now_ms(),
                ..cur
            };
            c.execute(
                "UPDATE services SET name = ?2, profile = ?3, config = ?4, etag = ?5, updated_at = ?6, environment = ?7 WHERE id = ?1",
                params![
                    id.to_string(),
                    svc.name,
                    svc.profile.map(Profile::as_str),
                    to_json(&svc.config)?,
                    clamp_i64(svc.etag.0),
                    svc.updated_at_ms,
                    svc.environment
                ],
            )?;
            Ok(svc)
        })
        .await
    }

    async fn expired_scratch(&self, now: UnixMs, limit: u32) -> Result<Vec<Service>> {
        self.db
            .read(move |c| {
                let sql = format!(
                    "SELECT {SERVICE_COLS} FROM services WHERE json_extract(config, '$.scratch.expires_at') <= ?1 \
                     ORDER BY id LIMIT ?2"
                );
                let rows = c
                    .prepare_cached(&sql)?
                    .query_map(params![now, i64::from(limit)], service_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    async fn add_project_environment(&self, tenant: TenantId, project: &str, environment: &str) -> Result<bool> {
        let (project, environment) = (project.to_string(), environment.to_string());
        self.write(move |c| {
            let cur = match project_by_slug(c, tenant, &project)? {
                Some(p) => p,
                None if project == rt_types::DEFAULT_PROJECT => {
                    let p = default_project_row(tenant, now_ms());
                    insert_project(c, &p)?;
                    p
                }
                None => return Err(StoreError::NotFound),
            };
            if cur.environments.contains(&environment) {
                return Ok(false);
            }
            let mut envs = cur.environments;
            envs.push(environment);
            rt_types::check_project_environments(&envs).map_err(StoreError::Invalid)?;
            set_project_environments(c, cur.id, &envs)?;
            Ok(true)
        })
        .await
    }

    async fn drop_project_environment(&self, tenant: TenantId, project: &str, environment: &str) -> Result<()> {
        let (project, environment) = (project.to_string(), environment.to_string());
        self.write(move |c| {
            let Some(cur) = project_by_slug(c, tenant, &project)? else {
                return Ok(());
            };
            let used: i64 = c.query_row(
                "SELECT count(*) FROM services WHERE project_id = ?1 AND environment = ?2",
                params![cur.id.to_string(), environment],
                |r| r.get(0),
            )?;
            if used > 0 || !cur.environments.contains(&environment) {
                return Ok(());
            }
            let envs: Vec<String> = cur.environments.into_iter().filter(|e| *e != environment).collect();
            set_project_environments(c, cur.id, &envs)
        })
        .await
    }

    async fn delete_service(&self, scope: TenantScope, id: ServiceId, _keep_data: bool) -> Result<()> {
        // `keep_data` concerns files owned by the data store / queue; metadata always goes.
        self.write(move |c| {
            service_by_id(c, scope, id)?.ok_or(StoreError::NotFound)?;
            // Versions, env, secrets, hosts and schedules cascade (usage and events are history).
            c.execute("DELETE FROM services WHERE id = ?1", [id.to_string()])?;
            Ok(())
        })
        .await
    }

    async fn add_version(&self, id: ServiceId, v: NewVersion) -> Result<Version> {
        self.add_version_with_migrations(id, v, Vec::new()).await
    }

    async fn set_version_migrations(&self, id: ServiceId, v: VersionNo, files: Vec<MigrationFile>) -> Result<()> {
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let (list, live, origin): (Option<String>, bool, Option<String>) = c
                .query_row(
                    "SELECT migrations, is_live, origin FROM versions WHERE service_id = ?1 AND number = ?2",
                    params![key, v.0],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
                .ok_or(StoreError::NotFound)?;
            if list.is_some() || origin.is_some() {
                return Err(StoreError::Conflict("migrations_already_set"));
            }
            if live {
                return Err(StoreError::Conflict("version_is_live"));
            }
            let (list, sql) = migration_cols(&files)?;
            c.execute(
                "UPDATE versions SET migrations = ?3, migrations_sql = ?4 WHERE service_id = ?1 AND number = ?2",
                params![key, v.0, list, sql],
            )?;
            Ok(())
        })
        .await
    }

    async fn version_migration_files(&self, id: ServiceId, v: VersionNo) -> Result<Vec<MigrationFile>> {
        self.write(move |c| {
            let sql: Option<Option<String>> = c
                .query_row(
                    "SELECT migrations_sql FROM versions WHERE service_id = ?1 AND number = ?2",
                    params![id.to_string(), v.0],
                    |r| r.get(0),
                )
                .optional()?;
            match sql.ok_or(StoreError::NotFound)? {
                Some(text) => serde_json::from_str(&text).map_err(|e| StoreError::Corrupt(e.to_string())),
                None => Ok(Vec::new()),
            }
        })
        .await
    }

    async fn add_version_with_migrations(
        &self,
        id: ServiceId,
        v: NewVersion,
        files: Vec<MigrationFile>,
    ) -> Result<Version> {
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let number: i64 = c.query_row(
                "SELECT COALESCE(MAX(number), 0) + 1 FROM versions WHERE service_id = ?1",
                [&key],
                |r| r.get(0),
            )?; // LCOV_EXCL_LINE: require_service reads the live version of the same table, so a damaged versions table fails there first
            let now = now_ms();
            let (list, sql) = migration_cols(&files)?;
            let (state, started) = match v.compile {
                CompileMode::Eager => (BuildState::Building, Some(now)),
                CompileMode::Lazy => (BuildState::Pending, None),
            };
            c.execute(
                "INSERT INTO versions (service_id, number, source_digest, lock_digest, build_state, pending_reason, failure, created_at, build_started_at, migrations, migrations_sql) \
                 VALUES (?1, ?2, ?3, NULL, ?4, NULL, NULL, ?5, ?6, ?7, ?8)",
                params![key, number, v.source_digest.to_string(), state_str(state), now, started, list, sql],
            )?;
            Ok(Version {
                service_id: id,
                number: VersionNo(number as u32),
                source_digest: v.source_digest,
                lock_digest: None,
                build_state: state,
                pending_reason: None,
                failure: None,
                created_at_ms: now,
                bundle_digest: None,
                origin: None,
                migrations: files.iter().map(MigrationFile::entry).collect(),
                meta: None,
            })
        })
        .await
    }

    async fn reserve_fetching_version(&self, id: ServiceId) -> Result<Version> {
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let number: i64 = c.query_row(
                "SELECT COALESCE(MAX(number), 0) + 1 FROM versions WHERE service_id = ?1",
                [&key],
                |r| r.get(0),
            )?; // LCOV_EXCL_LINE: require_service reads the live version of the same table, so a damaged versions table fails there first
            let now = now_ms();
            c.execute(
                "INSERT INTO versions (service_id, number, source_digest, build_state, pending_reason, created_at) \
                 VALUES (?1, ?2, ?3, 'pending', ?4, ?5)",
                params![key, number, Digest::NONE.to_string(), rt_types::PENDING_FETCHING, now],
            )?;
            Ok(Version {
                service_id: id,
                number: VersionNo(number as u32),
                source_digest: Digest::NONE,
                lock_digest: None,
                build_state: BuildState::Pending,
                pending_reason: Some(rt_types::PENDING_FETCHING.to_string()),
                failure: None,
                created_at_ms: now,
                bundle_digest: None,
                origin: None,
                migrations: Vec::new(),
                meta: None,
            })
        })
        .await
    }

    async fn fill_fetching_version(
        &self,
        id: ServiceId,
        n: VersionNo,
        v: NewVersion,
        files: Vec<MigrationFile>,
    ) -> Result<Version> {
        self.write(move |c| {
            let (list, sql) = migration_cols(&files)?;
            let (state, started) = match v.compile {
                CompileMode::Eager => (BuildState::Building, Some(now_ms())),
                CompileMode::Lazy => (BuildState::Pending, None),
            };
            let changed = c.execute(
                "UPDATE versions SET source_digest = ?3, build_state = ?4, pending_reason = NULL, \
                 build_started_at = ?5, migrations = ?6, migrations_sql = ?7 \
                 WHERE service_id = ?1 AND number = ?2 AND build_state = 'pending' AND pending_reason = ?8",
                params![
                    id.to_string(),
                    n.0,
                    v.source_digest.to_string(),
                    state_str(state),
                    started,
                    list,
                    sql,
                    rt_types::PENDING_FETCHING
                ],
            )?;
            if changed == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(c.query_row(
                &format!("SELECT {VERSION_COLS} FROM versions WHERE service_id = ?1 AND number = ?2"),
                params![id.to_string(), n.0],
                version_row,
            )?)
        })
        .await
    }

    async fn fail_interrupted_fetches(&self) -> Result<u64> {
        self.write(move |c| {
            let failure = to_json(&BuildFailure::new(
                rt_types::BuildFailReason::FetchFailed,
                "the node restarted during the fetch",
            ))?;
            let n = c.execute(
                "UPDATE versions SET build_state = 'failed', pending_reason = NULL, failure = ?1, \
                 activate_after_build = NULL WHERE build_state = 'pending' AND pending_reason = ?2",
                params![failure, rt_types::PENDING_FETCHING],
            )?;
            Ok(n as u64)
        })
        .await
    }

    async fn import_begin(&self, tenant: TenantId, slug: String) -> Result<String> {
        self.write(move |c| {
            // One import per tenant at a time, so this repeats for no two notes.
            let now = now_ms();
            let id = format!("{tenant}/{slug}/{now}");
            c.execute(
                "INSERT INTO pending_imports (id, tenant_id, slug, started_at) VALUES (?1, ?2, ?3, ?4)",
                params![id, tenant.to_string(), slug, now],
            )?;
            Ok(id)
        })
        .await
    }

    async fn import_bind(&self, import: String, service: ServiceId) -> Result<()> {
        self.write(move |c| {
            c.execute(
                "UPDATE pending_imports SET service_id = ?2 WHERE id = ?1",
                params![import, service.to_string()],
            )?;
            Ok(())
        })
        .await
    }

    async fn import_end(&self, import: String) -> Result<()> {
        self.write(move |c| {
            c.execute("DELETE FROM pending_imports WHERE id = ?1", [import])?;
            Ok(())
        })
        .await
    }

    async fn open_imports(&self) -> Result<Vec<(String, Option<ServiceId>)>> {
        self.db
            .read(move |c| {
                let rows: Vec<(String, Option<String>)> = c
                    .prepare(
                        "SELECT p.id, COALESCE(p.service_id, ( \
                            SELECT s.id FROM services s WHERE s.tenant_id = p.tenant_id AND s.slug = p.slug \
                            AND s.created_at >= p.started_at \
                            AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.service_id = s.id))) \
                         FROM pending_imports p ORDER BY p.id",
                    )?
                    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?;
                Ok(rows
                    .into_iter()
                    .map(|(id, svc)| (id, svc.and_then(|s| s.parse().ok())))
                    .collect())
            })
            .await
    }

    async fn set_version_deploy(
        &self,
        id: ServiceId,
        v: VersionNo,
        meta: Option<serde_json::Value>,
        activate_by: Option<String>,
    ) -> Result<()> {
        self.write(move |c| {
            let meta = meta.as_ref().map(to_json).transpose()?;
            let n = c.execute(
                "UPDATE versions SET meta = ?3, activate_after_build = ?4 WHERE service_id = ?1 AND number = ?2",
                params![id.to_string(), v.0, meta, activate_by],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    async fn take_version_activation(&self, id: ServiceId, v: VersionNo) -> Result<Option<String>> {
        self.write(move |c| {
            let key = id.to_string();
            let actor: Option<String> = c
                .query_row(
                    "SELECT activate_after_build FROM versions WHERE service_id = ?1 AND number = ?2",
                    params![key, v.0],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            if actor.is_some() {
                c.execute(
                    "UPDATE versions SET activate_after_build = NULL WHERE service_id = ?1 AND number = ?2",
                    params![key, v.0],
                )?;
            }
            Ok(actor)
        })
        .await
    }

    async fn adopt_version(&self, parent: ServiceId, source: ServiceId, source_version: VersionNo) -> Result<Version> {
        self.write(move |c| {
            if parent == source {
                return Err(StoreError::Invalid("a service cannot adopt its own version".into()));
            }
            let to = require_service(c, parent)?;
            let from = require_service(c, source)?;
            // Callers load both through their key's scope; this holds even if one forgets.
            if to.tenant_id != from.tenant_id || to.project_id != from.project_id {
                return Err(StoreError::NotFound);
            }
            if to.runtime != from.runtime {
                return Err(StoreError::Conflict("runtime_mismatch"));
            }
            let src = c
                .prepare_cached(&format!(
                    "SELECT {VERSION_COLS} FROM versions WHERE service_id = ?1 AND number = ?2"
                ))?
                .query_row(params![source.to_string(), source_version.0], version_row)
                .optional()?
                .ok_or(StoreError::NotFound)?;
            if src.build_state != BuildState::Ready {
                return Err(StoreError::Conflict("version_not_ready"));
            }
            let key = parent.to_string();
            let existing = c
                .prepare_cached(&format!(
                    "SELECT {VERSION_COLS} FROM versions WHERE service_id = ?1 \
                     AND json_extract(origin, '$.service') = ?2 AND json_extract(origin, '$.version') = ?3 \
                     ORDER BY number DESC LIMIT 1"
                ))?
                .query_row(params![key, source.to_string(), source_version.0], version_row)
                .optional()?;
            if let Some(mut v) = existing {
                // The WASM route can give the source its list after the first adoption.
                if v.migrations.is_empty() && !src.migrations.is_empty() {
                    c.execute(
                        "UPDATE versions SET (migrations, migrations_sql) = \
                         (SELECT migrations, migrations_sql FROM versions WHERE service_id = ?3 AND number = ?4) \
                         WHERE service_id = ?1 AND number = ?2",
                        params![key, v.number.0, source.to_string(), source_version.0],
                    )?;
                    v.migrations = src.migrations;
                }
                return Ok(v);
            }
            let number: i64 = c.query_row(
                "SELECT COALESCE(MAX(number), 0) + 1 FROM versions WHERE service_id = ?1",
                [&key],
                |r| r.get(0),
            )?;
            let now = now_ms();
            let origin = VersionOrigin {
                service: source,
                version: source_version,
            };
            c.execute(
                "INSERT INTO versions (service_id, number, source_digest, lock_digest, bundle_digest, build_state, created_at, origin, migrations, migrations_sql, meta) \
                 SELECT ?1, ?2, ?3, ?4, ?5, 'ready', ?6, ?7, migrations, migrations_sql, meta \
                 FROM versions WHERE service_id = ?8 AND number = ?9",
                params![
                    key,
                    number,
                    src.source_digest.to_string(),
                    src.lock_digest.map(|d| d.to_string()),
                    src.bundle_digest.map(|d| d.to_string()),
                    now,
                    to_json(&origin)?,
                    source.to_string(),
                    source_version.0,
                ],
            )?;
            Ok(Version {
                service_id: parent,
                number: VersionNo(number as u32),
                pending_reason: None,
                failure: None,
                created_at_ms: now,
                origin: Some(origin),
                ..src
            })
        })
        .await
    }

    async fn create_switch(&self, id: ServiceId, s: NewSwitch) -> Result<Switch> {
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let target: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM versions WHERE service_id = ?1 AND number = ?2)",
                params![key, s.to_version.0],
                |r| r.get(0),
            )?;
            if !target {
                return Err(StoreError::NotFound);
            }
            // Strictly increasing per service: "the last 3" and paging order by id, and two ULIDs
            // of one millisecond are in random order.
            let last: Option<String> = c.query_row(
                "SELECT MAX(id) FROM version_switches WHERE service_id = ?1",
                [&key],
                |r| r.get(0),
            )?;
            let mut switch = SwitchId::new();
            if let Some(last) = last {
                let last: SwitchId = parse_col(&last, 0)?;
                if last >= switch {
                    // LCOV_EXCL_START: overflow needs the largest possible ULID
                    let next = last
                        .ulid()
                        .increment()
                        .ok_or(StoreError::Conflict("switch_in_progress"))?;
                    // LCOV_EXCL_STOP
                    switch = SwitchId::from_ulid(next);
                }
            }
            let now = now_ms();
            c.execute(
                "INSERT INTO version_switches (id, service_id, kind, state, source_service, source_version, \
                 from_version, to_version, created_by, created_at, updated_at) \
                 VALUES (?1, ?2, ?3, 'preparing', ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
                params![
                    switch.to_string(),
                    key,
                    switch_kind_str(s.kind),
                    s.source.map(|o| o.service.to_string()),
                    s.source.map(|o| o.version.0),
                    s.from_version.map(|v| v.0),
                    s.to_version.0,
                    s.created_by,
                    now,
                ],
            )
            .map_err(active_switch_conflict)?;
            Ok(Switch {
                id: switch,
                service_id: id,
                kind: s.kind,
                state: SwitchState::Preparing,
                source: s.source,
                from_version: s.from_version,
                to_version: s.to_version,
                error: None,
                interrupted: false,
                drain_deadline_ms: None,
                created_by: s.created_by,
                created_at_ms: now,
                updated_at_ms: now,
            })
        })
        .await
    }

    async fn flip_switch(
        &self,
        id: ServiceId,
        switch: SwitchId,
        if_match: Option<Etag>,
        drain_deadline_ms: UnixMs,
    ) -> Result<(Service, Switch)> {
        self.write(move |c| {
            let key = id.to_string();
            let read_row = |c: &Connection| {
                c.query_row(
                    &format!("SELECT {SWITCH_COLS} FROM version_switches WHERE id = ?1 AND service_id = ?2"),
                    params![switch.to_string(), key],
                    switch_row,
                )
                .optional()
            };
            let row = read_row(c)?.ok_or(StoreError::NotFound)?;
            if !matches!(row.state, SwitchState::Preparing | SwitchState::Migrating) {
                return Err(StoreError::Conflict("switch_not_open"));
            }
            let from = require_service(c, id)?.live_version;
            let service = set_live_tx(c, id, row.to_version, if_match)?;
            let state = match from {
                Some(v) if v != row.to_version => SwitchState::Draining,
                _ => SwitchState::Completed,
            };
            c.execute(
                "UPDATE version_switches SET state = ?2, from_version = ?3, drain_deadline = ?4, updated_at = ?5 \
                 WHERE id = ?1",
                params![
                    switch.to_string(),
                    switch_state_str(state),
                    from.map(|v| v.0),
                    (state == SwitchState::Draining).then_some(drain_deadline_ms),
                    now_ms(),
                ],
            )?;
            let row = read_row(c)?.ok_or(StoreError::NotFound)?;
            Ok((service, row))
        })
        .await
    }

    async fn update_switch(&self, id: ServiceId, switch: SwitchId, patch: SwitchPatch) -> Result<Switch> {
        self.write(move |c| {
            let changed = c
                .execute(
                    "UPDATE version_switches SET state = COALESCE(?3, state), from_version = COALESCE(?4, from_version), \
                     drain_deadline = COALESCE(?5, drain_deadline), error = COALESCE(?6, error), updated_at = ?7 \
                     WHERE id = ?1 AND service_id = ?2",
                    params![
                        switch.to_string(),
                        id.to_string(),
                        patch.state.map(switch_state_str),
                        patch.from_version.map(|v| v.0),
                        patch.drain_deadline_ms,
                        patch.error,
                        now_ms(),
                    ],
                )
                .map_err(active_switch_conflict)?;
            if changed == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(c.query_row(
                &format!("SELECT {SWITCH_COLS} FROM version_switches WHERE id = ?1"),
                [switch.to_string()],
                switch_row,
            )?)
        })
        .await
    }

    async fn get_switch(&self, id: ServiceId, switch: SwitchId) -> Result<Option<Switch>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {SWITCH_COLS} FROM version_switches WHERE id = ?1 AND service_id = ?2"
                ))?
                .query_row(params![switch.to_string(), id.to_string()], switch_row)
                .optional()?)
            })
            .await
    }

    async fn list_switches(&self, id: ServiceId, page: PageReq) -> Result<Page<Switch>> {
        self.db
            .read(move |c| {
                let limit = page_limit(page.limit);
                let rows = c
                    .prepare_cached(&format!(
                        "SELECT {SWITCH_COLS} FROM version_switches WHERE service_id = ?1 \
                         AND (?2 IS NULL OR id < ?2) ORDER BY id DESC LIMIT ?3"
                    ))?
                    .query_map(params![id.to_string(), page.cursor, limit as i64 + 1], switch_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |s| s.id.to_string()))
            })
            .await
    }

    async fn recover_switches(&self) -> Result<u64> {
        self.write(move |c| {
            let now = now_ms();
            let failed = c.execute(
                "UPDATE version_switches SET state = 'failed', error = 'interrupted', interrupted = 1, updated_at = ?1 \
                 WHERE state IN ('preparing', 'migrating')",
                [now],
            )?;
            let drained = c.execute(
                "UPDATE version_switches SET state = 'completed', interrupted = 1, updated_at = ?1 \
                 WHERE state = 'draining'",
                [now],
            )?;
            Ok((failed + drained) as u64)
        })
        .await
    }

    async fn get_version(&self, id: ServiceId, v: VersionNo) -> Result<Option<Version>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {VERSION_COLS} FROM versions WHERE service_id = ?1 AND number = ?2"
                ))?
                .query_row(params![id.to_string(), v.0], version_row)
                .optional()?)
            })
            .await
    }

    async fn list_versions(&self, id: ServiceId) -> Result<Vec<Version>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {VERSION_COLS} FROM versions WHERE service_id = ?1 ORDER BY number"
                ))?
                .query_map([id.to_string()], version_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn set_build_state(
        &self,
        id: ServiceId,
        v: VersionNo,
        state: BuildState,
        failure: Option<BuildFailure>,
        lock_digest: Option<Digest>,
    ) -> Result<()> {
        self.write(move |c| {
            let failure = failure.as_ref().map(to_json).transpose()?;
            let n = c.execute(
                "UPDATE versions SET build_state = ?3, failure = ?4, lock_digest = COALESCE(?5, lock_digest), \
                 pending_reason = CASE WHEN ?3 = 'pending' THEN pending_reason ELSE NULL END, \
                 build_started_at = CASE WHEN ?3 = 'building' THEN ?6 ELSE build_started_at END \
                 WHERE service_id = ?1 AND number = ?2",
                params![
                    id.to_string(),
                    v.0,
                    state_str(state),
                    failure,
                    lock_digest.map(|d| d.to_string()),
                    now_ms()
                ],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    async fn set_live(&self, id: ServiceId, v: VersionNo, if_match: Option<Etag>) -> Result<Service> {
        self.write(move |c| set_live_tx(c, id, v, if_match)).await
    }

    async fn count_builds_since(&self, tenant: TenantId, since_ms: UnixMs) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c.query_row(
                    "SELECT count(*) FROM versions v JOIN services s ON s.id = v.service_id \
                     WHERE s.tenant_id = ?1 AND v.build_started_at IS NOT NULL AND v.build_started_at >= ?2",
                    params![tenant.to_string(), since_ms],
                    |r| r.get(0),
                )?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    async fn gc_versions(&self, id: ServiceId, keep: u32) -> Result<Vec<Digest>> {
        self.write(move |c| {
            let key = id.to_string();
            let live: Option<i64> = c
                .query_row("SELECT number FROM versions WHERE service_id = ?1 AND is_live = 1", [&key], |r| r.get(0))
                .optional()?;
            // Everything except the live version, the newest `keep` versions, the rollback targets
            // of the last 3 switches and what is on its way to live goes: the target of an open
            // switch (its migrations may have run) and a version going live after its build.
            let doomed: Vec<(i64, String, Option<String>)> = c
                .prepare(
                    "SELECT number, source_digest, lock_digest FROM versions WHERE service_id = ?1 \
                     AND number NOT IN (SELECT number FROM versions WHERE service_id = ?1 ORDER BY number DESC LIMIT ?2) \
                     AND number NOT IN (SELECT from_version FROM version_switches \
                                        WHERE service_id = ?1 AND from_version IS NOT NULL ORDER BY id DESC LIMIT 3) \
                     AND number NOT IN (SELECT to_version FROM version_switches WHERE service_id = ?1 \
                                        AND state IN ('preparing', 'migrating', 'draining')) \
                     AND activate_after_build IS NULL \
                     AND pending_reason IS NOT 'fetching' \
                     AND (?3 IS NULL OR number != ?3)",
                )?
                .query_map(params![key, i64::from(keep), live], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<_>>()?;
            for (number, _, _) in &doomed {
                c.execute("DELETE FROM versions WHERE service_id = ?1 AND number = ?2", params![key, number])?;
            }
            // Candidates: the doomed sources, their locks that no version uses any more, and the
            // modules those locks listed (their module lists go with them).
            let mut candidates: Vec<String> = Vec::new();
            for (_, src, lock) in &doomed {
                if *src != Digest::NONE.to_string() {
                    candidates.push(src.clone());
                }
                let Some(lock) = lock else { continue };
                let in_use: bool = c
                    .prepare_cached("SELECT EXISTS(SELECT 1 FROM versions WHERE lock_digest = ?1)")?
                    .query_row([lock], |r| r.get(0))?;
                if !in_use {
                    let modules: Vec<String> = c
                        .prepare_cached("SELECT module_digest FROM lock_modules WHERE lock_digest = ?1")?
                        .query_map([lock], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?;
                    c.prepare_cached("DELETE FROM lock_modules WHERE lock_digest = ?1")?.execute([lock])?;
                    candidates.push(lock.clone());
                    candidates.extend(modules);
                }
            }
            // Freed: candidates nothing references any more (content addressing lets one digest
            // be a source, a lock and a module at once).
            let mut freed: Vec<Digest> = Vec::new();
            for digest in &candidates {
                let referenced: bool = c.prepare_cached(DIGEST_REFERENCED_SQL)?.query_row([digest], |r| r.get(0))?;
                if !referenced {
                    let d: Digest = parse_col(digest, 0)?;
                    if !freed.contains(&d) {
                        freed.push(d);
                    }
                }
            }
            Ok(freed)
        })
        .await
    }

    async fn digest_referenced(&self, digest: &Digest) -> Result<bool> {
        let d = digest.to_string();
        self.db
            .read(move |c| Ok(c.prepare_cached(DIGEST_REFERENCED_SQL)?.query_row([d], |r| r.get(0))?))
            .await
    }

    async fn record_lock_modules(&self, lock: &Digest, modules: &[Digest]) -> Result<()> {
        let lock = lock.to_string();
        let modules: Vec<String> = modules.iter().map(ToString::to_string).collect();
        // Not a route change: no generation bump.
        self.db
            .write(move |c| {
                let mut stmt = c.prepare_cached(
                    "INSERT OR IGNORE INTO lock_modules (lock_digest, module_digest) VALUES (?1, ?2)",
                )?;
                for m in &modules {
                    stmt.execute(params![lock, m])?;
                }
                Ok(())
            })
            .await
    }

    async fn set_bundle_digest(&self, id: ServiceId, v: VersionNo, bundle: Digest) -> Result<()> {
        // Audit only: not a route change, no generation bump.
        self.db
            .write(move |c| {
                let n = c.execute(
                    "UPDATE versions SET bundle_digest = ?3 WHERE service_id = ?1 AND number = ?2",
                    params![id.to_string(), v.0, bundle.to_string()],
                )?;
                if n == 0 {
                    return Err(StoreError::NotFound);
                }
                Ok(())
            })
            .await
    }

    async fn lock_for_source(&self, source: &Digest) -> Result<Option<Digest>> {
        let d = source.to_string();
        self.db
            .read(move |c| {
                let lock: Option<String> = c
                    .prepare_cached(
                        "SELECT lock_digest FROM versions WHERE source_digest = ?1 AND lock_digest IS NOT NULL \
                         AND build_state = 'ready' ORDER BY created_at LIMIT 1",
                    )?
                    .query_row([d], |r| r.get(0))
                    .optional()?;
                Ok(lock.map(|l| parse_col(&l, 0)).transpose()?)
            })
            .await
    }

    async fn route_snapshot(&self) -> Result<RouteSnapshot> {
        let generation = self.generation.clone();
        self.db
            .read(move |c| {
                let gen = generation.load(Ordering::Relaxed);
                let mut hosts: BTreeMap<String, Vec<String>> = BTreeMap::new();
                {
                    let mut stmt = c.prepare_cached("SELECT service_id, host FROM hosts WHERE status = 'active' ORDER BY host")?;
                    let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
                    for row in rows {
                        let (svc, host) = row?;
                        hosts.entry(svc).or_default().push(host);
                    }
                }
                // Services of a disabled tenant are not routable: no HTTP, schedule, queue or call
                // task can resolve them until the tenant is enabled again.
                let mut stmt = c.prepare_cached(
                    "SELECT s.id, s.tenant_id, s.slug, s.runtime, s.config, s.profile, v.number, v.source_digest, s.environment, s.project_id \
                     FROM services s JOIN versions v ON v.service_id = s.id AND v.is_live = 1 \
                     JOIN tenants t ON t.id = s.tenant_id AND t.disabled = 0 \
                     ORDER BY s.id",
                )?;
                let rows = stmt.query_map([], |r| {
                    let id: String = r.get(0)?;
                    let config: ServiceConfig = json_col(&r.get::<_, String>(4)?, 4)?;
                    let isolated = config.is_preview();
                    Ok(RouteEntry {
                        tenant: parse_col(&r.get::<_, String>(1)?, 1)?,
                        service: parse_col(&id, 0)?,
                        slug: r.get(2)?,
                        runtime: parse_col(&r.get::<_, String>(3)?, 3)?,
                        version: VersionNo(r.get::<_, i64>(6)? as u32),
                        digest: parse_col(&r.get::<_, String>(7)?, 7)?,
                        access: config.access,
                        triggers: config.triggers,
                        ingress: config.ingress,
                        profile: r.get::<_, Option<String>>(5)?.map(|p| parse_col::<Profile>(&p, 5)).transpose()?,
                        hosts: hosts.get(&id).cloned().unwrap_or_default(),
                        project: parse_col(&r.get::<_, String>(9)?, 9)?,
                        environment: r.get(8)?,
                        call: config.call,
                        isolated,
                    })
                })?;
                let entries = rows.collect::<rusqlite::Result<Vec<_>>>()?;
                let sdk = sdk_snapshot(c)?;
                Ok(RouteSnapshot { generation: gen, entries, sdk })
            })
            .await
    }

    // ---- operator SDKs -----------------------------------------------------------------------

    async fn ensure_tenant(&self, id: TenantId, name: &str, plan: &str) -> Result<()> {
        let (name, plan) = (name.to_string(), plan.to_string());
        self.write(move |c| {
            if tenant_by_id(c, id)?.is_some() {
                return Ok(());
            }
            let now = now_ms();
            c.execute(
                "INSERT INTO tenants (id, name, plan, overrides, created_at, disabled) VALUES (?1, ?2, ?3, ?4, ?5, 0)",
                params![id.to_string(), name, plan, to_json(&serde_json::Value::Null)?, now],
            )?;
            insert_project(c, &default_project_row(id, now))
        })
        .await
    }

    async fn get_sdk(&self, name: &str) -> Result<Option<Sdk>> {
        let name = name.to_string();
        self.db.read(move |c| sdk_by_name(c, &name)).await
    }

    async fn list_sdks(&self) -> Result<Vec<Sdk>> {
        self.db
            .read(|c| {
                Ok(c.prepare_cached(&format!("SELECT {SDK_COLS} FROM sdks ORDER BY name"))?
                    .query_map([], sdk_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn upsert_sdk(&self, name: &str, service: ServiceId, description: Option<String>) -> Result<Sdk> {
        let name = name.to_string();
        self.write(move |c| {
            c.execute(
                "INSERT INTO sdks (name, service_id, description, state, created_at) VALUES (?1, ?2, ?3, 'active', ?4) \
                 ON CONFLICT (name) DO UPDATE SET state = 'active', removed_at = NULL, \
                   description = COALESCE(excluded.description, sdks.description)",
                params![name, service.to_string(), description, now_ms()],
            )?;
            sdk_by_name(c, &name)?.ok_or(StoreError::NotFound)
        })
        .await
    }

    async fn add_sdk_release(&self, r: NewSdkRelease) -> Result<SdkRelease> {
        self.write(move |c| {
            if sdk_by_name(c, &r.sdk)?.is_none() {
                return Err(StoreError::NotFound);
            }
            let members = to_json(&r.members)?;
            c.execute(
                "INSERT INTO sdk_releases (sdk, version, version_no, members, contract, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![r.sdk, r.version, i64::from(r.version_no.0), members, r.contract, now_ms()],
            )
            .map_err(|e| if is_unique_violation(&e) { StoreError::Conflict("sdk_release_exists") } else { e.into() })?;
            Ok(c.prepare_cached(&format!("SELECT {SDK_RELEASE_COLS} FROM sdk_releases WHERE sdk = ?1 AND version = ?2"))?
                .query_row(params![r.sdk, r.version], sdk_release_row)?)
        })
        .await
    }

    async fn list_sdk_releases(&self, sdk: &str) -> Result<Vec<SdkRelease>> {
        let sdk = sdk.to_string();
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {SDK_RELEASE_COLS} FROM sdk_releases WHERE sdk = ?1 ORDER BY created_at, version"
                ))?
                .query_map([sdk], sdk_release_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn get_sdk_release(&self, sdk: &str, version: &str) -> Result<Option<SdkRelease>> {
        let (sdk, version) = (sdk.to_string(), version.to_string());
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {SDK_RELEASE_COLS} FROM sdk_releases WHERE sdk = ?1 AND version = ?2"
                ))?
                .query_row(params![sdk, version], sdk_release_row)
                .optional()?)
            })
            .await
    }

    async fn list_sdk_channels(&self, sdk: &str) -> Result<Vec<SdkChannel>> {
        let sdk = sdk.to_string();
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {SDK_CHANNEL_COLS} FROM sdk_channels WHERE sdk = ?1 ORDER BY channel"
                ))?
                .query_map([sdk], sdk_channel_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn set_sdk_channel(&self, sdk: &str, channel: &str, version: &str) -> Result<SdkChannel> {
        let (sdk, channel, version) = (sdk.to_string(), channel.to_string(), version.to_string());
        self.write(move |c| {
            let exists: Option<i64> = c
                .query_row("SELECT 1 FROM sdk_releases WHERE sdk = ?1 AND version = ?2", params![sdk, version], |r| r.get(0))
                .optional()?;
            if exists.is_none() {
                return Err(StoreError::NotFound);
            }
            c.execute(
                "INSERT INTO sdk_channels (sdk, channel, version, previous, updated_at) VALUES (?1, ?2, ?3, NULL, ?4) \
                 ON CONFLICT (sdk, channel) DO UPDATE SET \
                   previous = CASE WHEN sdk_channels.version = excluded.version THEN sdk_channels.previous ELSE sdk_channels.version END, \
                   version = excluded.version, updated_at = excluded.updated_at",
                params![sdk, channel, version, now_ms()],
            )?;
            Ok(c.prepare_cached(&format!("SELECT {SDK_CHANNEL_COLS} FROM sdk_channels WHERE sdk = ?1 AND channel = ?2"))?
                .query_row(params![sdk, channel], sdk_channel_row)?)
        })
        .await
    }

    async fn remove_sdk(&self, name: &str) -> Result<bool> {
        let name = name.to_string();
        self.write(move |c| {
            let n = c.execute(
                "UPDATE sdks SET state = 'removed', removed_at = ?2 WHERE name = ?1 AND state = 'active'",
                params![name, now_ms()],
            )?;
            Ok(n > 0 || sdk_by_name(c, &name)?.is_some())
        })
        .await
    }

    async fn list_sdk_grants(&self) -> Result<Vec<SdkGrant>> {
        self.db.read(sdk_snapshot_grants).await
    }

    async fn put_sdk_grant(&self, g: SdkGrant) -> Result<Option<SdkGrant>> {
        self.write(move |c| {
            let (kind, id) = g.scope.parts();
            if g.effect.is_none() && g.version_req.is_none() && g.channel.is_none() {
                c.execute("DELETE FROM sdk_grants WHERE scope_kind = ?1 AND scope_id = ?2 AND sdk = ?3", params![kind, id, g.sdk])?;
                return Ok(None);
            }
            let now = now_ms();
            c.execute(
                "INSERT INTO sdk_grants (scope_kind, scope_id, sdk, effect, version_req, channel, created_by, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT (scope_kind, scope_id, sdk) DO UPDATE SET \
                   effect = excluded.effect, version_req = excluded.version_req, channel = excluded.channel, \
                   created_by = excluded.created_by, updated_at = excluded.updated_at",
                params![kind, id, g.sdk, g.effect.map(GrantEffect::as_str), g.version_req, g.channel, g.created_by, now],
            )?;
            Ok(Some(SdkGrant { updated_at_ms: now, ..g }))
        })
        .await
    }

    // ---- env, sealed secrets -----------------------------------------------------------------

    async fn get_env(&self, id: ServiceId) -> Result<Vec<(String, String)>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached("SELECT name, value FROM env WHERE service_id = ?1 ORDER BY name")?
                        .query_map([id.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .await
    }

    async fn put_env(&self, id: ServiceId, env: Vec<(String, String)>) -> Result<SecretsVersion> {
        if env.len() > MAX_ENV_ENTRIES {
            return Err(StoreError::Invalid(format!(
                "at most {MAX_ENV_ENTRIES} env entries are allowed"
            )));
        }
        for (k, v) in &env {
            check_env_name(k)?;
            if v.len() > MAX_ENV_VALUE_BYTES {
                return Err(StoreError::Invalid(format!("value of `{k}` exceeds 32 KB")));
            }
        }
        let mut names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err(StoreError::Invalid("duplicate env name".into()));
        }
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let now = now_ms();
            c.execute("DELETE FROM env WHERE service_id = ?1", [&key])?;
            let mut stmt =
                c.prepare_cached("INSERT INTO env (service_id, name, value, updated_at) VALUES (?1, ?2, ?3, ?4)")?;
            for (k, v) in &env {
                stmt.execute(params![key, k, v, now])?;
            }
            drop(stmt);
            bump_secrets_version(c, id)
        })
        .await
    }

    async fn list_secrets(&self, id: ServiceId) -> Result<Vec<SecretMeta>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached("SELECT name, updated_at FROM secrets WHERE service_id = ?1 ORDER BY name")?
                        .query_map([id.to_string()], |r| {
                            Ok(SecretMeta {
                                name: r.get(0)?,
                                updated_at_ms: r.get(1)?,
                            })
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .await
    }

    async fn put_secret(&self, id: ServiceId, name: &str, sealed: Vec<u8>) -> Result<SecretsVersion> {
        check_env_name(name)?;
        if sealed.len() > MAX_SEALED_BYTES {
            return Err(StoreError::Invalid("secret value exceeds 32 KB".into()));
        }
        let name = name.to_string();
        self.write(move |c| {
            require_service(c, id)?;
            let key = id.to_string();
            let exists: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM secrets WHERE service_id = ?1 AND name = ?2)",
                params![key, name],
                |r| r.get(0),
            )?;
            if !exists {
                let n: i64 = c.query_row("SELECT count(*) FROM secrets WHERE service_id = ?1", [&key], |r| r.get(0))?;
                if n as usize >= MAX_ENV_ENTRIES {
                    return Err(StoreError::Invalid(format!("at most {MAX_ENV_ENTRIES} secrets are allowed")));
                }
            }
            c.execute(
                "INSERT INTO secrets (service_id, name, sealed, updated_at) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(service_id, name) DO UPDATE SET sealed = excluded.sealed, updated_at = excluded.updated_at",
                params![key, name, sealed, now_ms()],
            )?;
            bump_secrets_version(c, id)
        })
        .await
    }

    async fn replace_secret_if(&self, id: ServiceId, name: &str, expected: Vec<u8>, sealed: Vec<u8>) -> Result<bool> {
        if sealed.len() > MAX_SEALED_BYTES {
            return Err(StoreError::Invalid("secret value exceeds 32 KB".into()));
        }
        let name = name.to_string();
        self.write(move |c| {
            let n = c.execute(
                "UPDATE secrets SET sealed = ?4, updated_at = ?5 WHERE service_id = ?1 AND name = ?2 AND sealed = ?3",
                params![id.to_string(), name, expected, sealed, now_ms()],
            )?;
            if n > 0 {
                bump_secrets_version(c, id)?;
            }
            Ok(n > 0)
        })
        .await
    }

    async fn put_secret_ref(&self, id: ServiceId, name: &str, path: &str, field: &str) -> Result<()> {
        let (name, path, field) = (name.to_string(), path.to_string(), field.to_string());
        self.write(move |c| {
            c.execute(
                "INSERT INTO secret_refs (service_id, name, path, field) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT(service_id, name) DO UPDATE SET path = excluded.path, field = excluded.field, \
                 last_error = NULL",
                params![id.to_string(), name, path, field],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_secret_ref(&self, id: ServiceId, name: &str) -> Result<bool> {
        let name = name.to_string();
        self.write(move |c| {
            Ok(c.execute(
                "DELETE FROM secret_refs WHERE service_id = ?1 AND name = ?2",
                params![id.to_string(), name],
            )? > 0)
        })
        .await
    }

    async fn list_secret_refs(&self, id: ServiceId) -> Result<Vec<SecretRef>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(
                    "SELECT service_id, name, path, field, kv_version, last_synced_at, last_error \
                     FROM secret_refs WHERE service_id = ?1 ORDER BY name",
                )?
                .query_map([id.to_string()], secret_ref_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn set_secret_ref_status(
        &self,
        id: ServiceId,
        name: &str,
        kv_version: Option<i64>,
        synced_at_ms: Option<UnixMs>,
        error: Option<&str>,
    ) -> Result<()> {
        let (name, error) = (name.to_string(), error.map(str::to_string));
        self.write(move |c| {
            c.execute(
                "UPDATE secret_refs SET kv_version = COALESCE(?3, kv_version), \
                 last_synced_at = COALESCE(?4, last_synced_at), last_error = ?5 \
                 WHERE service_id = ?1 AND name = ?2",
                params![id.to_string(), name, kv_version, synced_at_ms, error],
            )?;
            Ok(())
        })
        .await
    }

    async fn scan_secret_refs(&self, after: Option<(ServiceId, String)>, limit: u32) -> Result<Vec<SecretRefTarget>> {
        let (svc, name) = after.map_or((String::new(), String::new()), |(s, n)| (s.to_string(), n));
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(
                    "SELECT r.service_id, r.name, r.path, r.field, r.kv_version, r.last_synced_at, r.last_error, \
                     s.tenant_id, s.project_id, s.environment \
                     FROM secret_refs r JOIN services s ON s.id = r.service_id \
                     WHERE (r.service_id, r.name) > (?1, ?2) ORDER BY r.service_id, r.name LIMIT ?3",
                )?;
                let rows = st.query_map(params![svc, name, limit], |r| {
                    let text = |i: usize, r: &Row<'_>| -> rusqlite::Result<String> { r.get(i) };
                    let bad =
                        |i: usize| rusqlite::Error::InvalidColumnType(i, "id".into(), rusqlite::types::Type::Text);
                    Ok(SecretRefTarget {
                        secret: secret_ref_row(r)?,
                        tenant: text(7, r)?.parse().map_err(|_| bad(7))?,
                        project: text(8, r)?.parse().map_err(|_| bad(8))?,
                        environment: r.get(9)?,
                    })
                })?;
                Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn delete_secret(&self, id: ServiceId, name: &str) -> Result<SecretsVersion> {
        let name = name.to_string();
        self.write(move |c| {
            let n = c.execute(
                "DELETE FROM secrets WHERE service_id = ?1 AND name = ?2",
                params![id.to_string(), name],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            bump_secrets_version(c, id)
        })
        .await
    }

    async fn get_sealed_secrets(&self, id: ServiceId) -> Result<Vec<(String, Vec<u8>)>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached("SELECT name, sealed FROM secrets WHERE service_id = ?1 ORDER BY name")?
                        .query_map([id.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .await
    }

    async fn secrets_version(&self, id: ServiceId) -> Result<SecretsVersion> {
        self.db
            .read(move |c| {
                let v: Option<i64> = c
                    .query_row(
                        "SELECT secrets_version FROM services WHERE id = ?1",
                        [id.to_string()],
                        |r| r.get(0),
                    )
                    .optional()?;
                Ok(SecretsVersion(v.unwrap_or(0) as u64))
            })
            .await
    }

    // ---- hosts -------------------------------------------------------------------------------

    async fn put_host(&self, h: HostMapping) -> Result<()> {
        self.write(move |c| {
            require_service(c, h.service_id)?;
            let host = normalize_host(&h.host);
            if host.is_empty() {
                return Err(StoreError::Invalid("host is empty".into()));
            }
            let current: Option<(String, String)> = c
                .query_row("SELECT service_id, status FROM hosts WHERE host = ?1", [&host], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .optional()?;
            let me = h.service_id.to_string();
            let active = host_status_str(HostStatus::Active);
            if let Some((owner, status)) = &current {
                // Another service's claim blocks this one, unless the claim is still unverified
                // and this mapping is an approved (active) one: the operator's approval decides.
                if *owner != me && (status == active || h.status != HostStatus::Active) {
                    return Err(StoreError::Conflict("host_taken"));
                }
                // Re-claiming an already active mapping of the same service keeps it active (a
                // tenant's repeated PUT must not take its own host out of routing).
                if *owner == me && status == active {
                    return Ok(());
                }
            }
            let created_at = if h.created_at_ms > 0 { h.created_at_ms } else { now_ms() };
            c.execute(
                "INSERT INTO hosts (host, service_id, status, verify_token, created_at) VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(host) DO UPDATE SET service_id = excluded.service_id, status = excluded.status, \
                 verify_token = excluded.verify_token, created_at = excluded.created_at",
                params![host, me, host_status_str(h.status), h.verify_token, created_at],
            )?;
            Ok(())
        })
        .await
    }

    async fn delete_host(&self, id: ServiceId, host: &str) -> Result<bool> {
        let host = normalize_host(host);
        self.write(move |c| {
            let n = c.execute(
                "DELETE FROM hosts WHERE host = ?1 AND service_id = ?2",
                params![host, id.to_string()],
            )?;
            Ok(n > 0)
        })
        .await
    }

    async fn list_hosts(&self, id: ServiceId) -> Result<Vec<HostMapping>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {HOST_COLS} FROM hosts WHERE service_id = ?1 ORDER BY host"
                ))?
                .query_map([id.to_string()], host_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn find_host(&self, host: &str) -> Result<Option<HostMapping>> {
        let host = normalize_host(host);
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached(&format!("SELECT {HOST_COLS} FROM hosts WHERE host = ?1"))?
                        .query_row([host], host_row)
                        .optional()?,
                )
            })
            .await
    }

    async fn pending_hosts(&self) -> Result<Vec<HostMapping>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {HOST_COLS} FROM hosts WHERE status = 'pending_verification' ORDER BY created_at, host"
                ))?
                .query_map([], host_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn activate_host(&self, host: &str, service: ServiceId, token: &str) -> Result<bool> {
        let (host, token) = (normalize_host(host), token.to_string());
        self.write(move |c| {
            let n = c.execute(
                "UPDATE hosts SET status = 'active', verify_token = NULL \
                 WHERE host = ?1 AND service_id = ?2 AND status = 'pending_verification' AND verify_token = ?3",
                params![host, service.to_string(), token],
            )?;
            Ok(n > 0)
        })
        .await
    }

    async fn expire_pending_hosts(&self, created_before_ms: UnixMs) -> Result<Vec<HostMapping>> {
        self.write(move |c| {
            let expired = c
                .prepare_cached(&format!(
                    "SELECT {HOST_COLS} FROM hosts WHERE status = 'pending_verification' AND created_at < ?1"
                ))?
                .query_map([created_before_ms], host_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            c.execute(
                "DELETE FROM hosts WHERE status = 'pending_verification' AND created_at < ?1",
                [created_before_ms],
            )?;
            Ok(expired)
        })
        .await
    }

    async fn record_host_release(&self, r: HostRelease) -> Result<()> {
        let host = normalize_host(&r.host);
        self.write(move |c| {
            c.execute(
                "INSERT INTO host_releases (host, tenant_id, created_at, verify_token, released_at) VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(host, tenant_id) DO UPDATE SET created_at = excluded.created_at, \
                 verify_token = excluded.verify_token, released_at = excluded.released_at",
                params![host, r.tenant.to_string(), r.created_at_ms, r.verify_token, r.released_at_ms],
            )?;
            Ok(())
        })
        .await
    }

    async fn host_release(&self, host: &str, tenant: TenantId) -> Result<Option<HostRelease>> {
        let host = normalize_host(host);
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(
                    "SELECT host, tenant_id, created_at, verify_token, released_at FROM host_releases \
                     WHERE host = ?1 AND tenant_id = ?2",
                )?
                .query_row(params![host, tenant.to_string()], |r| {
                    Ok(HostRelease {
                        host: r.get(0)?,
                        tenant: parse_col(&r.get::<_, String>(1)?, 1)?,
                        created_at_ms: r.get(2)?,
                        verify_token: r.get(3)?,
                        released_at_ms: r.get(4)?,
                    })
                })
                .optional()?)
            })
            .await
    }

    async fn prune_host_releases(&self, released_before_ms: UnixMs) -> Result<u64> {
        self.write(move |c| {
            let n = c.execute("DELETE FROM host_releases WHERE released_at < ?1", [released_before_ms])?;
            Ok(n as u64)
        })
        .await
    }

    async fn tenant_counts(&self, tenant: TenantId) -> Result<TenantCounts> {
        self.db
            .read(move |c| {
                let n = |r: &rusqlite::Row<'_>, i: usize| r.get::<_, i64>(i).map(|v| v.max(0) as u64);
                c.prepare_cached(
                    "SELECT (SELECT count(*) FROM projects WHERE tenant_id = ?1), \
                     (SELECT count(*) FROM hosts h JOIN services s ON s.id = h.service_id WHERE s.tenant_id = ?1), \
                     (SELECT count(*) FROM services WHERE tenant_id = ?1 AND json_extract(config, '$.scratch.kind') = 'branch'), \
                     (SELECT count(*) FROM services WHERE tenant_id = ?1 AND json_extract(config, '$.scratch.kind') = 'preview'), \
                     (SELECT COALESCE(MAX(k), 0) FROM (SELECT count(*) AS k FROM secrets x JOIN services s ON s.id = x.service_id \
                        WHERE s.tenant_id = ?1 GROUP BY x.service_id))",
                )?
                .query_row([tenant.to_string()], |r| {
                    Ok(TenantCounts {
                        projects: n(r, 0)?,
                        custom_hosts: n(r, 1)?,
                        branches: n(r, 2)?,
                        previews: n(r, 3)?,
                        busiest_service_secrets: n(r, 4)?,
                    })
                })
                .map_err(Into::into)
            })
            .await
    }

    async fn count_pending_hosts(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c
                    .prepare_cached(
                        "SELECT count(*) FROM hosts h JOIN services s ON s.id = h.service_id \
                         WHERE s.tenant_id = ?1 AND h.status = 'pending_verification'",
                    )?
                    .query_row([tenant.to_string()], |r| r.get(0))?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    // ---- schedules ---------------------------------------------------------------------------

    async fn create_schedule(&self, id: ServiceId, s: NewSchedule) -> Result<Schedule> {
        check_schedule(&s)?;
        self.write(move |c| {
            require_service(c, id)?;
            let sch = Schedule {
                id: ScheduleId::new(),
                service_id: id,
                kind: s.kind,
                payload: s.payload,
                enabled: s.enabled,
                next_due_ms: None,
            };
            let (kind, every, cron, tz) = schedule_columns(&sch.kind);
            c.execute(
                "INSERT INTO schedules (id, service_id, kind, every_seconds, cron, timezone, payload, enabled, next_due_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL)",
                params![sch.id.to_string(), id.to_string(), kind, every, cron, tz, to_json(&sch.payload)?, i64::from(sch.enabled)],
            )?;
            Ok(sch)
        })
        .await
    }

    async fn list_schedules(&self, id: ServiceId) -> Result<Vec<Schedule>> {
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(&format!(
                    "SELECT {SCHEDULE_COLS} FROM schedules WHERE service_id = ?1 ORDER BY id"
                ))?
                .query_map([id.to_string()], schedule_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn all_schedules(&self) -> Result<Vec<Schedule>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached(&format!("SELECT {SCHEDULE_COLS} FROM schedules ORDER BY id"))?
                        .query_map([], schedule_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                )
            })
            .await
    }

    async fn update_schedule(&self, id: ServiceId, sch: ScheduleId, s: NewSchedule) -> Result<Schedule> {
        check_schedule(&s)?;
        self.write(move |c| {
            let (kind, every, cron, tz) = schedule_columns(&s.kind);
            // The trigger engine recomputes `next_due_at` for the changed definition.
            let n = c.execute(
                "UPDATE schedules SET kind = ?3, every_seconds = ?4, cron = ?5, timezone = ?6, payload = ?7, enabled = ?8, \
                   next_due_at = NULL WHERE id = ?1 AND service_id = ?2",
                params![sch.to_string(), id.to_string(), kind, every, cron, tz, to_json(&s.payload)?, i64::from(s.enabled)],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            load_schedule(c, sch)?.ok_or(StoreError::NotFound)
        })
        .await
    }

    async fn delete_schedule(&self, id: ServiceId, sch: ScheduleId) -> Result<bool> {
        self.write(move |c| {
            let n = c.execute(
                "DELETE FROM schedules WHERE id = ?1 AND service_id = ?2",
                params![sch.to_string(), id.to_string()],
            )?;
            Ok(n > 0)
        })
        .await
    }

    async fn set_schedule_next_due(&self, sch: ScheduleId, next_due_ms: Option<UnixMs>) -> Result<()> {
        self.db
            .call(move |c| {
                c.prepare_cached("UPDATE schedules SET next_due_at = ?2 WHERE id = ?1")?
                    .execute(params![sch.to_string(), next_due_ms])?;
                Ok(())
            })
            .await
    }

    // ---- usage, events, cache frequencies ----------------------------------------------------

    async fn add_usage(&self, day: &str, batch: UsageBatch) -> Result<()> {
        let day = day.to_string();
        self.db
            .write(move |c| {
                let mut stmt = c.prepare_cached(
                    "INSERT INTO usage (tenant_id, service_id, day, invocations, cpu_ms, egress_bytes, storage_bytes) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
                     ON CONFLICT(tenant_id, service_id, day) DO UPDATE SET \
                       invocations = invocations + excluded.invocations, \
                       cpu_ms = cpu_ms + excluded.cpu_ms, \
                       egress_bytes = egress_bytes + excluded.egress_bytes, \
                       storage_bytes = storage_bytes + excluded.storage_bytes",
                )?; // LCOV_EXCL_LINE: llvm-cov does not count this prepare's error arm; the damaged-usage test takes it
                for (tenant, service, d) in &batch.items {
                    stmt.execute(params![
                        tenant.to_string(),
                        service.to_string(),
                        day,
                        clamp_i64(d.invocations),
                        clamp_i64(d.cpu_ms),
                        clamp_i64(d.egress_bytes),
                        d.storage_bytes
                    ])?;
                }
                Ok(())
            })
            .await
    }

    async fn get_usage(&self, tenant: TenantId, from_day: &str, to_day: &str) -> Result<Vec<UsageRow>> {
        let (from, to) = (from_day.to_string(), to_day.to_string());
        self.db
            .read(move |c| {
                Ok(c.prepare_cached(
                    "SELECT service_id, day, invocations, cpu_ms, egress_bytes, storage_bytes FROM usage \
                     WHERE tenant_id = ?1 AND day >= ?2 AND day <= ?3 ORDER BY day, service_id",
                )?
                .query_map(params![tenant.to_string(), from, to], |r| {
                    Ok(UsageRow {
                        tenant,
                        service: parse_col(&r.get::<_, String>(0)?, 0)?,
                        day: r.get(1)?,
                        invocations: r.get::<_, i64>(2)?.max(0) as u64,
                        cpu_ms: r.get::<_, i64>(3)?.max(0) as u64,
                        egress_bytes: r.get::<_, i64>(4)?.max(0) as u64,
                        storage_bytes: r.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?)
            })
            .await
    }

    async fn append_event(&self, ev: NodeEvent) -> Result<()> {
        self.db
            .call(move |c| {
                c.prepare_cached(
                    "INSERT OR REPLACE INTO events (id, ts, tenant_id, service_id, kind, data) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )? // LCOV_EXCL_LINE: llvm-cov does not count this prepare's error arm; the damaged-events test takes it
                .execute(params![
                    ev.id.to_string(),
                    ev.ts_ms,
                    ev.tenant.map(|t| t.to_string()),
                    ev.service.map(|s| s.to_string()),
                    ev.kind,
                    to_json(&ev.data)?
                ])?;
                Ok(())
            })
            .await
    }

    /// Newest first (event ids are time-ordered); the cursor is the last id returned.
    async fn list_events(&self, service: ServiceId, page: PageReq) -> Result<Page<NodeEvent>> {
        self.db
            .read(move |c| {
                let limit = page_limit(page.limit);
                let rows = match page.cursor {
                    Some(cur) => c
                        .prepare_cached(&format!(
                            "SELECT {EVENT_COLS} FROM events WHERE service_id = ?1 AND id < ?2 ORDER BY id DESC LIMIT ?3"
                        ))?
                        .query_map(params![service.to_string(), cur, limit as i64 + 1], event_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                    None => c
                        .prepare_cached(&format!(
                            "SELECT {EVENT_COLS} FROM events WHERE service_id = ?1 ORDER BY id DESC LIMIT ?2"
                        ))?
                        .query_map(params![service.to_string(), limit as i64 + 1], event_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                };
                Ok(paginate(rows, limit, |e| e.id.to_string()))
            })
            .await
    }

    async fn list_events_after(
        &self,
        after: Option<String>,
        kinds: Vec<String>,
        limit: u32,
    ) -> Result<Page<NodeEvent>> {
        self.db
            .read(move |c| {
                let limit = page_limit(limit);
                let rows = c
                    .prepare_cached(&format!(
                        "SELECT {EVENT_COLS} FROM events WHERE id > ?1 \
                         AND (?2 = '[]' OR kind IN (SELECT value FROM json_each(?2))) ORDER BY id LIMIT ?3"
                    ))?
                    .query_map(
                        params![after.unwrap_or_default(), to_json(&kinds)?, limit as i64 + 1],
                        event_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |e| e.id.to_string()))
            })
            .await
    }

    async fn event_by_id(&self, id: EventId) -> Result<Option<NodeEvent>> {
        self.db
            .read(move |c| {
                Ok(
                    c.prepare_cached(&format!("SELECT {EVENT_COLS} FROM events WHERE id = ?1"))?
                        .query_row([id.to_string()], event_row)
                        .optional()?,
                )
            })
            .await
    }

    async fn save_cache_freq(&self, snapshot: Vec<u8>) -> Result<()> {
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT OR REPLACE INTO cache_freq (id, snapshot) VALUES (1, ?1)",
                    [snapshot],
                )?;
                Ok(())
            })
            .await
    }

    async fn load_cache_freq(&self) -> Result<Option<Vec<u8>>> {
        self.db
            .read(move |c| {
                Ok(
                    c.query_row("SELECT snapshot FROM cache_freq WHERE id = 1", [], |r| r.get(0))
                        .optional()?,
                )
            })
            .await
    }

    async fn telemetry_state(&self) -> Result<TelemetryState> {
        self.db
            .read(move |c| {
                let row = c
                    .query_row(
                        "SELECT install_id, first_start_ms, last_sent_ms, console_users, console_users_at
                         FROM telemetry_state WHERE id = 1",
                        [],
                        |r| {
                            Ok(TelemetryState {
                                install_id: r.get(0)?,
                                first_start_ms: r.get(1)?,
                                last_sent_ms: r.get(2)?,
                                console_users: r.get::<_, Option<i64>>(3)?.map(|n| n as u64),
                                console_users_at: r.get(4)?,
                            })
                        },
                    )
                    .optional()?;
                Ok(row.unwrap_or_default())
            })
            .await
    }

    async fn telemetry_note_start(&self, now_ms: i64) -> Result<TelemetryState> {
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO telemetry_state (id, first_start_ms) VALUES (1, ?1)
                     ON CONFLICT (id) DO UPDATE SET first_start_ms = COALESCE(first_start_ms, ?1)",
                    [now_ms],
                )?;
                Ok(())
            })
            .await?;
        self.telemetry_state().await
    }

    async fn telemetry_install_id(&self, candidate: String) -> Result<String> {
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO telemetry_state (id, install_id) VALUES (1, ?1)
                     ON CONFLICT (id) DO UPDATE SET install_id = COALESCE(install_id, ?1)",
                    [&candidate],
                )?;
                Ok(c.query_row("SELECT install_id FROM telemetry_state WHERE id = 1", [], |r| r.get(0))?)
            })
            .await
    }

    async fn telemetry_mark_sent(&self, now_ms: i64) -> Result<()> {
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO telemetry_state (id, last_sent_ms) VALUES (1, ?1)
                     ON CONFLICT (id) DO UPDATE SET last_sent_ms = ?1",
                    [now_ms],
                )?;
                Ok(())
            })
            .await
    }

    async fn telemetry_set_console_users(&self, users: u64, now_ms: i64) -> Result<()> {
        self.db
            .call(move |c| {
                c.execute(
                    "INSERT INTO telemetry_state (id, console_users, console_users_at) VALUES (1, ?1, ?2)
                     ON CONFLICT (id) DO UPDATE SET console_users = ?1, console_users_at = ?2",
                    [users as i64, now_ms],
                )?;
                Ok(())
            })
            .await
    }

    async fn telemetry_counts(&self) -> Result<TelemetryCounts> {
        let system = rt_types::system_tenant().to_string();
        self.db
            .read(move |c| {
                let count = |table: &str, column: &str| -> rusqlite::Result<u64> {
                    c.query_row(
                        &format!("SELECT COUNT(*) FROM {table} WHERE {column} != ?1"),
                        [&system],
                        |r| r.get::<_, i64>(0),
                    )
                    .map(|n| n as u64)
                };
                Ok(TelemetryCounts {
                    projects: count("projects", "tenant_id")?,
                    services: count("services", "tenant_id")?,
                    organizations: count("tenants", "id")?,
                })
            })
            .await
    }
}

// ---- project config: assets, apply markers, TLS, DNS (docs/design/project-config.md) ----------

/// Triggers `meta_0009` creates (asset refcounts). Backup restore refuses every other trigger.
pub const META_TRIGGERS: &[&str] = &["asset_manifests_ref", "asset_manifests_unref"];

/// One content-addressed asset blob of a tenant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssetBlobRow {
    pub tenant_id: TenantId,
    pub sha256: String,
    pub size: u64,
    /// Manifest rows naming this blob; GC deletes at 0 after a grace.
    pub refs: u64,
    /// Last (re)upload or last unreference, unix ms.
    pub created_at: i64,
}

/// One file of a version's asset manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssetEntry {
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub content_type: String,
}

/// An open upload session: the manifest the client announced.
#[derive(Clone, Debug, PartialEq)]
pub struct AssetUploadRow {
    pub id: String,
    pub service_id: ServiceId,
    pub tenant_id: TenantId,
    /// `{path: {sha256, size}}`.
    pub manifest: serde_json::Value,
    pub config: serde_json::Value,
    pub rules: serde_json::Value,
    pub expires_at: i64,
}

/// A TLS certificate record (`tls_certs`); `chain_pem`/`key_sealed` are set once issued.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsCertRow {
    pub host: String,
    pub tenant_id: TenantId,
    pub chain_pem: Option<String>,
    pub key_sealed: Option<Vec<u8>>,
    pub not_before: Option<i64>,
    pub not_after: Option<i64>,
    /// `none`, `pending`, `issued`, `renewing`, `failed`.
    pub status: String,
    pub last_error: Option<String>,
    pub updated_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DnsZoneRow {
    pub zone: String,
    pub tenant_id: TenantId,
    /// `pending_delegation` or `active`.
    pub status: String,
    pub created_at: i64,
    pub verified_at: Option<i64>,
    pub serial: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DnsRecordRow {
    pub id: String,
    pub zone: String,
    pub name: String,
    /// `A`, `AAAA`, `CNAME`, `TXT`, `MX`, `CAA`, `SRV`, `NS`.
    pub rtype: String,
    pub ttl: u32,
    pub value: serde_json::Value,
    pub managed_by: Option<String>,
}

/// Compat settings of a service.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServiceCompat {
    pub date: Option<String>,
    pub flags: Vec<String>,
}

fn asset_entry_row(r: &Row<'_>) -> rusqlite::Result<AssetEntry> {
    Ok(AssetEntry {
        path: r.get(0)?,
        sha256: r.get(1)?,
        size: r.get::<_, i64>(2)?.max(0) as u64,
        content_type: r.get(3)?,
    })
}

fn tls_row(r: &Row<'_>) -> rusqlite::Result<TlsCertRow> {
    Ok(TlsCertRow {
        host: r.get(0)?,
        tenant_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        chain_pem: r.get(2)?,
        key_sealed: r.get(3)?,
        not_before: r.get(4)?,
        not_after: r.get(5)?,
        status: r.get(6)?,
        last_error: r.get(7)?,
        updated_at: r.get(8)?,
    })
}

const TLS_COLS: &str = "host, tenant_id, chain_pem, key_sealed, not_before, not_after, status, last_error, updated_at";

fn zone_row(r: &Row<'_>) -> rusqlite::Result<DnsZoneRow> {
    Ok(DnsZoneRow {
        zone: r.get(0)?,
        tenant_id: parse_col(&r.get::<_, String>(1)?, 1)?,
        status: r.get(2)?,
        created_at: r.get(3)?,
        verified_at: r.get(4)?,
        serial: r.get::<_, i64>(5)?.max(0) as u64,
    })
}

const ZONE_COLS: &str = "zone, tenant_id, status, created_at, verified_at, serial";

fn record_row(r: &Row<'_>) -> rusqlite::Result<DnsRecordRow> {
    Ok(DnsRecordRow {
        id: r.get(0)?,
        zone: r.get(1)?,
        name: r.get(2)?,
        rtype: r.get(3)?,
        ttl: r.get::<_, i64>(4)?.clamp(1, i64::from(u32::MAX)) as u32,
        value: json_col(&r.get::<_, String>(5)?, 5)?,
        managed_by: r.get(6)?,
    })
}

const RECORD_COLS: &str = "id, zone, name, type, ttl, value_json, managed_by";

fn insert_record(c: &Connection, r: &DnsRecordRow) -> Result<()> {
    c.execute(
        "INSERT INTO dns_records (id, zone, name, type, ttl, value_json, managed_by) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![r.id, r.zone, r.name, r.rtype, i64::from(r.ttl), to_json(&r.value)?, r.managed_by],
    )?;
    Ok(())
}

fn bump_serial(c: &Connection, zone: &str) -> Result<()> {
    let n = c.execute("UPDATE dns_zones SET serial = serial + 1 WHERE zone = ?1", [zone])?;
    if n == 0 {
        return Err(StoreError::NotFound);
    }
    Ok(())
}

impl SqliteMetaStore {
    // -- asset blobs --

    /// Record that the bytes of `(tenant, sha256)` are on disk: a new row with no references, or
    /// the existing row with its grace restarted.
    pub async fn asset_blob_register(&self, tenant: TenantId, sha256: &str, size: u64, now: i64) -> Result<()> {
        let sha256 = sha256.to_string();
        self.db
            .write(move |c| {
                c.execute(
                    "INSERT INTO asset_blobs (tenant_id, sha256, size, refs, created_at) VALUES (?1, ?2, ?3, 0, ?4) \
                     ON CONFLICT (tenant_id, sha256) DO UPDATE SET created_at = excluded.created_at",
                    params![tenant.to_string(), sha256, size as i64, now],
                )?;
                Ok(())
            })
            .await
    }

    pub async fn asset_blob_get(&self, tenant: TenantId, sha256: &str) -> Result<Option<AssetBlobRow>> {
        let sha256 = sha256.to_string();
        self.db
            .read(move |c| {
                Ok(c.query_row(
                    "SELECT size, refs, created_at FROM asset_blobs WHERE tenant_id = ?1 AND sha256 = ?2",
                    params![tenant.to_string(), sha256],
                    |r| {
                        Ok(AssetBlobRow {
                            tenant_id: tenant,
                            sha256: sha256.clone(),
                            size: r.get::<_, i64>(0)?.max(0) as u64,
                            refs: r.get::<_, i64>(1)?.max(0) as u64,
                            created_at: r.get(2)?,
                        })
                    },
                )
                .optional()?)
            })
            .await
    }

    /// The hashes of `shas` the tenant has no blob row for, in input order.
    pub async fn asset_blobs_missing(&self, tenant: TenantId, shas: Vec<String>) -> Result<Vec<String>> {
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached("SELECT 1 FROM asset_blobs WHERE tenant_id = ?1 AND sha256 = ?2")?;
                let t = tenant.to_string();
                let mut missing = Vec::new();
                for s in shas {
                    if !st.exists(params![t, s])? {
                        missing.push(s);
                    }
                }
                Ok(missing)
            })
            .await
    }

    /// Bytes of the tenant's blobs (the quota's meter).
    pub async fn asset_tenant_bytes(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c.query_row(
                    "SELECT COALESCE(SUM(size), 0) FROM asset_blobs WHERE tenant_id = ?1",
                    [tenant.to_string()],
                    |r| r.get(0),
                )?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    /// Unreferenced blobs whose grace ended (`created_at <= cutoff_ms`).
    pub async fn asset_blobs_unreferenced(&self, cutoff_ms: i64, limit: u32) -> Result<Vec<AssetBlobRow>> {
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(
                    "SELECT tenant_id, sha256, size, refs, created_at FROM asset_blobs \
                     WHERE refs = 0 AND created_at <= ?1 ORDER BY created_at LIMIT ?2",
                )?;
                let rows = st
                    .query_map(params![cutoff_ms, i64::from(limit)], |r| {
                        Ok(AssetBlobRow {
                            tenant_id: parse_col(&r.get::<_, String>(0)?, 0)?,
                            sha256: r.get(1)?,
                            size: r.get::<_, i64>(2)?.max(0) as u64,
                            refs: r.get::<_, i64>(3)?.max(0) as u64,
                            created_at: r.get(4)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    /// Delete the blob row when it is still unreferenced and past its grace. `true` = the caller
    /// now removes the file; the row goes first, so a concurrent upload re-registers it.
    pub async fn asset_blob_delete_unreferenced(&self, tenant: TenantId, sha256: &str, cutoff_ms: i64) -> Result<bool> {
        let sha256 = sha256.to_string();
        self.db
            .write(move |c| {
                let n = c.execute(
                    "DELETE FROM asset_blobs WHERE tenant_id = ?1 AND sha256 = ?2 AND refs = 0 AND created_at <= ?3",
                    params![tenant.to_string(), sha256, cutoff_ms],
                )?;
                Ok(n > 0)
            })
            .await
    }

    // -- upload sessions --

    pub async fn asset_upload_create(&self, u: AssetUploadRow) -> Result<()> {
        self.db
            .write(move |c| {
                c.execute(
                    "INSERT INTO asset_uploads (id, service_id, tenant_id, manifest_json, config_json, rules_json, expires_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        u.id,
                        u.service_id.to_string(),
                        u.tenant_id.to_string(),
                        to_json(&u.manifest)?,
                        to_json(&u.config)?,
                        to_json(&u.rules)?,
                        u.expires_at
                    ],
                )?;
                Ok(())
            })
            .await
    }

    pub async fn asset_upload_get(&self, id: &str) -> Result<Option<AssetUploadRow>> {
        let id = id.to_string();
        self.db.read(move |c| upload_by_id(c, &id)).await
    }

    /// Single-use: return the session and delete it in one transaction.
    pub async fn asset_upload_take(&self, id: &str) -> Result<Option<AssetUploadRow>> {
        let id = id.to_string();
        self.db
            .write(move |c| {
                let u = upload_by_id(c, &id)?;
                if u.is_some() {
                    c.execute("DELETE FROM asset_uploads WHERE id = ?1", [&id])?;
                }
                Ok(u)
            })
            .await
    }

    pub async fn asset_uploads_purge_expired(&self, now: i64) -> Result<u64> {
        self.db
            .write(move |c| Ok(c.execute("DELETE FROM asset_uploads WHERE expires_at <= ?1", [now])? as u64))
            .await
    }

    // -- version manifests --

    /// Store a version's manifest and config. Every blob must have a row for the tenant
    /// (`assets_incomplete` otherwise); the insert triggers count the references. Replaces a
    /// manifest the version already has.
    pub async fn asset_manifest_set(
        &self,
        service: ServiceId,
        version: VersionNo,
        tenant: TenantId,
        entries: Vec<AssetEntry>,
        config: serde_json::Value,
        rules: serde_json::Value,
    ) -> Result<()> {
        self.db
            .write(move |c| {
                let (s, v, t) = (service.to_string(), version.0, tenant.to_string());
                c.execute("DELETE FROM asset_manifests WHERE service_id = ?1 AND version = ?2", params![s, v])?;
                c.execute("DELETE FROM asset_configs WHERE service_id = ?1 AND version = ?2", params![s, v])?;
                {
                    let mut blob = c.prepare_cached("SELECT size FROM asset_blobs WHERE tenant_id = ?1 AND sha256 = ?2")?;
                    let mut ins = c.prepare_cached(
                        "INSERT INTO asset_manifests (service_id, version, path, tenant_id, sha256, size, content_type) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    )?;
                    for e in &entries {
                        let size: Option<i64> = blob.query_row(params![t, e.sha256], |r| r.get(0)).optional()?;
                        if size != Some(e.size as i64) {
                            return Err(StoreError::Conflict("assets_incomplete"));
                        }
                        ins.execute(params![s, v, e.path, t, e.sha256, e.size as i64, e.content_type])?;
                    }
                }
                c.execute(
                    "INSERT INTO asset_configs (service_id, version, config_json, rules_json) VALUES (?1, ?2, ?3, ?4)",
                    params![s, v, to_json(&config)?, to_json(&rules)?],
                )?;
                Ok(())
            })
            .await
    }

    /// Give `to` the manifest and config of `from` (adoption of a version by digest).
    pub async fn asset_manifest_copy(&self, service: ServiceId, from: VersionNo, to: VersionNo) -> Result<()> {
        self.db
            .write(move |c| {
                let (s, f, t) = (service.to_string(), from.0, to.0);
                c.execute(
                    "INSERT INTO asset_manifests (service_id, version, path, tenant_id, sha256, size, content_type) \
                     SELECT service_id, ?3, path, tenant_id, sha256, size, content_type FROM asset_manifests \
                     WHERE service_id = ?1 AND version = ?2",
                    params![s, f, t],
                )?;
                c.execute(
                    "INSERT INTO asset_configs (service_id, version, config_json, rules_json) \
                     SELECT service_id, ?3, config_json, rules_json FROM asset_configs WHERE service_id = ?1 AND version = ?2",
                    params![s, f, t],
                )?;
                Ok(())
            })
            .await
    }

    /// Entries ordered by path; `cursor` is the last path of the previous page.
    pub async fn asset_manifest_page(
        &self,
        service: ServiceId,
        version: VersionNo,
        req: PageReq,
    ) -> Result<Page<AssetEntry>> {
        self.db
            .read(move |c| {
                let limit = page_limit(req.limit);
                let after = req.cursor.unwrap_or_default();
                let mut st = c.prepare_cached(
                    "SELECT path, sha256, size, content_type FROM asset_manifests \
                     WHERE service_id = ?1 AND version = ?2 AND path > ?3 ORDER BY path LIMIT ?4",
                )?;
                let rows = st
                    .query_map(
                        params![service.to_string(), version.0, after, (limit + 1) as i64],
                        asset_entry_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(paginate(rows, limit, |e| e.path.clone()))
            })
            .await
    }

    pub async fn asset_get(&self, service: ServiceId, version: VersionNo, path: &str) -> Result<Option<AssetEntry>> {
        let path = path.to_string();
        self.db
            .read(move |c| {
                Ok(c.query_row(
                    "SELECT path, sha256, size, content_type FROM asset_manifests \
                     WHERE service_id = ?1 AND version = ?2 AND path = ?3",
                    params![service.to_string(), version.0, path],
                    asset_entry_row,
                )
                .optional()?)
            })
            .await
    }

    /// `(files, bytes)` of a version's manifest.
    pub async fn asset_manifest_totals(&self, service: ServiceId, version: VersionNo) -> Result<(u64, u64)> {
        self.db
            .read(move |c| {
                let (n, b): (i64, i64) = c.query_row(
                    "SELECT count(*), COALESCE(SUM(size), 0) FROM asset_manifests WHERE service_id = ?1 AND version = ?2",
                    params![service.to_string(), version.0],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                Ok((n.max(0) as u64, b.max(0) as u64))
            })
            .await
    }

    /// Parsed `(config, rules)` of a version; `None` when it has no assets.
    pub async fn asset_config_get(
        &self,
        service: ServiceId,
        version: VersionNo,
    ) -> Result<Option<(serde_json::Value, serde_json::Value)>> {
        self.db
            .read(move |c| {
                let row: Option<(String, String)> = c
                    .query_row(
                        "SELECT config_json, rules_json FROM asset_configs WHERE service_id = ?1 AND version = ?2",
                        params![service.to_string(), version.0],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                row.map(|(a, b)| {
                    Ok((
                        json_col(&a, 0).map_err(StoreError::from)?,
                        json_col(&b, 1).map_err(StoreError::from)?,
                    ))
                })
                .transpose()
            })
            .await
    }

    // -- compat columns --

    pub async fn service_compat(&self, service: ServiceId) -> Result<ServiceCompat> {
        self.db
            .read(move |c| {
                let (date, flags): (Option<String>, String) = c
                    .query_row(
                        "SELECT compatibility_date, compatibility_flags FROM services WHERE id = ?1",
                        [service.to_string()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?
                    .ok_or(StoreError::NotFound)?;
                Ok(ServiceCompat {
                    date,
                    flags: json_col(&flags, 1).map_err(StoreError::from)?,
                })
            })
            .await
    }

    pub async fn set_service_compat(&self, service: ServiceId, compat: ServiceCompat) -> Result<()> {
        self.write(move |c| {
            let n = c.execute(
                "UPDATE services SET compatibility_date = ?2, compatibility_flags = ?3 WHERE id = ?1",
                params![service.to_string(), compat.date, to_json(&compat.flags)?],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    pub async fn set_service_public_block(&self, service: ServiceId, block: Option<PublicBlock>) -> Result<()> {
        let json = block.as_ref().map(to_json).transpose()?;
        self.write(move |c| {
            let n = c.execute(
                "UPDATE services SET public_block = ?2 WHERE id = ?1",
                params![service.to_string(), json],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    // -- apply markers (`managed_by`) --

    /// Mark (or unmark with `None`) a schedule as created by apply.
    pub async fn schedule_set_managed_by(&self, id: ScheduleId, managed_by: Option<String>) -> Result<()> {
        self.write(move |c| {
            let n = c.execute(
                "UPDATE schedules SET managed_by = ?2 WHERE id = ?1",
                params![id.to_string(), managed_by],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    /// Ids of the service's schedules marked `managed_by`.
    pub async fn schedules_managed(&self, service: ServiceId, managed_by: &str) -> Result<Vec<ScheduleId>> {
        let managed_by = managed_by.to_string();
        self.db
            .read(move |c| {
                let mut st =
                    c.prepare_cached("SELECT id FROM schedules WHERE service_id = ?1 AND managed_by = ?2 ORDER BY id")?;
                let ids = st
                    .query_map(params![service.to_string(), managed_by], |r| {
                        parse_col::<ScheduleId>(&r.get::<_, String>(0)?, 0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(ids)
            })
            .await
    }

    /// `(id, managed_by)` of the service's schedules whose marker starts with `prefix`.
    pub async fn schedules_managed_prefixed(
        &self,
        service: ServiceId,
        prefix: &str,
    ) -> Result<Vec<(ScheduleId, String)>> {
        let like = format!(
            "{}%",
            prefix.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
        );
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(
                    "SELECT id, managed_by FROM schedules WHERE service_id = ?1 AND managed_by LIKE ?2 ESCAPE '\\' ORDER BY id",
                )?;
                let rows = st
                    .query_map(params![service.to_string(), like], |r| {
                        Ok((parse_col::<ScheduleId>(&r.get::<_, String>(0)?, 0)?, r.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    /// `(managed_by, redirect_to)` of a host mapping; `None` when the host is unknown.
    pub async fn host_project_fields(&self, host: &str) -> Result<Option<(Option<String>, Option<String>)>> {
        let host = host.to_string();
        self.db
            .read(move |c| {
                Ok(c.query_row(
                    "SELECT managed_by, redirect_to FROM hosts WHERE host = ?1",
                    [host],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?)
            })
            .await
    }

    pub async fn host_set_project_fields(
        &self,
        host: &str,
        managed_by: Option<String>,
        redirect_to: Option<String>,
    ) -> Result<()> {
        let host = host.to_string();
        self.write(move |c| {
            let n = c.execute(
                "UPDATE hosts SET managed_by = ?2, redirect_to = ?3 WHERE host = ?1",
                params![host, managed_by, redirect_to],
            )?;
            if n == 0 {
                return Err(StoreError::NotFound);
            }
            Ok(())
        })
        .await
    }

    /// Hosts of a service marked `managed_by`.
    pub async fn hosts_managed(&self, service: ServiceId, managed_by: &str) -> Result<Vec<String>> {
        let managed_by = managed_by.to_string();
        self.db
            .read(move |c| {
                let mut st =
                    c.prepare_cached("SELECT host FROM hosts WHERE service_id = ?1 AND managed_by = ?2 ORDER BY host")?;
                let hosts = st
                    .query_map(params![service.to_string(), managed_by], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(hosts)
            })
            .await
    }

    pub async fn managed_consumer_set(
        &self,
        service: ServiceId,
        topic: &str,
        group: &str,
        managed_by: &str,
    ) -> Result<()> {
        let (topic, group, managed_by) = (topic.to_string(), group.to_string(), managed_by.to_string());
        self.db
            .write(move |c| {
                c.execute(
                    "INSERT INTO managed_consumers (service_id, topic, group_name, managed_by) VALUES (?1, ?2, ?3, ?4) \
                     ON CONFLICT (service_id, topic, group_name) DO UPDATE SET managed_by = excluded.managed_by",
                    params![service.to_string(), topic, group, managed_by],
                )?;
                Ok(())
            })
            .await
    }

    /// `true` when a marker existed.
    pub async fn managed_consumer_clear(&self, service: ServiceId, topic: &str, group: &str) -> Result<bool> {
        let (topic, group) = (topic.to_string(), group.to_string());
        self.db
            .write(move |c| {
                let n = c.execute(
                    "DELETE FROM managed_consumers WHERE service_id = ?1 AND topic = ?2 AND group_name = ?3",
                    params![service.to_string(), topic, group],
                )?;
                Ok(n > 0)
            })
            .await
    }

    /// `(topic, group)` pairs of the service marked `managed_by`.
    pub async fn managed_consumers(&self, service: ServiceId, managed_by: &str) -> Result<Vec<(String, String)>> {
        let managed_by = managed_by.to_string();
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(
                    "SELECT topic, group_name FROM managed_consumers WHERE service_id = ?1 AND managed_by = ?2 \
                     ORDER BY topic, group_name",
                )?;
                let rows = st
                    .query_map(params![service.to_string(), managed_by], |r| Ok((r.get(0)?, r.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    // -- TLS certificates and node secrets --

    pub async fn tls_cert_get(&self, host: &str) -> Result<Option<TlsCertRow>> {
        let host = host.to_string();
        self.db
            .read(move |c| {
                Ok(c.query_row(
                    &format!("SELECT {TLS_COLS} FROM tls_certs WHERE host = ?1"),
                    [host],
                    tls_row,
                )
                .optional()?)
            })
            .await
    }

    /// Insert or replace the whole record.
    pub async fn tls_cert_put(&self, row: TlsCertRow) -> Result<()> {
        self.db
            .write(move |c| {
                c.execute(
                    &format!(
                        "INSERT INTO tls_certs ({TLS_COLS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) \
                         ON CONFLICT (host) DO UPDATE SET tenant_id = excluded.tenant_id, chain_pem = excluded.chain_pem, \
                         key_sealed = excluded.key_sealed, not_before = excluded.not_before, not_after = excluded.not_after, \
                         status = excluded.status, last_error = excluded.last_error, updated_at = excluded.updated_at"
                    ),
                    params![
                        row.host,
                        row.tenant_id.to_string(),
                        row.chain_pem,
                        row.key_sealed,
                        row.not_before,
                        row.not_after,
                        row.status,
                        row.last_error,
                        row.updated_at
                    ],
                )?;
                Ok(())
            })
            .await
    }

    /// Change status and error only (the issued chain and key stay).
    pub async fn tls_cert_set_status(
        &self,
        host: &str,
        status: &str,
        last_error: Option<String>,
        now: i64,
    ) -> Result<()> {
        let (host, status) = (host.to_string(), status.to_string());
        self.db
            .write(move |c| {
                let n = c.execute(
                    "UPDATE tls_certs SET status = ?2, last_error = ?3, updated_at = ?4 WHERE host = ?1",
                    params![host, status, last_error, now],
                )?;
                if n == 0 {
                    return Err(StoreError::NotFound);
                }
                Ok(())
            })
            .await
    }

    pub async fn tls_cert_delete(&self, host: &str) -> Result<bool> {
        let host = host.to_string();
        self.db
            .write(move |c| Ok(c.execute("DELETE FROM tls_certs WHERE host = ?1", [host])? > 0))
            .await
    }

    /// All records, or one tenant's, ordered by host.
    pub async fn tls_certs_list(&self, tenant: Option<TenantId>) -> Result<Vec<TlsCertRow>> {
        self.db
            .read(move |c| {
                let t = tenant.map(|t| t.to_string());
                let mut st = c.prepare_cached(&format!(
                    "SELECT {TLS_COLS} FROM tls_certs WHERE (?1 IS NULL OR tenant_id = ?1) ORDER BY host"
                ))?;
                let rows = st.query_map([t], tls_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    /// Issued certificates expiring at or before `before_ms`.
    pub async fn tls_certs_expiring(&self, before_ms: i64) -> Result<Vec<TlsCertRow>> {
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(&format!(
                    "SELECT {TLS_COLS} FROM tls_certs WHERE status IN ('issued', 'renewing') AND not_after <= ?1 \
                     ORDER BY not_after"
                ))?;
                let rows = st
                    .query_map([before_ms], tls_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn tls_cert_count(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c.query_row(
                    "SELECT count(*) FROM tls_certs WHERE tenant_id = ?1",
                    [tenant.to_string()],
                    |r| r.get(0),
                )?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    /// Every active host with its owner tenant (the hosts that need a certificate).
    pub async fn hosts_active_with_tenant(&self) -> Result<Vec<(String, TenantId)>> {
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(
                    "SELECT h.host, s.tenant_id FROM hosts h JOIN services s ON s.id = h.service_id \
                     WHERE h.status = 'active' ORDER BY h.host",
                )?;
                let rows = st
                    .query_map([], |r| {
                        Ok((r.get::<_, String>(0)?, parse_col(&r.get::<_, String>(1)?, 1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn node_secret_get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let name = name.to_string();
        self.db
            .read(move |c| {
                Ok(
                    c.query_row("SELECT sealed FROM node_secrets WHERE name = ?1", [name], |r| r.get(0))
                        .optional()?,
                )
            })
            .await
    }

    pub async fn node_secret_put(&self, name: &str, sealed: Vec<u8>, now: i64) -> Result<()> {
        let name = name.to_string();
        self.db
            .write(move |c| {
                c.execute(
                    "INSERT INTO node_secrets (name, sealed, updated_at) VALUES (?1, ?2, ?3) \
                     ON CONFLICT (name) DO UPDATE SET sealed = excluded.sealed, updated_at = excluded.updated_at",
                    params![name, sealed, now],
                )?;
                Ok(())
            })
            .await
    }

    // -- catalog replication (cluster) --

    /// Rows modified through the writer since it opened: changes whenever the catalog may have.
    pub async fn catalog_changes(&self) -> Result<u64> {
        self.db
            .call(|c| Ok(c.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0))? as u64))
            .await
    }

    /// A consistent copy of the whole `meta.db` (`VACUUM INTO`) with [`Self::catalog_changes`] at
    /// the moment it was taken. The leader ships it to followers ([`Self::catalog_restore`]).
    pub async fn catalog_snapshot(&self) -> Result<(u64, Vec<u8>)> {
        self.db
            .call(|c| {
                let tmp = std::env::temp_dir().join(format!("rt-catalog-{}.db", crate::sqlutil::unique_name()));
                let out = (|| {
                    c.execute("VACUUM INTO ?1", [tmp.to_string_lossy()])?;
                    let changes = c.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0))? as u64;
                    Ok((changes, std::fs::read(&tmp)?))
                })();
                let _ = std::fs::remove_file(&tmp);
                out
            })
            .await
    }

    /// Replace every replicated table of this `meta.db` with the rows of `snapshot` (a leader's
    /// [`Self::catalog_snapshot`]), in one transaction. Node-local tables ([`CATALOG_LOCAL_TABLES`])
    /// stay. Refused when the schema versions differ. Returns the artifact digests the catalog
    /// references (sources, locks, bundles, vendored modules), so the caller can fetch missing ones.
    pub async fn catalog_restore(&self, snapshot: Vec<u8>) -> Result<Vec<String>> {
        let out = self
            .db
            .call(move |c| {
                let tmp = std::env::temp_dir().join(format!("rt-catalog-{}.db", crate::sqlutil::unique_name()));
                std::fs::write(&tmp, &snapshot)?;
                c.execute_batch("PRAGMA foreign_keys = OFF")?;
                let attached = c.execute("ATTACH DATABASE ?1 AS src", [tmp.to_string_lossy()]);
                let out = attached.map_err(StoreError::from).and_then(|_| restore_from_src(c));
                let _ = c.execute_batch("DETACH DATABASE src");
                let _ = c.execute_batch("PRAGMA foreign_keys = ON");
                let _ = std::fs::remove_file(&tmp);
                out
            })
            .await?;
        self.generation.fetch_add(1, Ordering::Relaxed);
        Ok(out)
    }

    // -- hosted DNS --

    /// `zone_taken` when the apex exists, for any tenant.
    pub async fn dns_zone_create(&self, zone: &str, tenant: TenantId, now: i64) -> Result<DnsZoneRow> {
        let zone = zone.to_string();
        self.db
            .write(move |c| {
                match c.execute(
                    "INSERT INTO dns_zones (zone, tenant_id, status, created_at, serial) \
                     VALUES (?1, ?2, 'pending_delegation', ?3, 1)",
                    params![zone, tenant.to_string(), now],
                ) {
                    Ok(_) => {}
                    Err(e) if is_unique_violation(&e) => return Err(StoreError::Conflict("zone_taken")),
                    Err(e) => return Err(e.into()),
                }
                Ok(DnsZoneRow {
                    zone,
                    tenant_id: tenant,
                    status: "pending_delegation".into(),
                    created_at: now,
                    verified_at: None,
                    serial: 1,
                })
            })
            .await
    }

    pub async fn dns_zone_get(&self, zone: &str) -> Result<Option<DnsZoneRow>> {
        let zone = zone.to_string();
        self.db
            .read(move |c| {
                Ok(c.query_row(
                    &format!("SELECT {ZONE_COLS} FROM dns_zones WHERE zone = ?1"),
                    [zone],
                    zone_row,
                )
                .optional()?)
            })
            .await
    }

    pub async fn dns_zones_list(&self, tenant: Option<TenantId>) -> Result<Vec<DnsZoneRow>> {
        self.db
            .read(move |c| {
                let t = tenant.map(|t| t.to_string());
                let mut st = c.prepare_cached(&format!(
                    "SELECT {ZONE_COLS} FROM dns_zones WHERE (?1 IS NULL OR tenant_id = ?1) ORDER BY zone"
                ))?;
                let rows = st.query_map([t], zone_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn dns_zone_count(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c.query_row(
                    "SELECT count(*) FROM dns_zones WHERE tenant_id = ?1",
                    [tenant.to_string()],
                    |r| r.get(0),
                )?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    /// `active` stamps `verified_at`; `pending_delegation` clears it. Bumps the serial.
    pub async fn dns_zone_set_status(&self, zone: &str, status: &str, now: i64) -> Result<()> {
        let (zone, status) = (zone.to_string(), status.to_string());
        self.db
            .write(move |c| {
                let verified = (status == "active").then_some(now);
                let n = c.execute(
                    "UPDATE dns_zones SET status = ?2, verified_at = ?3, serial = serial + 1 WHERE zone = ?1",
                    params![zone, status, verified],
                )?;
                if n == 0 {
                    return Err(StoreError::NotFound);
                }
                Ok(())
            })
            .await
    }

    /// Deletes its records with it.
    pub async fn dns_zone_delete(&self, zone: &str) -> Result<bool> {
        let zone = zone.to_string();
        self.db
            .write(move |c| Ok(c.execute("DELETE FROM dns_zones WHERE zone = ?1", [zone])? > 0))
            .await
    }

    pub async fn dns_records_list(&self, zone: &str) -> Result<Vec<DnsRecordRow>> {
        let zone = zone.to_string();
        self.db
            .read(move |c| {
                let mut st = c.prepare_cached(&format!(
                    "SELECT {RECORD_COLS} FROM dns_records WHERE zone = ?1 ORDER BY name, type, id"
                ))?;
                let rows = st
                    .query_map([zone], record_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn dns_record_count(&self, tenant: TenantId) -> Result<u64> {
        self.db
            .read(move |c| {
                let n: i64 = c.query_row(
                    "SELECT count(*) FROM dns_records r JOIN dns_zones z ON z.zone = r.zone WHERE z.tenant_id = ?1",
                    [tenant.to_string()],
                    |r| r.get(0),
                )?;
                Ok(n.max(0) as u64)
            })
            .await
    }

    /// Insert one record and bump the zone serial.
    pub async fn dns_record_insert(&self, rec: DnsRecordRow) -> Result<()> {
        self.db
            .write(move |c| {
                bump_serial(c, &rec.zone)?;
                insert_record(c, &rec)
            })
            .await
    }

    /// `true` when the record existed; bumps the serial then.
    pub async fn dns_record_delete(&self, zone: &str, id: &str) -> Result<bool> {
        let (zone, id) = (zone.to_string(), id.to_string());
        self.db
            .write(move |c| {
                let n = c.execute("DELETE FROM dns_records WHERE zone = ?1 AND id = ?2", params![zone, id])?;
                if n > 0 {
                    bump_serial(c, &zone)?;
                }
                Ok(n > 0)
            })
            .await
    }

    /// Replace every record of the zone (all of it, or only those with `only_managed_by`) with
    /// `records` in one transaction; one serial bump.
    pub async fn dns_records_replace(
        &self,
        zone: &str,
        only_managed_by: Option<String>,
        records: Vec<DnsRecordRow>,
    ) -> Result<()> {
        let zone = zone.to_string();
        self.db
            .write(move |c| {
                bump_serial(c, &zone)?;
                match &only_managed_by {
                    Some(m) => c.execute(
                        "DELETE FROM dns_records WHERE zone = ?1 AND managed_by = ?2",
                        params![zone, m],
                    )?,
                    None => c.execute("DELETE FROM dns_records WHERE zone = ?1", [&zone])?,
                };
                for r in &records {
                    if r.zone != zone {
                        return Err(StoreError::Invalid("record zone differs".into()));
                    }
                    insert_record(c, r)?;
                }
                Ok(())
            })
            .await
    }
}

fn upload_by_id(c: &Connection, id: &str) -> Result<Option<AssetUploadRow>> {
    let row = c
        .query_row(
            "SELECT id, service_id, tenant_id, manifest_json, config_json, rules_json, expires_at \
             FROM asset_uploads WHERE id = ?1",
            [id],
            |r| {
                Ok(AssetUploadRow {
                    id: r.get(0)?,
                    service_id: parse_col(&r.get::<_, String>(1)?, 1)?,
                    tenant_id: parse_col(&r.get::<_, String>(2)?, 2)?,
                    manifest: json_col(&r.get::<_, String>(3)?, 3)?,
                    config: json_col(&r.get::<_, String>(4)?, 4)?,
                    rules: json_col(&r.get::<_, String>(5)?, 5)?,
                    expires_at: r.get(6)?,
                })
            },
        )
        .optional()?;
    Ok(row)
}
