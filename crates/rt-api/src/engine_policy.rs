//! `GET /v1/node/engines`, `PUT /v1/node/engines/{engine}`: operator limits per guest engine.
//!
//! An engine's policy is `enabled` plus a fractional CPU-core limit (`None` = unlimited, `0` =
//! fully disabled). Policies persist in a JSON file and are re-applied at startup. Enforcement is
//! the server's ([`EngineEnforcer`]): a disabled engine takes no new work while in-flight work
//! finishes (`state = draining` until it has).

use std::path::PathBuf;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::Json;
use parking_lot::Mutex;
use rt_types::RuntimeKind;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::auth::Auth;
use crate::error::{ApiError, ErrorEnvelope};
use crate::state::ApiState;

/// Every engine, in the order the API lists them.
pub const ENGINES: [RuntimeKind; 2] = [RuntimeKind::Deno, RuntimeKind::Wasm];

/// Smallest non-zero core limit and the granularity of limits.
pub const CORE_STEP: f64 = 0.01;

/// What the operator asked for one engine.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct EnginePolicy {
    pub enabled: bool,
    /// `None` = unlimited; `Some(0.0)` = fully disabled.
    pub cpu_cores: Option<f64>,
}

impl Default for EnginePolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            cpu_cores: None,
        }
    }
}

impl EnginePolicy {
    /// Takes no new work.
    pub fn is_disabled(&self) -> bool {
        !self.enabled || self.cpu_cores == Some(0.0)
    }
}

/// Implemented by the server: the facts and the enforcement behind the policies.
pub trait EngineEnforcer: Send + Sync {
    /// CPU cores of the host (upper bound of a limit).
    fn host_cores(&self) -> f64;
    /// The engine is built into and loaded by this node.
    fn available(&self, engine: RuntimeKind) -> bool;
    /// Tasks of the engine running now.
    fn inflight(&self, engine: RuntimeKind) -> u32;
    /// Enforce `policy` live. Idempotent; never aborts in-flight work.
    fn apply(&self, engine: RuntimeKind, policy: EnginePolicy) -> Result<(), String>;
}

/// An enforcer that does nothing and reports every engine available (tests, embedders).
pub struct NoEnforcement {
    pub cores: f64,
}

impl EngineEnforcer for NoEnforcement {
    fn host_cores(&self) -> f64 {
        self.cores
    }
    fn available(&self, _: RuntimeKind) -> bool {
        true
    }
    fn inflight(&self, _: RuntimeKind) -> u32 {
        0
    }
    fn apply(&self, _: RuntimeKind, _: EnginePolicy) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
struct Entry {
    policy: EnginePolicy,
    updated_at: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct File {
    #[serde(default)]
    deno: Entry,
    #[serde(default)]
    wasm: Entry,
}

impl File {
    fn get(&self, e: RuntimeKind) -> Entry {
        match e {
            RuntimeKind::Deno => self.deno,
            RuntimeKind::Wasm => self.wasm,
        }
    }
    fn set(&mut self, e: RuntimeKind, v: Entry) {
        match e {
            RuntimeKind::Deno => self.deno = v,
            RuntimeKind::Wasm => self.wasm = v,
        }
    }
}

/// Persistent engine policies.
pub struct EnginePolicyStore {
    path: Option<PathBuf>,
    enforcer: Arc<dyn EngineEnforcer>,
    state: Mutex<File>,
}

impl EnginePolicyStore {
    /// Load `path` (absent = defaults) and apply each available engine's policy. A policy for an
    /// engine this node does not have is kept in the file but not applied.
    pub fn open(path: PathBuf, enforcer: Arc<dyn EngineEnforcer>) -> Result<Arc<Self>, String> {
        let file = match std::fs::read(&path) {
            Ok(b) => serde_json::from_slice::<File>(&b).map_err(|e| format!("{}: {e}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => File::default(),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let store = Arc::new(Self {
            path: Some(path),
            enforcer,
            state: Mutex::new(file.clone()),
        });
        for e in ENGINES {
            if store.enforcer.available(e) {
                store.enforcer.apply(e, file.get(e).policy)?;
            }
        }
        Ok(store)
    }

    /// Not persisted (tests).
    pub fn in_memory(enforcer: Arc<dyn EngineEnforcer>) -> Arc<Self> {
        Arc::new(Self {
            path: None,
            enforcer,
            state: Mutex::new(File::default()),
        })
    }

    pub fn view(&self, e: RuntimeKind) -> EngineView {
        let entry = self.state.lock().get(e);
        let available = self.enforcer.available(e);
        let inflight = if available { self.enforcer.inflight(e) } else { 0 };
        let state = if !entry.policy.is_disabled() {
            "active"
        } else if inflight > 0 {
            "draining"
        } else {
            "disabled"
        };
        EngineView {
            engine: e.as_str().to_string(),
            available,
            enabled: entry.policy.enabled,
            cpu_cores: entry.policy.cpu_cores,
            state: state.to_string(),
            inflight,
            updated_at: entry.updated_at,
        }
    }

    pub fn list(&self) -> EnginesView {
        EnginesView {
            host_cores: self.enforcer.host_cores(),
            engines: ENGINES.iter().map(|e| self.view(*e)).collect(),
        }
    }

    /// Validate, enforce, persist. A failed write puts the previous policy back.
    pub fn update(&self, e: RuntimeKind, req: &EngineUpdate, now_ms: i64) -> Result<EngineView, ApiError> {
        if req.enabled.is_none() && req.cpu_cores.is_none() {
            return Err(ApiError::invalid("give `cpu_cores` and/or `enabled`"));
        }
        if !self.enforcer.available(e) {
            return Err(ApiError::new(
                "engine_unavailable",
                format!("engine `{e}` is not available on this node"),
            ));
        }
        let host = self.enforcer.host_cores();
        let mut st = self.state.lock();
        let old = st.get(e);
        let mut policy = old.policy;
        if let Some(v) = &req.cpu_cores {
            policy.cpu_cores = match v {
                None => None,
                Some(c) => Some(check_cores(*c, host)?),
            };
        }
        if let Some(en) = req.enabled {
            policy.enabled = en;
        }
        let entry = Entry {
            policy,
            updated_at: Some(now_ms),
        };
        self.enforcer
            .apply(e, policy)
            .map_err(|m| ApiError::new("unavailable", m))?;
        let mut next = st.clone();
        next.set(e, entry);
        if let Err(m) = self.persist(&next) {
            // Best effort: the failed write is the error the caller sees.
            let _ = self.enforcer.apply(e, old.policy);
            return Err(ApiError::new("unavailable", m));
        }
        *st = next;
        drop(st);
        Ok(self.view(e))
    }

    fn persist(&self, f: &File) -> Result<(), String> {
        let Some(path) = &self.path else { return Ok(()) };
        let bytes = serde_json::to_vec_pretty(f).map_err(|e| e.to_string())?;
        let tmp = path.with_extension("json.tmp");
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        }
        std::fs::write(&tmp, bytes).map_err(|e| format!("{}: {e}", tmp.display()))?;
        std::fs::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// A finite limit in `0..=host`, a multiple of [`CORE_STEP`] (rounded to it).
fn check_cores(c: f64, host: f64) -> Result<f64, ApiError> {
    if !c.is_finite() || c < 0.0 {
        return Err(ApiError::invalid("`cpu_cores` must be a number >= 0"));
    }
    if c > host {
        return Err(ApiError::invalid(format!(
            "`cpu_cores` {c} exceeds the host's {host} cores"
        )));
    }
    let r = (c / CORE_STEP).round() * CORE_STEP;
    let r = (r * 100.0).round() / 100.0;
    if c > 0.0 && r == 0.0 {
        return Err(ApiError::invalid(format!(
            "`cpu_cores` must be 0 or at least {CORE_STEP}"
        )));
    }
    Ok(r)
}

/// One engine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct EngineView {
    /// `deno` | `wasm`.
    pub engine: String,
    /// Built into and loaded by this node.
    pub available: bool,
    pub enabled: bool,
    /// Fractional core limit; `null` = unlimited, `0` = fully disabled.
    pub cpu_cores: Option<f64>,
    /// `active` | `draining` (disabled, work still in flight) | `disabled`.
    pub state: String,
    pub inflight: u32,
    /// ms since the epoch of the last change; `null` = never changed.
    pub updated_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EnginesView {
    pub host_cores: f64,
    pub engines: Vec<EngineView>,
}

/// Body of `PUT /v1/node/engines/{engine}`; omitted keys stay as they are.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct EngineUpdate {
    /// A number sets the limit; `null` clears it (unlimited).
    #[serde(default, deserialize_with = "some_or_null")]
    #[schema(value_type = Option<f64>)]
    pub cpu_cores: Option<Option<f64>>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

fn some_or_null<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Option<f64>>, D::Error> {
    Option::<f64>::deserialize(d).map(Some)
}

fn parse_engine(s: &str) -> Result<RuntimeKind, ApiError> {
    s.parse::<RuntimeKind>().map_err(ApiError::invalid)
}

/// Limits and on/off state of every engine (operator).
#[utoipa::path(get, path = "/v1/node/engines", tag = "node",
    responses((status = 200, body = EnginesView), (status = 403, body = ErrorEnvelope)))]
pub(crate) async fn engines_get(State(s): State<ApiState>, a: Auth) -> Result<Json<EnginesView>, ApiError> {
    a.require_operator()?;
    Ok(Json(s.engine_policy.list()))
}

/// Set an engine's CPU-core limit and/or switch it on or off (operator). New work of a disabled
/// engine is refused; running work finishes.
#[utoipa::path(put, path = "/v1/node/engines/{engine}", tag = "node", request_body = EngineUpdate,
    params(("engine" = String, Path, description = "`deno` | `wasm`")),
    responses((status = 200, body = EngineView), (status = 403, body = ErrorEnvelope),
        (status = 409, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn engine_put(
    State(s): State<ApiState>,
    a: Auth,
    Path(engine): Path<String>,
    crate::extract::ApiJson(b): crate::extract::ApiJson<EngineUpdate>,
) -> Result<Json<EngineView>, ApiError> {
    a.require_operator()?;
    let e = parse_engine(&engine)?;
    let v = s.engine_policy.update(e, &b, s.clock.unix_ms())?;
    Ok(Json(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{Method, StatusCode};
    use serde_json::json;

    struct Fake {
        applied: Mutex<Vec<(RuntimeKind, EnginePolicy)>>,
        inflight: u32,
    }
    impl EngineEnforcer for Fake {
        fn host_cores(&self) -> f64 {
            4.0
        }
        fn available(&self, e: RuntimeKind) -> bool {
            e == RuntimeKind::Deno
        }
        fn inflight(&self, _: RuntimeKind) -> u32 {
            self.inflight
        }
        fn apply(&self, e: RuntimeKind, p: EnginePolicy) -> Result<(), String> {
            self.applied.lock().push((e, p));
            Ok(())
        }
    }
    fn fake(inflight: u32) -> Arc<Fake> {
        Arc::new(Fake {
            applied: Mutex::new(vec![]),
            inflight,
        })
    }
    fn upd(v: serde_json::Value) -> EngineUpdate {
        serde_json::from_value(v).expect("update")
    }

    #[test]
    fn body_distinguishes_null_from_absent() {
        assert_eq!(upd(json!({})).cpu_cores, None);
        assert_eq!(upd(json!({"cpu_cores": null})).cpu_cores, Some(None));
        assert_eq!(upd(json!({"cpu_cores": 0.5})).cpu_cores, Some(Some(0.5)));
    }

    #[test]
    fn fractional_limit_persists_across_restart_and_is_reapplied() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("engines.json");
        let f = fake(0);
        let st = EnginePolicyStore::open(path.clone(), f.clone()).expect("open");
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"cpu_cores": 1.5})), 7)
            .expect("put");
        assert_eq!(
            (v.cpu_cores, v.state.as_str(), v.updated_at),
            (Some(1.5), "active", Some(7))
        );
        let f2 = fake(0);
        let st2 = EnginePolicyStore::open(path, f2.clone()).expect("reopen");
        assert_eq!(st2.view(RuntimeKind::Deno).cpu_cores, Some(1.5));
        assert_eq!(f2.applied.lock().last().map(|x| x.1.cpu_cores), Some(Some(1.5)));
    }

    #[test]
    fn zero_cores_disables_and_limit_and_enabled_are_independent() {
        let st = EnginePolicyStore::in_memory(fake(0));
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"cpu_cores": 0})), 1)
            .expect("zero");
        assert_eq!(v.state, "disabled");
        assert!(v.enabled, "zero is a limit, enabled untouched");
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"cpu_cores": 2})), 2)
            .expect("limit");
        assert_eq!(v.state, "active");
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"enabled": false})), 3)
            .expect("off");
        assert_eq!((v.state.as_str(), v.cpu_cores), ("disabled", Some(2.0)), "limit kept");
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"enabled": true, "cpu_cores": null})), 4)
            .expect("on");
        assert_eq!((v.state.as_str(), v.cpu_cores), ("active", None));
    }

    #[test]
    fn disabled_with_work_in_flight_is_draining() {
        let st = EnginePolicyStore::in_memory(fake(3));
        let v = st
            .update(RuntimeKind::Deno, &upd(json!({"enabled": false})), 1)
            .expect("off");
        assert_eq!((v.state.as_str(), v.inflight), ("draining", 3));
    }

    #[test]
    fn bad_requests_leave_policy_and_enforcer_untouched() {
        let f = fake(0);
        let st = EnginePolicyStore::in_memory(f.clone());
        for body in [
            json!({}),
            json!({"cpu_cores": -1}),
            json!({"cpu_cores": 4.5}),
            json!({"cpu_cores": 0.001}),
        ] {
            let e = st.update(RuntimeKind::Deno, &upd(body), 1).expect_err("rejected");
            assert_eq!(e.code, "validation_failed");
        }
        let e = st
            .update(RuntimeKind::Wasm, &upd(json!({"cpu_cores": 1})), 1)
            .expect_err("unavailable");
        assert_eq!(e.code, "engine_unavailable");
        assert!(f.applied.lock().is_empty());
        assert_eq!(st.view(RuntimeKind::Deno).updated_at, None);
    }

    #[tokio::test]
    async fn routes_are_operator_only_and_roundtrip() {
        let n = crate::test_support::node().await;
        let (st, _, b) = n.call(Method::GET, "/v1/node/engines", None, None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(b["engines"][0]["engine"], "deno");
        assert_eq!(b["engines"][0]["state"], "active");
        let (st, _, b) = n
            .call(
                Method::PUT,
                "/v1/node/engines/deno",
                None,
                Some(json!({"cpu_cores": 0.25})),
            )
            .await;
        assert_eq!((st, &b["cpu_cores"]), (StatusCode::OK, &json!(0.25)));
        let (st, _, b) = n
            .call(
                Method::PUT,
                "/v1/node/engines/nope",
                None,
                Some(json!({"enabled": false})),
            )
            .await;
        assert_eq!(
            (st, b["error"]["code"].as_str()),
            (StatusCode::UNPROCESSABLE_ENTITY, Some("validation_failed"))
        );
    }
}
