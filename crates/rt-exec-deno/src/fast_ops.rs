//! Synchronous guest ops that skip the serde round trip: the value is returned as a plain V8 string
//! (or null), not a `serde_json::Value`. Behavior and errors are those of `ops::env_of`.

use deno_core::{op2, OpState};
use deno_error::JsErrorBox;

use crate::ops::env_of;

/// `Deno.env.get`: the env var or secret named `name`, or null. Env wins over a same-named secret.
#[op2]
#[string]
pub fn op_rt_env_get(state: &mut OpState, #[string] name: &str) -> Result<Option<String>, JsErrorBox> {
    Ok(env_of(state)?.and_then(|env| {
        env.env
            .iter()
            .chain(env.secrets.iter())
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }))
}

/// `std:secrets` `get`: one secret of the service, or null. Only the secrets part of the bundle is
/// searched, so a plain env var is never a secret; the last definition wins.
#[op2]
#[string]
pub fn op_rt_secret_get(state: &mut OpState, #[string] name: &str) -> Result<Option<String>, JsErrorBox> {
    Ok(env_of(state)?.and_then(|env| {
        env.secrets
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }))
}

/// Request-scoped facade cache. Lives in `TaskOps`, which is built fresh for every task, so a
/// reused isolate never carries a facade (and its CPU meter / storage quota) across requests.
/// A facade is cloned out, never borrowed, so the `OpState` borrow ends before any `await`.
#[derive(Default)]
pub struct Handles {
    kv: Option<rt_host::KvFacade>,
    sql: Option<rt_host::SqlFacade>,
}

impl Handles {
    pub fn kv(&mut self, host: &rt_host::HostHandle) -> rt_host::KvFacade {
        self.kv.get_or_insert_with(|| host.kv()).clone()
    }

    pub fn sql(&mut self, host: &rt_host::HostHandle) -> rt_host::SqlFacade {
        self.sql.get_or_insert_with(|| host.sql()).clone()
    }
}
