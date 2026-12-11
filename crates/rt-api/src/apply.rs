//! Declarative apply: `POST /v1/services/{s}/apply[?dry_run=1]` (docs/design/project-config.md §5).
//!
//! The manifest is validated and diffed against the stored state first (no writes); a dry run
//! stops there. Otherwise the steps run in order (service config, compat, vars, topics, consumers,
//! schedules, domains, activation). A failing step after a write is `409 apply_partial`; the live
//! version is only switched by the last step.

use std::collections::{BTreeMap, BTreeSet};

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use rt_store::ServiceCompat;
use rt_types::events::{
    valid_topic_name, EventsConfig, Namespace, OnExhausted, StreamConsumer, DEFAULT_RETENTION_HOURS,
};
use rt_types::{
    check_compat_date, parse_compat_flags, EgressRules, LimitsConfig, ScheduleId, Scope, Service, TriggerSwitches,
    VersionNo, WsServiceConfig,
};
use serde::Deserialize;
use serde_json::{json, Value};
use utoipa::IntoParams;

use crate::auth::Auth;
use crate::control::{claim_host, host_view_full, load_service};
use crate::dto::{
    ApplyBody, ApplyChange, ApplyDomain, ApplyManifest, ApplyResult, HostView, PatchServiceBody, ScheduleBody,
    SetLiveBody, SetLiveQuery,
};
use crate::error::{ApiError, ErrorEnvelope};
use crate::extract::{ApiJson, ApiQuery};
use crate::state::{ApiState, ControlEvent};

/// `managed_by` of consumers and hosts created by apply; schedules carry `apply:<id>`.
const MARK: &str = "apply";
const HOUR_MS: u64 = 3_600_000;

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ApplyQuery {
    /// `1` / `true`: validate and diff only.
    pub dry_run: Option<String>,
}

pub fn routes() -> Router<ApiState> {
    Router::new().route("/v1/services/{s}/apply", post(apply))
}

enum Act {
    Config(Box<PatchServiceBody>),
    Compat(ServiceCompat),
    Env(BTreeMap<String, String>),
    Topic(String),
    Events {
        events: EventsConfig,
        set: Vec<(String, String)>,
        clear: Vec<(String, String)>,
    },
    SchedCreate(String, ScheduleBody),
    SchedPatch(ScheduleId, ScheduleBody),
    SchedDelete(ScheduleId),
    HostClaim {
        host: String,
        redirect_to: Option<String>,
    },
    HostDelete(String),
    Activate(u32),
}

struct Step {
    act: Act,
    changes: Vec<ApplyChange>,
}

fn change(kind: &str, op: &str, key: impl Into<String>, from: Option<Value>, to: Option<Value>) -> ApplyChange {
    ApplyChange {
        kind: kind.into(),
        op: op.into(),
        key: key.into(),
        from,
        to,
    }
}

fn bad(path: &str, message: impl Into<String>) -> ApiError {
    ApiError::invalid(message).with_details(json!({"path": path}))
}

fn truthy(v: Option<&str>) -> bool {
    matches!(v, Some("1" | "true"))
}

fn valid_schedule_id(id: &str) -> bool {
    let b = id.as_bytes();
    !b.is_empty()
        && b.len() <= 64
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_' || *c == b'-')
}

fn typed<T: serde::de::DeserializeOwned + serde::Serialize>(path: &str, v: &Value) -> Result<Value, ApiError> {
    let t: T = serde_json::from_value(v.clone()).map_err(|e| bad(path, format!("invalid `{path}`: {e}")))?;
    serde_json::to_value(t).map_err(|e| ApiError::invalid(e.to_string()))
}

fn store_err(e: rt_store::StoreError) -> ApiError {
    match e {
        rt_store::StoreError::Invalid(m) => ApiError::invalid(m),
        rt_store::StoreError::Conflict("topic_limit") => {
            ApiError::new("quota_exceeded", "the plan's topic limit is reached")
        }
        e => e.into(),
    }
}

fn namespace(svc: &Service) -> Namespace {
    Namespace {
        tenant: svc.tenant_id,
        project: svc.project_id,
        environment: svc.environment.clone(),
    }
}

/// Validate `m` against `svc` and the node, and diff it into ordered steps. Writes nothing.
async fn plan(s: &ApiState, svc: &Service, b: &ApplyBody) -> Result<Vec<Step>, ApiError> {
    let m: &ApplyManifest = &b.manifest;
    let mut steps: Vec<Step> = Vec::new();
    let plan = s.plans.plan_for(svc.tenant_id);

    // ---- validation that needs no state ----
    if let Some(d) = &m.compatibility_date {
        check_compat_date(d).map_err(|e| match e {
            rt_types::CompatError::DateUnsupported { max, .. } => ApiError::new(
                "compat_date_unsupported",
                format!("compatibility_date is later than {max}"),
            )
            .with_details(json!({"path": "/manifest/compatibility_date", "max": max})),
            e => bad("/manifest/compatibility_date", e.to_string()),
        })?;
    }
    if let Some(f) = &m.compatibility_flags {
        parse_compat_flags(f).map_err(|e| match e {
            rt_types::CompatError::FlagUnknown(name) => {
                ApiError::new("compat_flag_unknown", format!("unknown compatibility flag `{name}`"))
                    .with_details(json!({"path": "/manifest/compatibility_flags", "flag": name}))
            }
            e => bad("/manifest/compatibility_flags", e.to_string()),
        })?;
    }
    if let Some(sr) = &m.secrets_required {
        let have: BTreeSet<String> = s.meta.list_secrets(svc.id).await?.into_iter().map(|x| x.name).collect();
        let missing: Vec<&String> = sr.iter().filter(|n| !have.contains(*n)).collect();
        if !missing.is_empty() {
            return Err(
                ApiError::new("secrets_missing", "required secrets are not set on the service")
                    .with_details(json!({"missing": missing})),
            );
        }
    }
    if let Some(e) = &m.egress {
        let cfg = s.config.load();
        let allowed: Vec<u16> = if cfg.egress.tcp_enabled {
            cfg.egress
                .tcp_allowed_ports
                .iter()
                .copied()
                .filter(|p| plan.egress_tcp_ports.contains(p))
                .collect()
        } else {
            Vec::new()
        };
        if let Some(port) = e.tcp_ports.iter().find(|p| !allowed.contains(p)) {
            return Err(ApiError::new(
                "egress_port_not_allowed",
                format!("TCP port {port} is not allowed for this service"),
            )
            .with_details(json!({"port": port, "allowed": allowed})));
        }
    }
    let mut seen = BTreeSet::new();
    for (i, sc) in m.schedules.iter().flatten().enumerate() {
        if !valid_schedule_id(&sc.id) || !seen.insert(sc.id.as_str()) {
            return Err(bad(
                &format!("/manifest/schedules/{i}/id"),
                "schedule `id` must match ^[a-z0-9][a-z0-9_-]{0,63}$ and be unique",
            ));
        }
        if !matches!(sc.kind.as_str(), "cron" | "interval") {
            return Err(bad(
                &format!("/manifest/schedules/{i}/kind"),
                "`kind` is `cron` or `interval`",
            ));
        }
    }
    for (i, t) in m.topics.iter().flatten().enumerate() {
        if !valid_topic_name(&t.name) {
            return Err(bad(&format!("/manifest/topics/{i}/name"), "invalid topic name"));
        }
    }
    for (i, d) in m.domains.iter().flatten().enumerate() {
        if let Some(t) = &d.tls {
            if !matches!(t.as_str(), "acme" | "external") {
                return Err(bad(
                    &format!("/manifest/domains/{i}/tls"),
                    "`tls` is `acme` or `external`",
                ));
            }
        }
        if let Some(t) = &d.dns {
            if !matches!(t.as_str(), "external" | "hosted") {
                return Err(bad(
                    &format!("/manifest/domains/{i}/dns"),
                    "`dns` is `external` or `hosted`",
                ));
            }
        }
    }

    // ---- service config blocks: one patch ----
    let mut patch = PatchServiceBody {
        name: None,
        profile: None,
        limits: None,
        scaling: None,
        access: None,
        triggers: None,
        ingress: None,
        egress: None,
        environment: None,
        project: None,
        call: None,
        wasm: None,
        deno: None,
        durable: None,
        ws: None,
        events: None,
        async_invoke: None,
    };
    let mut cfg_changes = Vec::new();
    let cur = &svc.config;
    if let Some(p) = &m.profile {
        let want = p
            .clone()
            .unwrap_or_else(|| rt_types::Profile::default().as_str().to_string());
        let have = svc.profile.unwrap_or_default().as_str().to_string();
        if want != have {
            cfg_changes.push(change(
                "profile",
                "update",
                "profile",
                Some(json!(have)),
                Some(json!(want)),
            ));
            patch.profile = Some(want);
        }
    }
    if let Some(a) = &m.access {
        let want = if a == "private" { "internal" } else { a.as_str() };
        let have = serde_json::to_value(cur.access).unwrap_or(Value::Null);
        if have != json!(want) {
            cfg_changes.push(change("access", "update", "access", Some(have), Some(json!(want))));
            patch.access = Some(want.to_string());
        }
    }
    if let Some(l) = &m.limits {
        let to = typed::<LimitsConfig>("/manifest/limits", l)?;
        let from = serde_json::to_value(&cur.limits).unwrap_or(Value::Null);
        if to != from {
            cfg_changes.push(change("limits", "update", "limits", Some(from), Some(to.clone())));
            patch.limits = Some(to);
        }
    }
    if let Some(e) = &m.egress {
        let to = serde_json::to_value(EgressRules {
            allowed_hosts: e.allowed_hosts.clone(),
            denied_hosts: e.denied_hosts.clone(),
            tcp_ports: e.tcp_ports.clone(),
        })
        .unwrap_or(Value::Null);
        let from = serde_json::to_value(&cur.egress).unwrap_or(Value::Null);
        if to != from {
            cfg_changes.push(change("egress", "update", "egress", Some(from), Some(to.clone())));
            patch.egress = Some(to);
        }
    }
    if let Some(w) = &m.ws {
        let to = typed::<WsServiceConfig>("/manifest/ws", &w.clone().unwrap_or_else(|| json!({})))?;
        let from = serde_json::to_value(&cur.ws).unwrap_or(Value::Null);
        if to != from {
            cfg_changes.push(change("ws", "update", "ws", Some(from), Some(to.clone())));
            patch.ws = Some(to);
        }
    }
    if let Some(t) = &m.triggers {
        let to = typed::<TriggerSwitches>("/manifest/triggers", &t.clone().unwrap_or_else(|| json!({})))?;
        let from = serde_json::to_value(cur.triggers).unwrap_or(Value::Null);
        if to != from {
            cfg_changes.push(change("triggers", "update", "triggers", Some(from), Some(to.clone())));
            patch.triggers = Some(to);
        }
    }
    if let Some(d) = m.durable {
        if d != cur.durable {
            cfg_changes.push(change(
                "durable",
                "update",
                "durable",
                Some(json!(cur.durable)),
                Some(json!(d)),
            ));
            patch.durable = Some(d);
        }
    }

    // ---- vars first in the report is irrelevant; the run order is fixed below ----
    let mut env_step = None;
    if let Some(vars) = &m.vars {
        let old: BTreeMap<String, String> = s.meta.get_env(svc.id).await?.into_iter().collect();
        let mut ch = Vec::new();
        for (k, v) in vars {
            match old.get(k) {
                None => ch.push(change("vars", "create", k, None, Some(json!(v)))),
                Some(o) if o != v => ch.push(change("vars", "update", k, Some(json!(o)), Some(json!(v)))),
                _ => {}
            }
        }
        for (k, o) in &old {
            if !vars.contains_key(k) {
                ch.push(change("vars", "delete", k, Some(json!(o)), None));
            }
        }
        if !ch.is_empty() {
            env_step = Some(Step {
                act: Act::Env(vars.clone()),
                changes: ch,
            });
        }
    }
    if let Some(step) = env_step {
        steps.push(step);
    }
    if !cfg_changes.is_empty() {
        steps.push(Step {
            act: Act::Config(Box::new(patch)),
            changes: cfg_changes,
        });
    }
    if m.compatibility_date.is_some() || m.compatibility_flags.is_some() {
        let old = s.assets.meta.service_compat(svc.id).await?;
        let new = ServiceCompat {
            date: m.compatibility_date.clone().or_else(|| old.date.clone()),
            flags: m.compatibility_flags.clone().unwrap_or_else(|| old.flags.clone()),
        };
        let mut ch = Vec::new();
        if new.date != old.date {
            ch.push(change(
                "compat",
                "update",
                "compatibility_date",
                Some(json!(old.date)),
                Some(json!(new.date)),
            ));
        }
        if new.flags != old.flags {
            ch.push(change(
                "compat",
                "update",
                "compatibility_flags",
                Some(json!(old.flags)),
                Some(json!(new.flags)),
            ));
        }
        if !ch.is_empty() {
            steps.push(Step {
                act: Act::Compat(new),
                changes: ch,
            });
        }
    }

    // ---- topics ----
    let ns = namespace(svc);
    let mut topics: BTreeSet<String> = BTreeSet::new();
    for t in m.topics.iter().flatten() {
        if s.streams.get_topic(&ns, &t.name).await.map_err(store_err)?.is_none() {
            steps.push(Step {
                act: Act::Topic(t.name.clone()),
                changes: vec![change("topic", "create", &t.name, None, None)],
            });
        }
        topics.insert(t.name.clone());
    }

    // ---- consumers (stream consumers of `events.consume`, marked in `managed_consumers`) ----
    if m.consumers.is_some() || b.prune {
        let want = m.consumers.clone().unwrap_or_default();
        let mut events = cur.events.clone();
        let mut ch = Vec::new();
        let (mut set, mut clear) = (Vec::new(), Vec::new());
        for (i, c) in want.iter().enumerate() {
            if !topics.contains(&c.topic) && s.streams.get_topic(&ns, &c.topic).await.map_err(store_err)?.is_none() {
                return Err(bad(
                    &format!("/manifest/consumers/{i}/topic"),
                    format!("topic `{}` does not exist", c.topic),
                ));
            }
            let mut sc = StreamConsumer::new(c.topic.clone());
            sc.group = c.group.clone();
            if let Some(n) = c.max_batch {
                sc.batch_size = n;
            }
            if let Some(n) = c.max_retries {
                sc.max_attempts =
                    u16::try_from(n).map_err(|_| bad(&format!("/manifest/consumers/{i}/max_retries"), "too large"))?;
            }
            sc.on_exhausted = if c.dlq { OnExhausted::Dlq } else { OnExhausted::Skip };
            let key = format!("{}/{}", c.topic, c.group);
            match events
                .consume
                .iter()
                .position(|e| e.topic == c.topic && e.group == c.group)
            {
                Some(p) if events.consume[p] == sc => {}
                Some(p) => {
                    ch.push(change(
                        "consumer",
                        "update",
                        &key,
                        serde_json::to_value(&events.consume[p]).ok(),
                        serde_json::to_value(&sc).ok(),
                    ));
                    events.consume[p] = sc;
                    set.push((c.topic.clone(), c.group.clone()));
                }
                None => {
                    ch.push(change("consumer", "create", &key, None, serde_json::to_value(&sc).ok()));
                    events.consume.push(sc);
                    set.push((c.topic.clone(), c.group.clone()));
                }
            }
        }
        if b.prune {
            let keep: BTreeSet<(&str, &str)> = want.iter().map(|c| (c.topic.as_str(), c.group.as_str())).collect();
            for (t, g) in s.assets.meta.managed_consumers(svc.id, MARK).await? {
                if !keep.contains(&(t.as_str(), g.as_str())) {
                    let before = events.consume.len();
                    events.consume.retain(|e| !(e.topic == t && e.group == g));
                    ch.push(change(
                        "consumer",
                        "delete",
                        format!("{t}/{g}"),
                        Some(json!({"topic": t, "group": g})),
                        None,
                    ));
                    let _ = before;
                    clear.push((t, g));
                }
            }
        }
        if !ch.is_empty() {
            steps.push(Step {
                act: Act::Events { events, set, clear },
                changes: ch,
            });
        }
    }

    // ---- schedules ----
    if m.schedules.is_some() || b.prune {
        let existing = s.meta.list_schedules(svc.id).await?;
        let managed: BTreeMap<String, ScheduleId> = s
            .assets
            .meta
            .schedules_managed_prefixed(svc.id, "apply:")
            .await?
            .into_iter()
            .map(|(id, mark)| (mark["apply:".len()..].to_string(), id))
            .collect();
        let mut keep = BTreeSet::new();
        for sc in m.schedules.iter().flatten() {
            keep.insert(sc.id.clone());
            let body = ScheduleBody {
                kind: sc.kind.clone(),
                every_seconds: sc.every_seconds,
                cron: sc.cron.clone(),
                timezone: sc.timezone.clone(),
                payload: Some(sc.payload.clone().filter(|p| !p.is_null()).unwrap_or_else(|| json!({}))),
                enabled: Some(sc.enabled),
            };
            let to = body_json(&body);
            match managed.get(&sc.id).and_then(|id| existing.iter().find(|e| e.id == *id)) {
                None => steps.push(Step {
                    act: Act::SchedCreate(sc.id.clone(), body),
                    changes: vec![change("schedule", "create", &sc.id, None, Some(to))],
                }),
                Some(cur) => {
                    let mut from = serde_json::to_value(&cur.kind).unwrap_or(Value::Null);
                    if let Value::Object(o) = &mut from {
                        o.insert("payload".into(), cur.payload.clone());
                        o.insert("enabled".into(), json!(cur.enabled));
                    }
                    let mut want = body_json(&body);
                    if let Value::Object(o) = &mut want {
                        o.retain(|_, v| !v.is_null());
                        if o.get("kind") == Some(&json!("cron")) {
                            o.entry("timezone").or_insert(json!("UTC"));
                            if let Some(c) = o.remove("cron") {
                                o.insert("cron".into(), c);
                            }
                        }
                    }
                    if from != want {
                        steps.push(Step {
                            act: Act::SchedPatch(cur.id, body),
                            changes: vec![change("schedule", "update", &sc.id, Some(from), Some(want))],
                        });
                    }
                }
            }
        }
        if b.prune {
            for (k, id) in &managed {
                if !keep.contains(k) {
                    steps.push(Step {
                        act: Act::SchedDelete(*id),
                        changes: vec![change("schedule", "delete", k, None, None)],
                    });
                }
            }
        }
    }

    // ---- domains ----
    if m.domains.is_some() || b.prune {
        let mut want: BTreeMap<String, Option<String>> = BTreeMap::new();
        for d in m.domains.iter().flatten() {
            let host = d.host.trim().trim_end_matches('.').to_ascii_lowercase();
            for r in &d.redirect_from {
                want.insert(r.trim().trim_end_matches('.').to_ascii_lowercase(), Some(host.clone()));
            }
            want.insert(host, None);
        }
        for (host, redirect_to) in &want {
            let have = s.meta.find_host(host).await?.filter(|h| h.service_id == svc.id);
            let same_redirect = match &have {
                Some(_) => s.assets.meta.host_project_fields(host).await?.and_then(|f| f.1) == *redirect_to,
                None => false,
            };
            if have.is_none() {
                steps.push(Step {
                    act: Act::HostClaim {
                        host: host.clone(),
                        redirect_to: redirect_to.clone(),
                    },
                    changes: vec![change(
                        "domain",
                        "create",
                        host,
                        None,
                        redirect_to.as_ref().map(|r| json!({"redirect_to": r})),
                    )],
                });
            } else if !same_redirect {
                steps.push(Step {
                    act: Act::HostClaim {
                        host: host.clone(),
                        redirect_to: redirect_to.clone(),
                    },
                    changes: vec![change(
                        "domain",
                        "update",
                        host,
                        None,
                        Some(json!({"redirect_to": redirect_to})),
                    )],
                });
            }
        }
        if b.prune {
            for host in s.assets.meta.hosts_managed(svc.id, MARK).await? {
                if !want.contains_key(&host) {
                    steps.push(Step {
                        act: Act::HostDelete(host.clone()),
                        changes: vec![change("domain", "delete", host, None, None)],
                    });
                }
            }
        }
    }

    // ---- activation ----
    if let Some(v) = b.activate_version {
        if s.meta.get_version(svc.id, VersionNo(v)).await?.is_none() {
            return Err(ApiError::new(
                "version_not_found",
                format!("version {v} does not exist"),
            ));
        }
        if svc.live_version != Some(VersionNo(v)) {
            steps.push(Step {
                act: Act::Activate(v),
                changes: vec![change(
                    "version",
                    "update",
                    "live",
                    svc.live_version.map(|n| json!(n.0)),
                    Some(json!(v)),
                )],
            });
        }
    }
    Ok(steps)
}

/// Run one step.
async fn run_step(s: &ApiState, a: &Auth, svc: &Service, act: &Act) -> Result<(), ApiError> {
    let id = svc.id.to_string();
    match act {
        Act::Config(p) => {
            crate::control::services_patch(
                State(s.clone()),
                a.clone(),
                Path(id),
                HeaderMap::new(),
                ApiJson((**p).clone()),
            )
            .await?;
        }
        Act::Compat(c) => s.assets.meta.set_service_compat(svc.id, c.clone()).await?,
        Act::Env(vars) => {
            s.meta.put_env(svc.id, vars.clone().into_iter().collect()).await?;
            s.node.notify(ControlEvent::SecretsChanged(svc.id));
        }
        Act::Topic(name) => {
            let ns = namespace(svc);
            let plan = s.plans.plan_for(svc.tenant_id);
            s.streams
                .create_topic(
                    &ns,
                    rt_store::stream::TopicSpec {
                        name: name.clone(),
                        partitions: 1,
                        retention_ms: u64::from(DEFAULT_RETENTION_HOURS) * HOUR_MS,
                        max_bytes: 0,
                    },
                    plan.max_topics,
                )
                .await
                .map_err(store_err)?;
        }
        Act::Events { events, set, clear } => {
            let mut body = empty_patch();
            body.events = Some(serde_json::to_value(events).map_err(|e| ApiError::invalid(e.to_string()))?);
            crate::control::services_patch(State(s.clone()), a.clone(), Path(id), HeaderMap::new(), ApiJson(body))
                .await?;
            for (t, g) in set {
                s.assets.meta.managed_consumer_set(svc.id, t, g, MARK).await?;
            }
            for (t, g) in clear {
                s.assets.meta.managed_consumer_clear(svc.id, t, g).await?;
            }
        }
        Act::SchedCreate(key, body) => {
            let before: BTreeSet<ScheduleId> = s.meta.list_schedules(svc.id).await?.into_iter().map(|x| x.id).collect();
            crate::control::schedules_create(
                State(s.clone()),
                a.clone(),
                Path(id),
                HeaderMap::new(),
                ApiJson(body.clone()),
            )
            .await?;
            let created = s
                .meta
                .list_schedules(svc.id)
                .await?
                .into_iter()
                .find(|x| !before.contains(&x.id))
                .ok_or_else(|| ApiError::new("internal", "created schedule not found"))?;
            s.assets
                .meta
                .schedule_set_managed_by(created.id, Some(format!("apply:{key}")))
                .await?;
        }
        Act::SchedPatch(sid, body) => {
            let _ = crate::control::schedules_patch(
                State(s.clone()),
                a.clone(),
                Path((id, sid.to_string())),
                ApiJson(body.clone()),
            )
            .await?;
        }
        Act::SchedDelete(sid) => {
            crate::control::schedules_delete(State(s.clone()), a.clone(), Path((id, sid.to_string()))).await?;
        }
        Act::HostClaim { host, redirect_to } => {
            claim_host(s, a, svc, host, redirect_to.clone(), Some(MARK)).await?;
        }
        Act::HostDelete(host) => {
            crate::control::hosts_delete(State(s.clone()), a.clone(), Path((id, host.clone()))).await?;
        }
        Act::Activate(v) => {
            crate::control::services_set_live(
                State(s.clone()),
                a.clone(),
                Path(id),
                ApiQuery(SetLiveQuery::default()),
                HeaderMap::new(),
                ApiJson(SetLiveBody {
                    version: *v,
                    close_sockets: false,
                    migrate: None,
                    dry_run: false,
                }),
            )
            .await?;
        }
    }
    Ok(())
}

fn body_json(b: &ScheduleBody) -> Value {
    json!({"kind": b.kind, "every_seconds": b.every_seconds, "cron": b.cron, "timezone": b.timezone,
           "payload": b.payload, "enabled": b.enabled})
}

fn empty_patch() -> PatchServiceBody {
    PatchServiceBody {
        name: None,
        profile: None,
        limits: None,
        scaling: None,
        access: None,
        triggers: None,
        ingress: None,
        egress: None,
        environment: None,
        project: None,
        call: None,
        wasm: None,
        deno: None,
        durable: None,
        ws: None,
        events: None,
        async_invoke: None,
    }
}

async fn domain_views(s: &ApiState, svc: &Service, domains: &[ApplyDomain]) -> Result<Vec<HostView>, ApiError> {
    let ttl = s.config.load().hosts.pending_ttl;
    let mut hosts = BTreeSet::new();
    for d in domains {
        hosts.insert(d.host.trim().trim_end_matches('.').to_ascii_lowercase());
        for r in &d.redirect_from {
            hosts.insert(r.trim().trim_end_matches('.').to_ascii_lowercase());
        }
    }
    let mut out = Vec::new();
    for h in hosts {
        if let Some(m) = s.meta.find_host(&h).await?.filter(|m| m.service_id == svc.id) {
            out.push(host_view_full(s, &m, ttl).await?);
        }
    }
    Ok(out)
}

#[utoipa::path(post, path = "/v1/services/{s}/apply", tag = "services", params(("s" = String, Path, description = "service id or name"), ApplyQuery),
    request_body = ApplyBody,
    responses((status = 200, body = ApplyResult), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope),
        (status = 409, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn apply(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
    ApiQuery(q): ApiQuery<ApplyQuery>,
    ApiJson(b): ApiJson<ApplyBody>,
) -> Result<Json<ApplyResult>, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    if b.activate_version.is_some() {
        a.require_scope(Scope::Deploy)?;
    }
    let svc = load_service(&s, &a, &id).await?;
    let dry_run = truthy(q.dry_run.as_deref());
    let steps = plan(&s, &svc, &b).await?;
    let domains = b.manifest.domains.clone().unwrap_or_default();
    if dry_run {
        return Ok(Json(ApplyResult {
            dry_run: true,
            changes: steps.into_iter().flat_map(|x| x.changes).collect(),
            domains: domain_views(&s, &svc, &domains).await?,
            activated: None,
            warnings: Vec::new(),
        }));
    }
    let mut applied: Vec<ApplyChange> = Vec::new();
    let mut activated = None;
    for step in &steps {
        if let Err(e) = run_step(&s, &a, &svc, &step.act).await {
            if applied.is_empty() {
                return Err(e);
            }
            let first = step.changes.first();
            return Err(ApiError::new("apply_partial", "apply stopped after some changes were made").with_details(json!({
                "applied": applied.iter().map(|c| json!({"kind": c.kind, "op": c.op, "key": c.key})).collect::<Vec<_>>(),
                "failed": {
                    "kind": first.map(|c| c.kind.as_str()),
                    "key": first.map(|c| c.key.as_str()),
                    "error": {"code": e.code, "message": e.message, "details": e.details},
                },
            })));
        }
        if let Act::Activate(v) = &step.act {
            activated = Some(*v);
        }
        applied.extend(step.changes.iter().cloned());
    }
    crate::control::refresh_routes(&s).await?;
    let warnings = Vec::new();
    Ok(Json(ApplyResult {
        dry_run: false,
        changes: applied,
        domains: domain_views(&s, &svc, &domains).await?,
        activated: activated.or_else(|| b.activate_version.filter(|v| svc.live_version == Some(VersionNo(*v)))),
        warnings,
    }))
}
