//! `/v1/cluster*`: operator-only management of the node's cluster membership, the public
//! heartbeat for external load balancers, and the one-hop forwarding gates (docs/api.md, Cluster).
//!
//! The handlers validate before the [`ClusterControl`] facade is touched, map its
//! [`ClusterApiError`] to the documented status, audit every mutation and never log or audit a
//! join token. `rt-server` provides the real facade; [`PeerChannel`] marks requests that arrived
//! over the mTLS peer channel, the only ones whose `x-rt-hop` header is believed.

#[path = "cluster_hold.rs"]
pub mod hold;
#[path = "cluster_migration.rs"]
pub mod migration_api;

use std::net::IpAddr;
use std::sync::{Arc, LazyLock};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use dashmap::DashMap;
use rt_sec::Principal;
use rt_triggers::RouteResolver as _;
use rt_types::cluster::{
    valid_priority, valid_timing, ClusterSettingsUpdate, CreateClusterRequest, JoinClusterRequest, JoinTokenRequest,
    NodePatch, PromoteRequest, TransferRequest, HOP_HEADER, SERVED_BY_HEADER,
};
use rt_types::Listener;
use serde::Deserialize;
use serde_json::json;

use crate::auth::Auth;
use crate::control::audit;
use crate::error::{ApiError, ErrorBody, ErrorEnvelope};
use crate::extract::{ApiJson, ApiQuery};
use crate::state::{ApiState, ClusterApiError};

/// Request extension set by the peer server on requests that came over the mTLS peer channel.
/// Without it an `x-rt-hop` header is client input and is never believed.
#[derive(Clone, Copy, Debug)]
pub struct PeerChannel;

/// Default and maximum page of `GET /v1/cluster/events`.
const EVENTS_DEFAULT: u32 = 100;
const EVENTS_MAX: u32 = 500;
/// Longest accepted `host:port`, token and name.
const ADDR_MAX: usize = 260;
const TOKEN_MAX: usize = 4096;
const NAME_MAX: usize = 100;
const LABEL_MAX: usize = 64;
const TTL_MAX: u32 = 86_400;
/// Heartbeat requests per second and client IP.
const HEARTBEAT_RPS: u32 = 20;

/// A handler failure already rendered as a response.
pub(crate) struct Reply(Response);

impl IntoResponse for Reply {
    fn into_response(self) -> Response {
        self.0
    }
}

impl From<ApiError> for Reply {
    fn from(e: ApiError) -> Self {
        Reply(e.into_response())
    }
}

type R = Result<Response, Reply>;

fn envelope(status: StatusCode, code: &str, message: String, details: serde_json::Value) -> Response {
    let body = ErrorEnvelope {
        error: ErrorBody {
            code: code.to_string(),
            message,
            details,
        },
    };
    (status, Json(body)).into_response()
}

/// Every error is the status its code maps to; `not_leader` is always a `503` and names the
/// leader's node id (when known) in `details.leader_id`. It is never a redirect: the caller
/// decides where to retry.
fn cluster_error(s: &ApiState, e: ClusterApiError) -> Response {
    if e.code == "not_leader" {
        let details = match s.cluster.leader_id() {
            Some(id) => json!({ "leader_id": id }),
            None => json!({}),
        };
        return envelope(StatusCode::SERVICE_UNAVAILABLE, e.code, e.message, details);
    }
    let status = StatusCode::from_u16(e.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    envelope(status, e.code, e.message, json!({}))
}

fn invalid(msg: impl Into<String>) -> Reply {
    Reply(ApiError::invalid(msg).into_response())
}

fn no_store(mut r: Response) -> Response {
    r.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    r
}

/// `host`, `host:port`, `[v6]:port`: no scheme, path, userinfo, query or whitespace.
fn check_addr(field: &str, v: &str) -> Result<(), Reply> {
    let bad = v.is_empty()
        || v.len() > ADDR_MAX
        || v.contains("://")
        || v.chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '/' | '@' | '?' | '#' | '\\'));
    if bad {
        return Err(invalid(format!(
            "{field} must be an IP or DNS name with an optional :port"
        )));
    }
    Ok(())
}

fn check_label(field: &str, v: &Option<String>) -> Result<(), Reply> {
    match v {
        Some(s) if s.len() > LABEL_MAX || s.chars().any(char::is_control) => {
            Err(invalid(format!("{field} must be at most {LABEL_MAX} characters")))
        }
        _ => Ok(()),
    }
}

fn check_priority(p: Option<u8>) -> Result<(), Reply> {
    match p {
        Some(p) if !valid_priority(p) => Err(invalid("priority must be 0-100")),
        _ => Ok(()),
    }
}

fn check_node_id(id: &str) -> Result<(), Reply> {
    if id.is_empty() || id.len() > 128 || id.chars().any(|c| c.is_whitespace() || c.is_control() || c == '/') {
        return Err(invalid("invalid node id"));
    }
    Ok(())
}

/// The `/v1/cluster*` routes. Mutations a follower cannot apply go through [`control_gate`] first.
pub fn routes(state: &ApiState) -> Router<ApiState> {
    let leader_only = Router::new()
        .route("/v1/cluster/nodes/{id}", put(nodes_patch).delete(nodes_delete))
        .route("/v1/cluster/join-tokens", post(tokens_issue))
        .route("/v1/cluster/settings", put(settings_put))
        .route("/v1/cluster/leader/transfer", post(leader_transfer))
        .route_layer(axum::middleware::from_fn_with_state(state.clone(), control_gate));
    Router::new()
        .route("/v1/cluster", get(cluster_get).post(cluster_create))
        .route("/v1/cluster/join", post(cluster_join))
        .route("/v1/cluster/leave", post(cluster_leave))
        .route("/v1/cluster/nodes", get(nodes_list))
        .route("/v1/cluster/promote", post(cluster_promote))
        .route("/v1/cluster/events", get(events_list))
        .route("/v1/cluster/heartbeat", get(heartbeat))
        .route("/v1/cluster/ingress", get(ingress_get).put(ingress_put))
        .route("/v1/cluster/performance", get(performance_get))
        .route("/v1/services/{id}/performance", get(service_performance_get))
        .merge(leader_only)
        .merge(migration_api::routes(state))
}

// ---- forwarding ---------------------------------------------------------------------------------

/// Gate of the control mutations only the leader can apply: a follower proxies an operator's request
/// to the leader once, carrying its own `x-rt-hop`. A hop that did not come over the peer channel is
/// replaced when the caller is the operator and refused (`503 not_leader`) otherwise.
pub(crate) async fn control_gate(State(s): State<ApiState>, req: Request<Body>, next: Next) -> Response {
    gate(&s, req, next, true).await
}

/// Gate of every other control mutation (services, versions, tenants, keys, data, ...): the catalog
/// lives on the leader and a follower's copy is replaced by the leader's on the next pull, so a
/// follower must never apply one locally and acknowledge it. It proxies the request to the leader
/// once, for any principal (the leader authenticates it), and answers `503 not_leader` when it
/// cannot. Node-local (`/v1/node/*`) and `/v1/cluster*` routes are not gated here: the latter carry
/// their own [`control_gate`] where the leader must apply them.
fn data_service(path: &str) -> Option<rt_types::ServiceId> {
    let rest = path.strip_prefix("/v1/services/")?;
    let (service, resource) = rest.split_once('/')?;
    let resource = resource.split('/').next()?;
    matches!(
        resource,
        "data" | "queue" | "dlq" | "invocations" | "objects" | "sockets"
    )
    .then(|| service.parse().ok())
    .flatten()
}

pub(crate) async fn catalog_gate(State(s): State<ApiState>, mut req: Request<Body>, next: Next) -> Response {
    if let Some(service) = data_service(req.uri().path()) {
        req.extensions_mut().insert(service);
        return gate(&s, req, next, false).await;
    }
    let path = req.uri().path();
    let mutating = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    );
    if mutating {
        let service = path
            .strip_prefix("/v1/services/")
            .and_then(|rest| rest.split('/').next())
            .and_then(|id| id.parse().ok());
        let migration_route = path.contains("/migrations");
        if !migration_route && service.is_some() && s.cluster.migration_locked(service) {
            return cluster_error(
                &s,
                ClusterApiError::new(
                    409,
                    "migration_in_progress",
                    "service revisions are pinned during migration",
                ),
            );
        }
        if path == "/v1/cluster/settings" && s.cluster.migration_locked(None) {
            return cluster_error(
                &s,
                ClusterApiError::new(
                    409,
                    "migration_in_progress",
                    "cluster settings are pinned during migration",
                ),
            );
        }
    }
    if !mutating || path.starts_with("/v1/node/") || path == "/v1/cluster" || path.starts_with("/v1/cluster/") {
        return next.run(req).await;
    }
    gate(&s, req, next, false).await
}

/// Gate of the invoke ingress: a follower proxies stateful traffic to the leader once; the leader
/// stamps `x-rt-served-by`. A forged `x-rt-hop` from the public ingress is replaced.
pub(crate) async fn invoke_gate(State(s): State<Arc<ApiState>>, req: Request<Body>, next: Next) -> Response {
    gate(&s, req, next, false).await
}

async fn gate(s: &ApiState, req: Request<Body>, next: Next, control: bool) -> Response {
    let (mut parts, body) = req.into_parts();
    let from_peer = parts.extensions.get::<PeerChannel>().is_some();
    // A hop header is believed only over the peer channel; from anyone else it is client input.
    let forged = !from_peer && parts.headers.contains_key(HOP_HEADER);
    if forged {
        parts.headers.remove(HOP_HEADER);
    }
    let hopped = parts.headers.contains_key(HOP_HEADER);
    let service = if control {
        None
    } else if let Some(service) = parts.extensions.get::<rt_types::ServiceId>() {
        Some(*service)
    } else {
        let host = parts
            .headers
            .get(axum::http::header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| parts.uri.authority().map(|a| a.as_str()))
            .unwrap_or_default();
        parts.extensions.get::<Listener>().and_then(|listener| {
            s.routes
                .resolve(*listener, host, parts.uri.path())
                .map(|route| route.entry.service)
        })
    };
    if let Some(service) = service {
        parts.extensions.insert(service);
    }
    if service.map_or_else(
        || s.cluster.is_fenced_leader(),
        |service| s.cluster.owns_service(service),
    ) {
        let _admission = if let Some(service) = service {
            match s.cluster.admit_service(service).await {
                Ok(permit) => permit,
                Err(error) => {
                    // No execution started: after a committed flip a held admission may safely be
                    // passed to the new owner, even when a stale peer already hopped it here; the
                    // new owner stops it if it is not the owner either, so it cannot loop.
                    if !s.cluster.owns_service(service) {
                        if let Some(id) = s.cluster.node_id().and_then(|id| HeaderValue::from_str(&id).ok()) {
                            parts.headers.insert(HOP_HEADER, id);
                        }
                        return match s.cluster.forward(Request::from_parts(parts, body)).await {
                            Ok(response) => response,
                            Err(error) => cluster_error(s, error),
                        };
                    }
                    return cluster_error(s, error);
                }
            }
        } else {
            None
        };
        let mut resp = next.run(Request::from_parts(parts, body)).await;
        if let Some(id) = s.cluster.node_id() {
            if let Ok(v) = HeaderValue::from_str(&id) {
                resp.headers_mut().insert(SERVED_BY_HEADER, v);
            }
        }
        return resp;
    }
    // A request that already took its one hop and still lands on a non-leader (A -> B -> A) stops here.
    if hopped {
        return cluster_error(
            s,
            ClusterApiError::new(503, "not_leader", "this node is not the leader"),
        );
    }
    if control {
        crate::auth::seed_peer(&mut parts, s);
        let operator = matches!(s.auth.authenticate(&parts, Listener::Control), Ok(Principal::Operator));
        if !operator {
            if forged {
                return cluster_error(
                    s,
                    ClusterApiError::new(503, "not_leader", "this node is not the leader"),
                );
            }
            // The handler refuses a non-operator itself; only the operator's request is worth a hop.
            return next.run(Request::from_parts(parts, body)).await;
        }
    }
    let id = match s.cluster.node_id() {
        Some(id) => id,
        None => s.cluster.view().await.node_id,
    };
    let Ok(hop) = HeaderValue::from_str(&id) else {
        return cluster_error(
            s,
            ClusterApiError::new(503, "not_leader", "this node is not the leader"),
        );
    };
    parts.headers.insert(HOP_HEADER, hop);
    match s.cluster.forward(Request::from_parts(parts, body)).await {
        Ok(resp) => resp,
        Err(e) => cluster_error(s, e),
    }
}

// ---- handlers -----------------------------------------------------------------------------------

#[derive(Deserialize, serde::Serialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct IngressUpdate {
    pub node_id: String,
    pub enabled: bool,
    pub generation: u64,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct PerformanceHistory {
    pub at_ms: u64,
    pub reason: String,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct IngressTarget {
    pub name: String,
    pub applied_generation: u64,
    pub phase: String,
    pub error: Option<String>,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct IngressInstance {
    pub node_id: String,
    pub address: String,
    pub enabled: bool,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct IngressStatus {
    pub generation: u64,
    pub targets: Vec<IngressTarget>,
    pub instances: Vec<IngressInstance>,
    pub history: Vec<PerformanceHistory>,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct ServicePerformance {
    pub service_id: String,
    pub ready: u64,
    pub target: u64,
    pub queued: u64,
    pub running: u64,
    pub reason: String,
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct PerformanceStatus {
    pub pressure: String,
    pub services: Vec<ServicePerformance>,
    pub history: Vec<PerformanceHistory>,
}

#[utoipa::path(get, path = "/v1/cluster/ingress", tag = "cluster", responses(
    (status = 200, body = IngressStatus), (status = 403, body = ErrorEnvelope),
    (status = 503, description = "disabled", body = ErrorEnvelope)))]
pub(crate) async fn ingress_get(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    let view = s.cluster.ingress(None).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    Ok(no_store(Json(view).into_response()))
}

#[utoipa::path(put, path = "/v1/cluster/ingress", tag = "cluster", request_body = IngressUpdate, responses(
    (status = 200, body = IngressStatus), (status = 400, description = "invalid_instance", body = ErrorEnvelope),
    (status = 403, body = ErrorEnvelope), (status = 409, description = "stale_generation", body = ErrorEnvelope),
    (status = 503, description = "disabled or authority unavailable", body = ErrorEnvelope)))]
pub(crate) async fn ingress_put(State(s): State<ApiState>, a: Auth, ApiJson(update): ApiJson<IngressUpdate>) -> R {
    a.require_operator()?;
    if check_node_id(&update.node_id).is_err() {
        return Err(Reply(envelope(
            StatusCode::BAD_REQUEST,
            "invalid_instance",
            "invalid instance".into(),
            json!({}),
        )));
    }
    if !s.cluster.is_fenced_leader() {
        return Err(Reply(cluster_error(
            &s,
            ClusterApiError::new(503, "not_leader", "leader authority required"),
        )));
    }
    let data = serde_json::to_value(&update).map_err(|_| invalid("invalid instance"))?;
    let view = s
        .cluster
        .ingress(Some(data.clone()))
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.ingress.update", None, None, data);
    Ok(no_store(Json(view).into_response()))
}

#[utoipa::path(get, path = "/v1/cluster/performance", tag = "cluster", responses(
    (status = 200, body = PerformanceStatus), (status = 403, body = ErrorEnvelope)))]
pub(crate) async fn performance_get(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    Ok(no_store(Json(s.scheduler.performance_snapshot(None)).into_response()))
}

#[utoipa::path(get, path = "/v1/services/{id}/performance", tag = "services",
    params(("id" = String, Path, description = "Service id")), responses(
    (status = 200, body = PerformanceStatus), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn service_performance_get(
    State(s): State<ApiState>,
    a: Auth,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> R {
    a.require_scope(rt_types::Scope::ServicesRead)?;
    let service = crate::control::load_service(&s, &a, &id).await?;
    let mut snapshot = s.scheduler.performance_snapshot(Some(service.id));
    if !matches!(a.principal, Principal::Operator) {
        snapshot["pressure"] = json!("redacted");
    }
    Ok(no_store(Json(snapshot).into_response()))
}

#[utoipa::path(get, path = "/v1/cluster", tag = "cluster", responses(
    (status = 200, description = "`ClusterView`", body = Object), (status = 403, body = ErrorEnvelope)))]
pub(crate) async fn cluster_get(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    Ok(Json(s.cluster.view().await).into_response())
}

#[utoipa::path(post, path = "/v1/cluster", tag = "cluster", request_body = Object, responses(
    (status = 201, description = "`ClusterView`", body = Object),
    (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_already_member`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope),
    (status = 501, description = "`cluster_unavailable`", body = ErrorEnvelope)))]
pub(crate) async fn cluster_create(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<CreateClusterRequest>) -> R {
    a.require_operator()?;
    if b.name.trim().is_empty() || b.name.len() > NAME_MAX {
        return Err(invalid(format!("name must be 1-{NAME_MAX} characters")));
    }
    check_addr("advertise_addr", &b.advertise_addr)?;
    check_label("region", &b.region)?;
    check_label("zone", &b.zone)?;
    check_priority(b.priority)?;
    let data = json!({"name": b.name, "advertise_addr": b.advertise_addr, "priority": b.priority});
    let view = s.cluster.create(b).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.create", None, None, data);
    Ok((StatusCode::CREATED, Json(view)).into_response())
}

#[utoipa::path(post, path = "/v1/cluster/join", tag = "cluster", request_body = Object, responses(
    (status = 202, description = "`ClusterView` of the joining node", body = Object),
    (status = 400, description = "`join_token_invalid`, `join_token_expired`, `cluster_ca_mismatch`", body = ErrorEnvelope),
    (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_already_member`, `cluster_protocol_mismatch`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope),
    (status = 502, description = "`cluster_unreachable`", body = ErrorEnvelope),
    (status = 501, description = "`cluster_unavailable`", body = ErrorEnvelope)))]
pub(crate) async fn cluster_join(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<JoinClusterRequest>) -> R {
    a.require_operator()?;
    if b.token.is_empty() || b.token.len() > TOKEN_MAX {
        return Err(invalid("token is required"));
    }
    check_addr("advertise_addr", &b.advertise_addr)?;
    if let Some(addr) = &b.address {
        check_addr("address", addr)?;
    }
    check_label("region", &b.region)?;
    check_label("zone", &b.zone)?;
    check_priority(b.priority)?;
    // The token is a credential: only the addresses reach the audit trail.
    let data = json!({"address": b.address, "advertise_addr": b.advertise_addr, "priority": b.priority});
    let view = s.cluster.join(b).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.join", None, None, data);
    Ok((StatusCode::ACCEPTED, Json(view)).into_response())
}

#[utoipa::path(post, path = "/v1/cluster/leave", tag = "cluster", responses(
    (status = 204, description = "left the cluster"), (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 503, description = "`no_quorum`", body = ErrorEnvelope)))]
pub(crate) async fn cluster_leave(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    s.cluster.leave().await.map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.leave", None, None, json!({}));
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[utoipa::path(get, path = "/v1/cluster/nodes", tag = "cluster", responses(
    (status = 200, description = "`NodeView[]`", body = Vec<Object>), (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope)))]
pub(crate) async fn nodes_list(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    let nodes = s.cluster.nodes().await.map_err(|e| Reply(cluster_error(&s, e)))?;
    Ok(Json(nodes).into_response())
}

#[utoipa::path(put, path = "/v1/cluster/nodes/{id}", tag = "cluster", params(("id" = String, Path)),
    request_body = Object, responses(
    (status = 204, description = "updated"), (status = 403, body = ErrorEnvelope),
    (status = 404, description = "`node_not_found`", body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope), (status = 503, description = "`no_quorum`, `not_leader`", body = ErrorEnvelope)))]
pub(crate) async fn nodes_patch(
    State(s): State<ApiState>,
    a: Auth,
    axum::extract::Path(id): axum::extract::Path<String>,
    ApiJson(b): ApiJson<NodePatch>,
) -> R {
    a.require_operator()?;
    check_node_id(&id)?;
    check_priority(b.priority)?;
    if b.weight.is_some_and(|w| !valid_priority(w)) {
        return Err(invalid("weight must be 0-100"));
    }
    check_label("region", &b.region)?;
    check_label("zone", &b.zone)?;
    let data = json!({"node_id": id, "priority": b.priority, "weight": b.weight, "role": b.role, "drain": b.drain});
    s.cluster
        .patch_node(id, b)
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.node.update", None, None, data);
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[utoipa::path(delete, path = "/v1/cluster/nodes/{id}", tag = "cluster", params(("id" = String, Path)), responses(
    (status = 204, description = "removed"), (status = 403, body = ErrorEnvelope),
    (status = 404, description = "`node_not_found`", body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 503, description = "`no_quorum`, `not_leader`", body = ErrorEnvelope)))]
pub(crate) async fn nodes_delete(
    State(s): State<ApiState>,
    a: Auth,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> R {
    a.require_operator()?;
    check_node_id(&id)?;
    s.cluster
        .remove_node(id.clone())
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.node.remove", None, None, json!({"node_id": id}));
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[utoipa::path(post, path = "/v1/cluster/join-tokens", tag = "cluster", request_body = Object, responses(
    (status = 200, description = "`{token, expires_at}`; shown once, `Cache-Control: no-store`", body = Object),
    (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope), (status = 503, description = "`no_quorum`, `not_leader`", body = ErrorEnvelope)))]
pub(crate) async fn tokens_issue(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<JoinTokenRequest>) -> R {
    a.require_operator()?;
    if b.ttl_secs.is_some_and(|t| t == 0 || t > TTL_MAX) {
        return Err(invalid(format!("ttl_secs must be 1-{TTL_MAX}")));
    }
    let role = b.role;
    let out = s
        .cluster
        .issue_token(b)
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    // Role and expiry only: the token is a credential and never leaves the response.
    audit(
        &s,
        &a,
        "cluster.token.issue",
        None,
        None,
        json!({"role": role, "expires_at": out.expires_at}),
    );
    Ok(no_store(Json(out).into_response()))
}

#[utoipa::path(put, path = "/v1/cluster/settings", tag = "cluster", request_body(content = Object, description = "`ClusterSettingsUpdate`: any of expose_heartbeat, heartbeat_ms, election_timeout_ms, auto_failover, auto_failback; blob_store {endpoint, bucket, region, prefix, access_key_id, secret_access_key} sets the shared S3 blob backend (credentials are sealed by the leader and never returned); clear_blob_store: true unsets it (not combinable with blob_store). The response is `ClusterSettings` with blob_store credentials redacted."), responses(
    (status = 200, description = "`ClusterSettings`", body = Object), (status = 403, body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope), (status = 503, description = "`no_quorum`, `not_leader`", body = ErrorEnvelope)))]
pub(crate) async fn settings_put(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<ClusterSettingsUpdate>) -> R {
    a.require_operator()?;
    if b.heartbeat_ms.is_some() || b.election_timeout_ms.is_some() {
        let cur = s.cluster.view().await.settings;
        let hb = b.heartbeat_ms.unwrap_or(cur.heartbeat_ms);
        let el = b.election_timeout_ms.unwrap_or(cur.election_timeout_ms);
        if !valid_timing(hb, el) {
            return Err(invalid(
                "heartbeat_ms must be 100-10000 and election_timeout_ms 4x heartbeat_ms to 60000",
            ));
        }
    }
    let data = json!({
        "expose_heartbeat": b.expose_heartbeat, "heartbeat_ms": b.heartbeat_ms,
        "election_timeout_ms": b.election_timeout_ms, "auto_failover": b.auto_failover,
        "auto_failback": b.auto_failback,
        // Never the credentials: only whether the shared blob backend was set or cleared.
        "blob_store_set": b.blob_store.is_some(), "blob_store_cleared": b.clear_blob_store,
    });
    let out = s
        .cluster
        .put_settings(b)
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.settings.update", None, None, data);
    Ok(Json(out).into_response())
}

#[utoipa::path(post, path = "/v1/cluster/leader/transfer", tag = "cluster", request_body = Object, responses(
    (status = 204, description = "leadership moved"), (status = 403, body = ErrorEnvelope),
    (status = 404, description = "`node_not_found`", body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope), (status = 503, description = "`no_quorum`, `not_leader`", body = ErrorEnvelope)))]
pub(crate) async fn leader_transfer(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<TransferRequest>) -> R {
    a.require_operator()?;
    check_node_id(&b.node_id)?;
    let id = b.node_id.clone();
    s.cluster.transfer(b).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.leader.transfer", None, None, json!({"node_id": id}));
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[utoipa::path(post, path = "/v1/cluster/promote", tag = "cluster", request_body = Object, responses(
    (status = 204, description = "forced promotion (possible data loss)"), (status = 403, body = ErrorEnvelope),
    (status = 404, description = "`node_not_found`", body = ErrorEnvelope),
    (status = 409, description = "`cluster_not_enabled`", body = ErrorEnvelope),
    (status = 422, description = "`validation_failed`, `confirmation_mismatch` (`confirm` must be `PROMOTE <node_id>`)", body = ErrorEnvelope)))]
pub(crate) async fn cluster_promote(State(s): State<ApiState>, a: Auth, ApiJson(b): ApiJson<PromoteRequest>) -> R {
    a.require_operator()?;
    check_node_id(&b.node_id)?;
    if b.confirm != format!("PROMOTE {}", b.node_id) {
        return Err(Reply(envelope(
            StatusCode::UNPROCESSABLE_ENTITY,
            "confirmation_mismatch",
            format!("confirm must be `PROMOTE {}`", b.node_id),
            json!({}),
        )));
    }
    let id = b.node_id.clone();
    s.cluster.promote(b).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(&s, &a, "cluster.promote", None, None, json!({"node_id": id}));
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct EventsQuery {
    /// 1-500, default 100.
    limit: Option<u32>,
}

#[utoipa::path(get, path = "/v1/cluster/events", tag = "cluster", params(EventsQuery), responses(
    (status = 200, description = "`ClusterEvent[]`, newest first", body = Vec<Object>),
    (status = 403, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn events_list(State(s): State<ApiState>, a: Auth, ApiQuery(q): ApiQuery<EventsQuery>) -> R {
    a.require_operator()?;
    let limit = q.limit.unwrap_or(EVENTS_DEFAULT);
    if !(1..=EVENTS_MAX).contains(&limit) {
        return Err(invalid(format!("limit must be 1-{EVENTS_MAX}")));
    }
    let events = s.cluster.events(limit).await.map_err(|e| Reply(cluster_error(&s, e)))?;
    Ok(Json(events).into_response())
}

/// Requests per client IP in the current second (a bounded fixed window).
static HEARTBEAT_HITS: LazyLock<DashMap<IpAddr, (u64, u32)>> = LazyLock::new(DashMap::new);
/// Most client IPs tracked at once; beyond it new clients are refused until the sweep frees room.
const HEARTBEAT_MAX_CLIENTS: usize = 10_000;
static HEARTBEAT_SWEEPER: std::sync::Once = std::sync::Once::new();

/// Drops windows older than the newest one, off the request path.
fn start_heartbeat_sweeper() {
    HEARTBEAT_SWEEPER.call_once(|| {
        tokio::spawn(async {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let newest = HEARTBEAT_HITS.iter().map(|e| e.value().0).max().unwrap_or(0);
                HEARTBEAT_HITS.retain(|_, (sec, _)| sec.saturating_add(2) > newest);
            }
        });
    });
}

fn heartbeat_allowed(ip: IpAddr, now_secs: u64) -> bool {
    if HEARTBEAT_HITS.len() >= HEARTBEAT_MAX_CLIENTS && !HEARTBEAT_HITS.contains_key(&ip) {
        return false;
    }
    let mut e = HEARTBEAT_HITS.entry(ip).or_insert((now_secs, 0));
    if e.0 != now_secs {
        *e = (now_secs, 0);
    }
    e.1 += 1;
    e.1 <= HEARTBEAT_RPS
}

#[utoipa::path(get, path = "/v1/cluster/heartbeat", tag = "cluster", responses(
    (status = 200, description = "`{healthy, state}`; an operator also gets the full `HeartbeatView`: this node can serve traffic", body = Object),
    (status = 404, description = "`expose_heartbeat` is off", body = ErrorEnvelope),
    (status = 429, description = "`rate_limited` (also when the client address is unknown)", body = ErrorEnvelope),
    (status = 503, description = "same body: up, not draining and with quorum is not true", body = Object)))]
pub(crate) async fn heartbeat(State(s): State<ApiState>, req: Request<Body>) -> Response {
    let (mut parts, _) = req.into_parts();
    if !s.cluster.view().await.settings.expose_heartbeat {
        return ApiError::not_found().into_response();
    }
    crate::auth::seed_peer(&mut parts, &s);
    // The real client behind a trusted proxy, else the socket peer. No address: refuse (fail closed).
    let ip = parts
        .extensions
        .get::<rt_sec::ClientIp>()
        .map(|c| c.0)
        .or_else(|| parts.extensions.get::<IpAddr>().copied())
        .or_else(|| parts.extensions.get::<std::net::SocketAddr>().map(|a| a.ip()));
    start_heartbeat_sweeper();
    let allowed = ip.is_some_and(|ip| heartbeat_allowed(ip, s.clock.unix_ms().max(0) as u64 / 1000));
    if !allowed {
        let mut e = ApiError::new("rate_limited", "too many heartbeat requests");
        e.retry_after = Some(1);
        return no_store(e.into_response());
    }
    match s.cluster.heartbeat().await {
        Ok(hb) => {
            let status = if hb.healthy && !s.node.draining() {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            let operator = parts.headers.contains_key(header::AUTHORIZATION)
                && matches!(s.auth.authenticate(&parts, Listener::Control), Ok(Principal::Operator));
            let body = if operator {
                json!(hb)
            } else {
                json!({ "healthy": hb.healthy, "state": hb.state })
            };
            no_store((status, Json(body)).into_response())
        }
        Err(e) => no_store(cluster_error(&s, e)),
    }
}
