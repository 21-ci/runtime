//! Metrics listener: `/metrics`, `/healthz`, `/readyz`.

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;

use crate::state::ApiState;

pub fn health_router(state: ApiState) -> Router {
    let m = state.metrics.clone();
    let router = Router::new()
        .route("/metrics", get(metrics))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state);
    crate::invoke::with_http_metrics(router, m, "metrics")
}

/// Prometheus text exposition.
async fn metrics(State(s): State<ApiState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        s.metrics.render(),
    )
}

/// Liveness: sysmon heartbeat within the last second (OBS-10).
async fn healthz(State(s): State<ApiState>) -> impl IntoResponse {
    if s.node.healthy() {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "sysmon heartbeat stale")
    }
}

/// Readiness: migrations applied, base snapshot loaded, not draining.
async fn readyz(State(s): State<ApiState>) -> impl IntoResponse {
    if s.node.ready() {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

/// `GET /v1/node/ready`: public readiness for load balancers. Not ready while the node is starting
/// or draining and, in a cluster, without quorum or while this node is not `up`.
#[utoipa::path(get, path = "/v1/node/ready", tag = "node", security(()), responses(
    (status = 200, description = "ready"), (status = 503, description = "not ready")))]
pub(crate) async fn node_ready(State(s): State<ApiState>) -> impl IntoResponse {
    if !s.node.ready() || s.node.draining() {
        return (StatusCode::SERVICE_UNAVAILABLE, "not ready");
    }
    let view = s.cluster.view().await;
    if view.mode == rt_types::cluster::ClusterMode::Cluster {
        let up = matches!(s.cluster.heartbeat().await, Ok(h) if h.state == rt_types::cluster::NodeState::Up);
        if !view.has_quorum || !up {
            return (StatusCode::SERVICE_UNAVAILABLE, "not ready");
        }
    }
    (StatusCode::OK, "ready")
}
