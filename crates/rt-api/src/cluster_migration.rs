//! Operator-only per-service migration API. Ownership mutations are quorum committed by rt-server.
use super::*;
use axum::extract::Path;
use rt_types::{migration::MigrationRequest, ServiceId};

pub enum MigrationAction {
    Create(MigrationRequest),
    List,
    Get(String),
    Abort(String),
    Rollback(String),
    Placements,
    Configure {
        standbys: Option<Vec<String>>,
        pinned: Option<bool>,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlacementUpdate {
    standbys: Option<Vec<String>>,
    pinned: Option<bool>,
}

pub(super) fn routes(state: &ApiState) -> Router<ApiState> {
    Router::new()
        .route(
            "/v1/services/{s}/cluster/migrations",
            get(migrations_list).post(migrations_create),
        )
        .route("/v1/services/{s}/cluster/migrations/{mid}", get(migrations_get))
        .route(
            "/v1/services/{s}/cluster/migrations/{mid}/abort",
            post(migrations_abort),
        )
        .route(
            "/v1/services/{s}/cluster/migrations/{mid}/rollback",
            post(migrations_rollback),
        )
        .route("/v1/services/{s}/placement", put(placement_put))
        .route("/v1/cluster/placements", get(placements_list))
        .route_layer(axum::middleware::from_fn_with_state(state.clone(), control_gate))
}
async fn call(s: &ApiState, service: Option<ServiceId>, action: MigrationAction) -> R {
    s.cluster
        .migration(service, action)
        .await
        .map(|v| Json(v).into_response())
        .map_err(|e| Reply(cluster_error(s, e)))
}
#[utoipa::path(post, path = "/v1/services/{s}/cluster/migrations", tag = "cluster", params(("s" = String, Path)),
    request_body(content = Object, description = "{to, drain_timeout_ms?, max_hold_ms?, max_lag_bytes?, include_queues?, handoff?, dry_run?}"),
    responses((status = 201, body = Object), (status = 202, description = "dry-run checks", body = Object),
        (status = 400, body = ErrorEnvelope), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope),
        (status = 409, body = ErrorEnvelope), (status = 412, body = ErrorEnvelope), (status = 423, body = ErrorEnvelope)))]
pub(crate) async fn migrations_create(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<MigrationRequest>,
) -> R {
    a.require_operator()?;
    let service = crate::control::sid(&id)?;
    if b.to.is_empty()
        || b.to.len() > NAME_MAX
        || b.opts.drain_timeout_ms == 0
        || b.opts.drain_timeout_ms > 60_000
        || b.opts.max_hold_ms == 0
        || b.opts.max_hold_ms > 10_000
        || b.opts.max_lag_bytes > 64 * 1024 * 1024
    {
        return Err(invalid("invalid migration target or timing bounds"));
    }
    let dry = b.opts.dry_run;
    let target = b.to.clone();
    let out = s
        .cluster
        .migration(Some(service), MigrationAction::Create(b))
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    if !dry {
        audit(
            &s,
            &a,
            "migration.started",
            None,
            Some(service),
            json!({"to":target,"migration":out.get("id")}),
        );
    }
    Ok((if dry { StatusCode::ACCEPTED } else { StatusCode::CREATED }, Json(out)).into_response())
}
#[utoipa::path(get, path = "/v1/services/{s}/cluster/migrations", tag = "cluster", params(("s" = String, Path)),
    responses((status = 200, body = Object), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn migrations_list(State(s): State<ApiState>, a: Auth, Path(id): Path<String>) -> R {
    a.require_operator()?;
    call(&s, Some(crate::control::sid(&id)?), MigrationAction::List).await
}
#[utoipa::path(get, path = "/v1/services/{s}/cluster/migrations/{mid}", tag = "cluster", params(("s" = String, Path), ("mid" = String, Path)),
    responses((status = 200, body = Object), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn migrations_get(State(s): State<ApiState>, a: Auth, Path((id, mid)): Path<(String, String)>) -> R {
    a.require_operator()?;
    call(&s, Some(crate::control::sid(&id)?), MigrationAction::Get(mid)).await
}
#[utoipa::path(post, path = "/v1/services/{s}/cluster/migrations/{mid}/abort", tag = "cluster", params(("s" = String, Path), ("mid" = String, Path)),
    responses((status = 200, body = Object), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope), (status = 409, body = ErrorEnvelope)))]
pub(crate) async fn migrations_abort(State(s): State<ApiState>, a: Auth, Path((id, mid)): Path<(String, String)>) -> R {
    a.require_operator()?;
    let service = crate::control::sid(&id)?;
    let out = call(&s, Some(service), MigrationAction::Abort(mid.clone())).await?;
    audit(
        &s,
        &a,
        "migration.aborted",
        None,
        Some(service),
        json!({"migration":mid}),
    );
    Ok(out)
}
#[utoipa::path(post, path = "/v1/services/{s}/cluster/migrations/{mid}/rollback", tag = "cluster", params(("s" = String, Path), ("mid" = String, Path)),
    responses((status = 201, body = Object), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope), (status = 409, body = ErrorEnvelope)))]
pub(crate) async fn migrations_rollback(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, mid)): Path<(String, String)>,
) -> R {
    a.require_operator()?;
    let service = crate::control::sid(&id)?;
    let out = s
        .cluster
        .migration(Some(service), MigrationAction::Rollback(mid.clone()))
        .await
        .map_err(|e| Reply(cluster_error(&s, e)))?;
    audit(
        &s,
        &a,
        "migration.rollback",
        None,
        Some(service),
        json!({"migration":mid}),
    );
    Ok((StatusCode::CREATED, Json(out)).into_response())
}
#[utoipa::path(get, path = "/v1/cluster/placements", tag = "cluster", responses((status = 200, body = Object), (status = 403, body = ErrorEnvelope)))]
pub(crate) async fn placements_list(State(s): State<ApiState>, a: Auth) -> R {
    a.require_operator()?;
    call(&s, None, MigrationAction::Placements).await
}
#[utoipa::path(put, path = "/v1/services/{s}/placement", tag = "cluster", params(("s" = String, Path)), request_body = Object,
    responses((status = 200, body = Object), (status = 403, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope),
        (status = 409, description = "Placement conflict or not_clustered on a standalone node", body = ErrorEnvelope)))]
pub(crate) async fn placement_put(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<PlacementUpdate>,
) -> R {
    a.require_operator()?;
    let service = crate::control::sid(&id)?;
    if b.standbys.as_ref().is_some_and(|v| v.len() > 100) {
        return Err(invalid("too many standbys"));
    }
    if s.cluster.view().await.mode == rt_types::cluster::ClusterMode::Single {
        return Err(Reply(envelope(
            StatusCode::CONFLICT,
            "not_clustered",
            "service placement requires a cluster".to_string(),
            json!({}),
        )));
    }
    let out = call(
        &s,
        Some(service),
        MigrationAction::Configure {
            standbys: b.standbys,
            pinned: b.pinned,
        },
    )
    .await?;
    audit(&s, &a, "placement.updated", None, Some(service), json!({}));
    Ok(out)
}
