//! Custom TLS certificate upload for a mapped host: `PUT/GET/DELETE /v1/services/{s}/hosts/{host}/certificate`.

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use utoipa::ToSchema;

use crate::auth::Auth;
use crate::control::{audit, load_service};
use crate::dto::TlsView;
use crate::error::{ApiError, ErrorEnvelope};
use crate::state::ApiState;
use rt_sec::Scope;
use rt_store::MetaStore;

/// An uploaded certificate for one host.
#[derive(Debug, Deserialize, ToSchema)]
pub struct CertificateBody {
    /// PEM certificate chain, leaf first. The leaf must name the host (exact or one-label `*.` SAN).
    pub certificate: String,
    /// PEM private key (PKCS#8, SEC1 or RSA). Stored encrypted with the node master key.
    pub private_key: String,
}

const MAX_PEM: usize = 64 * 1024;

fn norm(host: &str) -> String {
    host.trim().trim_end_matches('.').to_ascii_lowercase()
}

async fn mapped(s: &ApiState, a: &Auth, id: &str, host: &str) -> Result<rt_types::TenantId, ApiError> {
    let svc = load_service(s, a, id).await?;
    s.meta
        .find_host(host)
        .await?
        .filter(|h| h.service_id == svc.id && h.status == rt_types::HostStatus::Active)
        .ok_or_else(ApiError::not_found)?;
    Ok(svc.tenant_id)
}

/// Upload (or replace) the certificate served for an active host of the service. Expiry is in
/// the returned `not_after`; the node never orders or renews a certificate for such a host.
#[utoipa::path(put, path = "/v1/services/{s}/hosts/{host}/certificate", tag = "hosts",
    request_body = CertificateBody,
    params(("s" = String, Path, description = "service id"), ("host" = String, Path, description = "custom host")),
    responses((status = 200, body = TlsView), (status = 400, body = ErrorEnvelope), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn certificate_put(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, host)): Path<(String, String)>,
    Json(body): Json<CertificateBody>,
) -> Result<Json<TlsView>, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    let host = norm(&host);
    let tenant = mapped(&s, &a, &id, &host).await?;
    if body.certificate.len() > MAX_PEM || body.private_key.len() > MAX_PEM {
        return Err(ApiError::invalid("certificate or key is too large"));
    }
    let view = s
        .tls
        .put_custom(&host, tenant, &body.certificate, &body.private_key)
        .await
        .map_err(ApiError::invalid)?;
    audit(
        &s,
        &a,
        "host.certificate_uploaded",
        Some(tenant),
        None,
        json!({"host": host}),
    );
    Ok(Json(view))
}

/// The certificate state of the host (`mode` is `external` for an uploaded one).
#[utoipa::path(get, path = "/v1/services/{s}/hosts/{host}/certificate", tag = "hosts",
    params(("s" = String, Path, description = "service id"), ("host" = String, Path, description = "custom host")),
    responses((status = 200, body = TlsView), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn certificate_get(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, host)): Path<(String, String)>,
) -> Result<Json<TlsView>, ApiError> {
    a.require_scope(Scope::ServicesRead)?;
    let host = norm(&host);
    mapped(&s, &a, &id, &host).await?;
    s.tls.status(&host).map(Json).ok_or_else(ApiError::not_found)
}

/// Remove an uploaded certificate; the host then gets an automatic one on its next TLS connection.
#[utoipa::path(delete, path = "/v1/services/{s}/hosts/{host}/certificate", tag = "hosts",
    params(("s" = String, Path, description = "service id"), ("host" = String, Path, description = "custom host")),
    responses((status = 204), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn certificate_delete(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, host)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    let host = norm(&host);
    let tenant = mapped(&s, &a, &id, &host).await?;
    if !s.tls.delete_custom(&host).await.map_err(ApiError::invalid)? {
        return Err(ApiError::not_found());
    }
    audit(
        &s,
        &a,
        "host.certificate_removed",
        Some(tenant),
        None,
        json!({"host": host}),
    );
    Ok(StatusCode::NO_CONTENT)
}
