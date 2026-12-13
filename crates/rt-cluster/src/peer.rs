//! Peer channel: mTLS HTTP server and client under `/peer/v1/*`.
//!
//! Trust model: every member holds a leaf signed by the cluster CA. A peer request must present a client
//! certificate that chains to that CA, except `POST /peer/v1/join`, which a not-yet-member authenticates with
//! the one-time token secret over server-auth TLS. Servers always present `[leaf, CA]`; clients pin the CA by its
//! SHA-256 (the token carries it), so a joiner never trusts a certificate it was not told to expect.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwapOption;
use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt as _;
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer, X509Certificate};

use crate::identity::sha256_hex;
use crate::raft::{RaftTransport, RpcKind, TransportFuture};
use crate::ClusterError;

pub const JOIN_PATH: &str = "/peer/v1/join";
pub const HEARTBEAT_PATH: &str = "/peer/v1/heartbeat";
pub const LEAVE_PATH: &str = "/peer/v1/leave";
pub const RAFT_APPEND_PATH: &str = "/peer/v1/raft/append";
pub const RAFT_VOTE_PATH: &str = "/peer/v1/raft/vote";
pub const RAFT_SNAPSHOT_PATH: &str = "/peer/v1/raft/snapshot";
pub const RAFT_TRANSFER_PATH: &str = "/peer/v1/raft/transfer";
/// `/peer/v1/wal/{db}` (mounted by the store wiring through the `extra` router).
pub const WAL_PATH: &str = "/peer/v1/wal/{db}";
/// `/peer/v1/blob/{sha256}`.
pub const BLOB_PATH: &str = "/peer/v1/blob/{sha256}";
pub const FORWARD_PATH: &str = "/peer/v1/forward";

/// Marker inside the TLS error raised when no certificate in the server's chain matches the pinned CA.
const PIN_MISMATCH: &str = "cluster CA pin mismatch";
const MAX_BODY: usize = 128 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 512;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_GET_BYTES: u64 = 1 << 30;

fn internal(e: impl std::fmt::Display) -> ClusterError {
    ClusterError::Internal(e.to_string())
}

/// Generic unreachable error: the target and OS error stay in the debug log, never in the API answer (they would
/// turn a join address into a port-scan oracle).
fn unreachable(addr: &str, e: &reqwest::Error) -> ClusterError {
    tracing::debug!(%addr, error = %e, "peer unreachable");
    ClusterError::Unreachable("peer unreachable".to_string())
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Server TLS configuration slot; connections arriving while it is empty (node not yet a member) are dropped.
pub type TlsSlot = ArcSwapOption<ServerConfig>;

/// Per-request marker: the connection presented a client certificate that chains to the cluster CA.
#[derive(Debug, Clone, Copy)]
pub struct PeerAuth(pub bool);

/// Per-request marker: the `node-<id>.rt-cluster` SAN of the presented client certificate, if any.
#[derive(Debug, Clone)]
pub struct PeerSan(pub Option<String>);

/// Per-request marker: the remote socket IP of the connection.
#[derive(Debug, Clone, Copy)]
pub struct PeerAddr(pub std::net::IpAddr);

fn pem_der(pem: &str, label: &str) -> Result<Vec<u8>, ClusterError> {
    let (_, p) = x509_parser::pem::parse_x509_pem(pem.as_bytes()).map_err(internal)?;
    if p.label != label {
        return Err(ClusterError::Internal(format!("expected a {label} PEM block")));
    }
    Ok(p.contents)
}

/// SHA-256 (lowercase hex) of the DER of a PEM certificate.
pub fn cert_pem_sha256(pem: &str) -> Result<String, ClusterError> {
    Ok(sha256_hex(&pem_der(pem, "CERTIFICATE")?))
}

fn key_der(pem: &str) -> Result<PrivateKeyDer<'static>, ClusterError> {
    Ok(PrivatePkcs8KeyDer::from(pem_der(pem, "PRIVATE KEY")?).into())
}

fn leaf_san(der: &[u8]) -> Option<String> {
    let (_, cert) = X509Certificate::from_der(der).ok()?;
    let san = cert.subject_alternative_name().ok()??;
    san.value.general_names.iter().find_map(|g| match g {
        GeneralName::DNSName(d) if d.starts_with("node-") && d.ends_with(".rt-cluster") => Some((*d).to_string()),
        _ => None,
    })
}

/// Server-certificate verifier pinned to the cluster CA's SHA-256. The chain must contain a certificate with the
/// pinned hash; the leaf must verify against it. Hostnames carry no identity here (members are addressed by IP or
/// any DNS name), so the name checked is the leaf's own `node-<id>.rt-cluster` SAN.
#[derive(Debug)]
struct PinnedVerifier {
    pin: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let ca = intermediates
            .iter()
            .find(|c| sha256_hex(c.as_ref()) == self.pin)
            .ok_or_else(|| rustls::Error::General(PIN_MISMATCH.to_string()))?;
        let mut roots = RootCertStore::empty();
        roots.add(ca.clone())?;
        let san = leaf_san(end_entity.as_ref())
            .ok_or_else(|| rustls::Error::General("peer certificate has no node SAN".to_string()))?;
        let name = ServerName::try_from(san)
            .map_err(|_| rustls::Error::General("peer certificate SAN is not a DNS name".to_string()))?;
        let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), self.provider.clone())
            .build()
            .map_err(|e| rustls::Error::General(e.to_string()))?;
        inner.verify_server_cert(end_entity, &[], &name, ocsp, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

/// Server side: present `[leaf, CA]`, request (but do not require) a client certificate chaining to the CA.
pub fn server_config(ca_pem: &str, node_cert_pem: &str, node_key_pem: &str) -> Result<Arc<ServerConfig>, ClusterError> {
    let ca = CertificateDer::from(pem_der(ca_pem, "CERTIFICATE")?);
    let leaf = CertificateDer::from(pem_der(node_cert_pem, "CERTIFICATE")?);
    let mut roots = RootCertStore::empty();
    roots.add(ca.clone()).map_err(internal)?;
    let p = provider();
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), p.clone())
        .allow_unauthenticated()
        .build()
        .map_err(internal)?;
    let cfg = ServerConfig::builder_with_provider(p)
        .with_safe_default_protocol_versions()
        .map_err(internal)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![leaf, ca], key_der(node_key_pem)?)
        .map_err(internal)?;
    Ok(Arc::new(cfg))
}

// ---------------------------------------------------------------------------------------------
// wire errors

/// JSON error body of every non-2xx peer response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<u32>,
}

/// A [`ClusterError`] on its way out of a handler; `leader_addr` accompanies `NotLeader`.
#[derive(Debug)]
pub struct ApiError {
    pub error: ClusterError,
    pub leader_addr: Option<String>,
}

impl From<ClusterError> for ApiError {
    fn from(error: ClusterError) -> Self {
        Self {
            error,
            leader_addr: None,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.error {
            ClusterError::NotEnabled | ClusterError::AlreadyMember | ClusterError::Protocol(_) => StatusCode::CONFLICT,
            ClusterError::TokenMalformed | ClusterError::CaMismatch => StatusCode::BAD_REQUEST,
            ClusterError::TokenExpired | ClusterError::TokenRejected => StatusCode::FORBIDDEN,
            ClusterError::NotLeader { .. } => StatusCode::MISDIRECTED_REQUEST,
            ClusterError::NoQuorum | ClusterError::Unreachable(_) => StatusCode::SERVICE_UNAVAILABLE,
            ClusterError::UnknownNode(_) => StatusCode::NOT_FOUND,
            ClusterError::Invalid(_) | ClusterError::ConfirmMismatch => StatusCode::UNPROCESSABLE_ENTITY,
            ClusterError::Io(_) | ClusterError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = WireError {
            code: self.error.code().to_string(),
            message: match &self.error {
                // Internal details stay in the server log.
                ClusterError::Io(_) | ClusterError::Internal(_) => "internal error".to_string(),
                other => other.to_string(),
            },
            leader_id: match &self.error {
                ClusterError::NotLeader { leader } => leader.clone(),
                _ => None,
            },
            leader_addr: self.leader_addr,
            protocol: match &self.error {
                ClusterError::Protocol(v) => Some(*v),
                _ => None,
            },
        };
        (status, Json(body)).into_response()
    }
}

impl WireError {
    /// Rebuild the error a remote handler raised.
    pub fn into_error(self) -> ClusterError {
        match self.code.as_str() {
            "cluster_not_enabled" => ClusterError::NotEnabled,
            "cluster_already_member" => ClusterError::AlreadyMember,
            "join_token_malformed" => ClusterError::TokenMalformed,
            "join_token_expired" => ClusterError::TokenExpired,
            "join_token_rejected" => ClusterError::TokenRejected,
            "cluster_ca_mismatch" => ClusterError::CaMismatch,
            "not_leader" => ClusterError::NotLeader { leader: self.leader_id },
            "no_quorum" => ClusterError::NoQuorum,
            "node_not_found" => ClusterError::UnknownNode(self.message),
            "validation_failed" => ClusterError::Invalid(self.message),
            "confirmation_mismatch" => ClusterError::ConfirmMismatch,
            "cluster_protocol_mismatch" => ClusterError::Protocol(self.protocol.unwrap_or(0)),
            _ => ClusterError::Internal(self.message),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// client

/// HTTPS client for peer calls. Server certificates are pinned to the cluster CA; [`PeerClient::mutual`] also
/// presents this node's client certificate.
#[derive(Clone)]
pub struct PeerClient {
    http: Arc<arc_swap::ArcSwap<reqwest::Client>>,
    tls: Arc<arc_swap::ArcSwap<ClientConfig>>,
}

fn error_chain_mentions(e: &(dyn std::error::Error + 'static), needle: &str) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if err.to_string().contains(needle) {
            return true;
        }
        cur = err.source();
    }
    false
}

impl PeerClient {
    fn build(cfg: ClientConfig) -> Result<Self, ClusterError> {
        let tls = Arc::new(arc_swap::ArcSwap::from_pointee(cfg.clone()));
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(cfg)
            .https_only(true)
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(15))
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .map_err(internal)?;
        Ok(Self {
            http: Arc::new(arc_swap::ArcSwap::from_pointee(http)),
            tls,
        })
    }

    /// Current peer identity for streaming HTTP connections; follows certificate reloads.
    pub fn tls_config(&self) -> Arc<ClientConfig> {
        self.tls.load_full()
    }

    /// Replace the outbound identity for every clone, including raft transports.
    pub fn reload(&self, pin: &str, cert: &str, key: &str) -> Result<(), ClusterError> {
        let replacement = Self::mutual(pin, cert, key)?;
        self.http.store(replacement.http.load_full());
        self.tls.store(replacement.tls.load_full());
        Ok(())
    }

    fn base(pin: &str) -> Result<rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert>, ClusterError> {
        let p = provider();
        Ok(ClientConfig::builder_with_provider(p.clone())
            .with_safe_default_protocol_versions()
            .map_err(internal)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PinnedVerifier {
                pin: pin.to_string(),
                provider: p,
            })))
    }

    /// Server-auth only (join: the joiner has no certificate yet).
    pub fn pinned(ca_sha256: &str) -> Result<Self, ClusterError> {
        Self::build(Self::base(ca_sha256)?.with_no_client_auth())
    }

    /// Mutual TLS as a cluster member.
    pub fn mutual(ca_sha256: &str, node_cert_pem: &str, node_key_pem: &str) -> Result<Self, ClusterError> {
        let leaf = CertificateDer::from(pem_der(node_cert_pem, "CERTIFICATE")?);
        let cfg = Self::base(ca_sha256)?
            .with_client_auth_cert(vec![leaf], key_der(node_key_pem)?)
            .map_err(internal)?;
        Self::build(cfg)
    }

    fn url(addr: &str, path: &str) -> String {
        format!("https://{addr}{path}")
    }

    async fn send(&self, req: reqwest::RequestBuilder, addr: &str) -> Result<reqwest::Response, ClusterError> {
        let resp = req.send().await.map_err(|e| {
            if error_chain_mentions(&e, PIN_MISMATCH) {
                ClusterError::CaMismatch
            } else {
                unreachable(addr, &e)
            }
        })?;
        if resp.status().is_success() {
            return Ok(resp);
        }
        let status = resp.status();
        let body = resp.bytes().await.map_err(|e| unreachable(addr, &e))?;
        match serde_json::from_slice::<WireError>(&body) {
            Ok(w) => Err(w.into_error()),
            Err(_) => Err(ClusterError::Internal(format!(
                "peer answered with {status}: {}",
                String::from_utf8_lossy(&body[..body.len().min(1024)])
            ))),
        }
    }

    /// POST raw bytes (`content-type: application/json`) and return the response body.
    pub async fn post_bytes(
        &self,
        addr: &str,
        path: &str,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, ClusterError> {
        let req = self
            .http
            .load()
            .post(Self::url(addr, path))
            .header("content-type", "application/json")
            .timeout(timeout)
            .body(body);
        let resp = self.send(req, addr).await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| unreachable(addr, &e))
    }

    /// POST a JSON body; decode the JSON response. A `NotLeader` answer is returned as `NotLeader`.
    pub async fn post_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        addr: &str,
        path: &str,
        body: &Req,
    ) -> Result<Resp, ClusterError> {
        let bytes = serde_json::to_vec(body).map_err(internal)?;
        let out = self.post_bytes(addr, path, bytes, Duration::from_secs(15)).await?;
        serde_json::from_slice(&out).map_err(|e| {
            tracing::debug!(error = %e, "bad peer response");
            ClusterError::Internal("bad peer response".to_string())
        })
    }

    /// POST that also reports where a non-leader pointed us (`WireError.leader_addr`), for join redirects.
    pub async fn post_json_redirect<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        addr: &str,
        path: &str,
        body: &Req,
    ) -> Result<Resp, (ClusterError, Option<String>)> {
        let bytes = serde_json::to_vec(body).map_err(|e| (internal(e), None))?;
        let req = self
            .http
            .load()
            .post(Self::url(addr, path))
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(30))
            .body(bytes);
        let resp = req.send().await.map_err(|e| {
            let err = if error_chain_mentions(&e, PIN_MISMATCH) {
                ClusterError::CaMismatch
            } else {
                unreachable(addr, &e)
            };
            (err, None)
        })?;
        let status = resp.status();
        if status.is_success() {
            let b = resp.bytes().await.map_err(|e| (unreachable("peer", &e), None))?;
            return serde_json::from_slice(&b).map_err(|e| (internal(e), None));
        }
        match resp.json::<WireError>().await {
            Ok(w) => {
                let leader_addr = w.leader_addr.clone();
                Err((w.into_error(), leader_addr))
            }
            Err(_) => Err((
                {
                    tracing::debug!(%status, "peer answered without an error body");
                    ClusterError::Internal("peer answered with an error".to_string())
                },
                None,
            )),
        }
    }

    /// GET a body (blobs); refuses anything above 1 GiB.
    pub async fn get_bytes(&self, addr: &str, path: &str) -> Result<Vec<u8>, ClusterError> {
        let resp = self
            .send(
                self.http
                    .load()
                    .get(Self::url(addr, path))
                    .timeout(Duration::from_secs(300)),
                addr,
            )
            .await?;
        if resp.content_length().is_some_and(|n| n > MAX_GET_BYTES) {
            return Err(ClusterError::Invalid(format!(
                "response larger than {MAX_GET_BYTES} bytes"
            )));
        }
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| unreachable(addr, &e))
    }
}

/// Raft transport over the mTLS peer channel.
pub struct HttpTransport {
    client: PeerClient,
}

impl HttpTransport {
    pub fn new(client: PeerClient) -> Self {
        Self { client }
    }
}

impl RaftTransport for HttpTransport {
    fn call<'a>(&'a self, _node_id: &'a str, addr: &'a str, kind: RpcKind, body: Vec<u8>) -> TransportFuture<'a> {
        let timeout = if kind == RpcKind::Snapshot {
            Duration::from_secs(120)
        } else {
            Duration::from_secs(5)
        };
        Box::pin(async move { self.client.post_bytes(addr, kind.path(), body, timeout).await })
    }
}

// ---------------------------------------------------------------------------------------------
// server

/// mTLS listener serving an axum router under `/peer/v1/*`.
pub struct PeerServer {
    local_addr: SocketAddr,
    task: JoinHandle<()>,
}

/// 403 answer for a certificate that chains to the CA but is not allowed to call this route.
pub fn forbidden(message: &str) -> Response {
    let body = WireError {
        code: "internal".to_string(),
        message: message.to_string(),
        leader_id: None,
        leader_addr: None,
        protocol: None,
    };
    (StatusCode::FORBIDDEN, Json(body)).into_response()
}

async fn require_client_cert(req: Request, next: Next) -> Response {
    let authed = req.extensions().get::<PeerAuth>().is_some_and(|a| a.0);
    let is_join = req.method() == Method::POST && req.uri().path() == JOIN_PATH;
    if !authed && !is_join {
        let body = WireError {
            code: "internal".to_string(),
            message: "a cluster client certificate is required".to_string(),
            leader_id: None,
            leader_addr: None,
            protocol: None,
        };
        return (StatusCode::UNAUTHORIZED, Json(body)).into_response();
    }
    next.run(req).await
}

impl PeerServer {
    /// Bind `addr` and serve `router`. Every route except `POST /peer/v1/join` is refused without a client
    /// certificate chaining to the cluster CA. While `tls` is empty connections are closed.
    pub async fn bind(addr: SocketAddr, tls: Arc<TlsSlot>, router: Router) -> Result<Self, ClusterError> {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        let app = router
            .layer(axum::middleware::from_fn(require_client_cert))
            .layer(DefaultBodyLimit::max(MAX_BODY));
        let task = tokio::spawn(accept_loop(listener, tls, app));
        Ok(Self { local_addr, task })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

impl Drop for PeerServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn accept_loop(listener: TcpListener, tls: Arc<TlsSlot>, app: Router) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (stream, remote) = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "peer accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Some(cfg) = tls.load_full() else { continue };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            continue;
        };
        let app = app.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = stream.set_nodelay(true);
            let accepted = tokio::time::timeout(HANDSHAKE_TIMEOUT, TlsAcceptor::from(cfg).accept(stream)).await;
            let Ok(Ok(tls_stream)) = accepted else { return };
            let (authed, san) = match tls_stream.get_ref().1.peer_certificates().and_then(<[_]>::first) {
                Some(c) => (true, leaf_san(c.as_ref())),
                None => (false, None),
            };
            let svc = hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                let app = app.clone();
                let san = san.clone();
                async move {
                    req.extensions_mut().insert(PeerAuth(authed));
                    req.extensions_mut().insert(PeerSan(san));
                    req.extensions_mut().insert(PeerAddr(remote.ip()));
                    app.oneshot(req.map(Body::new)).await
                }
            });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(tls_stream), svc)
                .await;
        });
    }
}
