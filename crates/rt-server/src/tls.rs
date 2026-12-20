//! TLS wiring (docs/design/project-config.md §7.2): the certificate manager, the HTTPS accept
//! loop with SNI, the HTTP-01 route and the `http_redirect` layer on the public listener, and
//! the `TlsStatus` view for the API. The ACME client itself lives in `rt-tls`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Path, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use rt_api::state::TlsStatus;
use rt_api::{dto::TlsView, ServeLimits};
use rt_config::{Config, TlsMinVersion};
use rt_sec::{PlanSource, SecretsBackend};
use rt_store::SqliteMetaStore;
use rt_tls::{AcmeManager, AcmeSettings, CertResolver, Challenges, HostPolicy, ACME_TLS_ALPN, CUSTOM_STATUS};
use rt_triggers::{RouteResolver, RouteTable};
use rt_types::{system_tenant, ChallengeSink, Listener, TenantId};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tower::ServiceExt;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest a first connection to a new host waits for its certificate order.
const ISSUE_TIMEOUT: Duration = Duration::from_secs(60);

/// Hosts that may get a certificate on demand: a service slug under `routing.base_domain`
/// (system tenant) or a verified custom host of a publicly reachable service (its tenant).
struct RoutePolicy(Arc<RouteTable>);

impl HostPolicy for RoutePolicy {
    fn allow(&self, host: &str) -> Option<TenantId> {
        let r = self.0.resolve(Listener::Public, host, "/")?;
        Some(match r.matched {
            rt_triggers::RouteMatch::BaseDomain => system_tenant(),
            rt_triggers::RouteMatch::CustomHost => r.entry.tenant,
            _ => return None,
        })
    }
    fn ready(&self) -> bool {
        !self.0.is_empty()
    }
}

/// Everything TLS-related the node holds. `None` from [`init`] when `[tls].enabled` is off.
pub struct TlsRuntime {
    pub resolver: Arc<CertResolver>,
    pub challenges: Arc<Challenges>,
    /// Present when `[acme].enabled`.
    pub manager: Option<Arc<AcmeManager>>,
    listen: String,
    http_redirect: bool,
    min_version: TlsMinVersion,
    acme_enabled: bool,
}

/// Build the resolver and (with `[acme].enabled`) the manager, and load stored certificates.
pub async fn init(
    cfg: &Config,
    meta: Arc<SqliteMetaStore>,
    secrets: Arc<dyn SecretsBackend>,
    plans: Arc<dyn PlanSource>,
    dns: Option<Arc<dyn ChallengeSink>>,
    routes: Arc<RouteTable>,
) -> Result<Option<TlsRuntime>, crate::wiring::ServerError> {
    if !cfg.tls.enabled {
        return Ok(None);
    }
    let challenges = Challenges::new();
    let resolver = CertResolver::new(challenges.clone());
    let manager = cfg.acme.enabled.then(|| {
        AcmeManager::new(
            AcmeSettings {
                acme: cfg.acme.clone(),
                base_domain: cfg.routing.base_domain.clone(),
            },
            meta,
            secrets,
            plans,
            resolver.clone(),
            challenges.clone(),
            dns,
        )
    });
    if let Some(m) = &manager {
        m.set_policy(Arc::new(RoutePolicy(routes)));
        m.load()
            .await
            .map_err(|e| crate::wiring::ServerError::Startup(format!("load certificates: {e}")))?;
    }
    Ok(Some(TlsRuntime {
        resolver,
        challenges,
        manager,
        listen: cfg.tls.listen.clone(),
        http_redirect: cfg.tls.http_redirect,
        min_version: cfg.tls.min_version,
        acme_enabled: cfg.acme.enabled,
    }))
}

/// `HostView.tls` source for the API: the manager's in-memory view of `tls_certs`.
pub struct TlsStatusView(pub Arc<AcmeManager>);

async fn acme_http(State(ch): State<Arc<Challenges>>, Path(token): Path<String>) -> Response {
    match ch.http_response(&token) {
        Some(body) => ([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[async_trait::async_trait]
impl TlsStatus for TlsStatusView {
    fn status(&self, host: &str) -> Option<TlsView> {
        let s = self.0.state(host)?;
        Some(view(s))
    }
    async fn put_custom(&self, host: &str, tenant: TenantId, cert: &str, key: &str) -> Result<TlsView, String> {
        self.0
            .put_custom(host, tenant, cert, key)
            .await
            .map(view)
            .map_err(|e| e.to_string())
    }
    async fn delete_custom(&self, host: &str) -> Result<bool, String> {
        self.0.remove_custom(host).await.map_err(|e| e.to_string())
    }
}

fn view(s: rt_tls::CertState) -> TlsView {
    let custom = s.status == CUSTOM_STATUS;
    TlsView {
        mode: if custom { "external" } else { "acme" }.into(),
        status: if custom { "issued".into() } else { s.status },
        not_after: s.not_after,
        last_error: s.last_error,
    }
}

#[derive(Clone)]
struct Redirect {
    resolver: Arc<CertResolver>,
    port: u16,
}

/// `308` to `https://` for hosts that have a certificate; everything else passes through.
async fn redirect(State(r): State<Redirect>, req: Request, next: Next) -> Response {
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or_else(|| req.uri().authority().map(|a| a.as_str()))
        .map(|h| {
            h.rsplit_once(':')
                .filter(|(_, p)| p.bytes().all(|b| b.is_ascii_digit()))
                .map_or(h, |(n, _)| n)
        });
    if let Some(name) = host {
        if !name.starts_with('[') && r.resolver.has(name) {
            let pq = req.uri().path_and_query().map_or("/", |p| p.as_str());
            let port = if r.port == 443 {
                String::new()
            } else {
                format!(":{}", r.port)
            };
            if let Ok(loc) = HeaderValue::from_str(&format!("https://{name}{port}{pq}")) {
                let mut resp = StatusCode::PERMANENT_REDIRECT.into_response();
                resp.headers_mut().insert(header::LOCATION, loc);
                return resp;
            }
        }
    }
    next.run(req).await
}

/// The public (plain) listener's router: `/.well-known/acme-challenge/{token}` is answered
/// before routing, then (with `http_redirect`) certified hosts are redirected to HTTPS.
pub fn public_front(router: Router, tls: &TlsRuntime) -> Router {
    let port = tls
        .listen
        .rsplit_once(':')
        .and_then(|(_, p)| p.parse::<u16>().ok())
        .unwrap_or(443);
    let inner = if tls.http_redirect {
        router.layer(from_fn_with_state(
            Redirect {
                resolver: tls.resolver.clone(),
                port,
            },
            redirect,
        ))
    } else {
        router
    };
    let acme: Router = Router::new()
        .route("/.well-known/acme-challenge/{token}", get(acme_http))
        .with_state(tls.challenges.clone());
    acme.fallback_service(inner)
}

fn server_config(tls: &TlsRuntime) -> Result<rustls::ServerConfig, crate::wiring::ServerError> {
    let versions: &[&'static rustls::SupportedProtocolVersion] = match tls.min_version {
        TlsMinVersion::Tls12 => &[&rustls::version::TLS13, &rustls::version::TLS12],
        TlsMinVersion::Tls13 => &[&rustls::version::TLS13],
    };
    let mut cfg = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_protocol_versions(versions)
        .map_err(|e| crate::wiring::ServerError::Startup(format!("tls versions: {e}")))?
        .with_no_client_auth()
        .with_cert_resolver(tls.resolver.clone());
    let mut alpn = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    if tls.acme_enabled {
        alpn.push(ACME_TLS_ALPN.to_vec());
    }
    cfg.alpn_protocols = alpn;
    Ok(cfg)
}

fn http_builder(limits: &ServeLimits) -> AutoBuilder<TokioExecutor> {
    let mut b = AutoBuilder::new(TokioExecutor::new());
    b.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_timeout)
        .max_buf_size(limits.max_header_bytes)
        .max_headers(limits.max_headers)
        .keep_alive(true);
    b.http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(limits.h2_max_streams)
        .keep_alive_interval(limits.idle_timeout)
        .keep_alive_timeout(limits.idle_timeout)
        .max_pending_accept_reset_streams(Some(20))
        .max_local_error_reset_streams(Some(1024));
    b
}

/// Bind `[tls].listen` and serve `router` over TLS (SNI through the resolver; ALPN `h2`,
/// `http/1.1`, and `acme-tls/1` which only validates and closes). Returns the bound address.
pub async fn bind_tls(
    tls: &TlsRuntime,
    router: Router,
    limits: &ServeLimits,
    shutdown_rx: &watch::Receiver<bool>,
    servers: &mut Vec<JoinHandle<std::io::Result<()>>>,
) -> Result<SocketAddr, crate::wiring::ServerError> {
    let config = Arc::new(server_config(tls)?);
    let manager = tls.manager.clone();
    let listener: TcpListener = rt_api::bind_tcp_listener(&tls.listen, limits.backlog)
        .await
        .map_err(|e| crate::wiring::ServerError::Startup(format!("bind {}: {e}", tls.listen)))?;
    let local = listener.local_addr()?;
    let (limits, mut rx) = (limits.clone(), shutdown_rx.clone());
    servers.push(tokio::spawn(async move {
        let graceful = GracefulShutdown::new();
        let b = http_builder(&limits);
        let stop = async move {
            let _ = rx.wait_for(|v| *v).await;
        };
        tokio::pin!(stop);
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(x) => x,
                        Err(e) => {
                            tracing::warn!(error = %e, "tls accept failed");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let _ = stream.set_nodelay(true);
                    let (config, manager, b, router) = (config.clone(), manager.clone(), b.clone(), router.clone());
                    let watcher = graceful.watcher();
                    tokio::spawn(async move {
                        let lazy = tokio_rustls::LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream);
                        let Ok(Ok(start)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, lazy).await else {
                            return;
                        };
                        // First connection to an allowed host without a certificate: order it now
                        // (validation handshakes and unknown names never trigger an order).
                        if let Some(m) = &manager {
                            let hello = start.client_hello();
                            let validation = hello.alpn().is_some_and(|mut a| a.any(|p| p == ACME_TLS_ALPN));
                            if let Some(name) = hello.server_name().filter(|_| !validation).map(str::to_string) {
                                let m = m.clone();
                                // Detached: a client that gives up must not abort the order.
                                let order = tokio::spawn(async move { m.ensure(&name).await });
                                let _ = tokio::time::timeout(ISSUE_TIMEOUT, order).await;
                            }
                        }
                        let Ok(Ok(conn)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, start.into_stream(config)).await else {
                            return;
                        };
                        if conn.get_ref().1.alpn_protocol() == Some(ACME_TLS_ALPN) {
                            return; // validation handshake done
                        }
                        let svc = TowerToHyperService::new(router.map_request(
                            move |mut req: axum::http::Request<Incoming>| {
                                req.extensions_mut().insert(ConnectInfo(peer));
                                req.map(axum::body::Body::new)
                            },
                        ));
                        let conn = b.serve_connection_with_upgrades(TokioIo::new(conn), svc).into_owned();
                        let _ = watcher.watch(conn).await;
                    });
                }
                _ = &mut stop => break,
            }
        }
        drop(listener);
        tokio::select! {
            _ = graceful.shutdown() => {}
            _ = tokio::time::sleep(limits.grace) => {}
        }
        Ok(())
    }));
    Ok(local)
}

#[cfg(test)]
mod tests;
