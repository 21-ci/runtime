//! Guarded outbound TCP for guest `connect()` (`cloudflare:sockets`, `std:sockets/tcp`;
//! SECURITY-CRITICAL, docs/design/project-config.md §10).
//!
//! [`TcpEgress::connect`] checks, in order:
//!
//! 1. node `egress.tcp_enabled` (`tcp_disabled`);
//! 2. the port is in node `egress.tcp_allowed_ports` ∩ [`EgressPolicy::tcp_ports`] (plan
//!    `egress_tcp_ports` ∩ service `egress.tcp_ports`), else `egress_port_denied`. The `fetch`
//!    rule `egress.denied_ports` does not apply here: the port must be opted in at every level;
//! 3. the host allow/deny lists (service + node), with the same matcher as `fetch`;
//! 4. one DNS lookup; every address must be public and not the node's own (a mixed answer is
//!    refused as a whole), and the socket connects to a validated address (no rebinding);
//! 5. the per-task socket cap (`tcp_too_many_sockets`) and the daily egress quota.
//!
//! An open [`GuardedTcp`] charges bytes in both directions to the task's [`EgressUsage`], is
//! closed after `egress.tcp_idle_timeout` without traffic and never outlives the task's wall
//! deadline. TLS (`secureTransport: "on"` or `startTls()`) uses webpki roots plus
//! `extra_root_pem`, SNI = the host name the guest passed.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rt_sec::{host_allowed, host_denied, EgressDenylist};
use rt_types::codes;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::rustls;

use crate::egress::{address_blocked, is_localhost_name, ConnectRewrite, EgressIo, Resolver, SystemResolver};
use crate::{EgressBudget, EgressPolicy, EgressUsage};

/// Largest chunk one [`GuardedTcp::read`] returns.
pub const MAX_TCP_READ: usize = 64 * 1024;

/// Stable guest-visible failures of `connect()` and of an open socket (`Error.code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TcpError {
    #[error("tcp_disabled")]
    Disabled,
    #[error("egress_port_denied")]
    PortDenied,
    #[error("egress_denied")]
    Denied,
    #[error("egress_dns")]
    Dns,
    #[error("egress_timeout")]
    Timeout,
    #[error("egress_quota")]
    Quota,
    #[error("tcp_too_many_sockets")]
    TooManySockets,
    #[error("tls_handshake_failed")]
    TlsHandshake,
    /// Read/write on a closed socket, a reset, or `startTls()` on a socket that cannot upgrade.
    #[error("socket_closed")]
    Closed,
}

impl TcpError {
    /// The `rt_types::codes` constant of this error.
    pub fn code(&self) -> &'static str {
        match self {
            TcpError::Disabled => codes::TCP_DISABLED,
            TcpError::PortDenied => codes::EGRESS_PORT_DENIED,
            TcpError::Denied => codes::EGRESS_DENIED,
            TcpError::Dns => codes::EGRESS_DNS,
            TcpError::Timeout => codes::EGRESS_TIMEOUT,
            TcpError::Quota => codes::EGRESS_QUOTA,
            TcpError::TooManySockets => codes::TCP_TOO_MANY_SOCKETS,
            TcpError::TlsHandshake => codes::TLS_HANDSHAKE_FAILED,
            TcpError::Closed => codes::SOCKET_CLOSED,
        }
    }
}

/// `secureTransport` of `connect()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpMode {
    /// `"off"`: plain TCP for the socket's lifetime.
    Plain,
    /// `"on"`: TLS from the first byte.
    Tls,
    /// `"starttls"`: plain until [`GuardedTcp::start_tls`].
    StartTls,
}

impl TcpMode {
    /// Parse the guest's `secureTransport` (`None` = `"off"`).
    pub fn parse(s: Option<&str>) -> Option<Self> {
        match s.unwrap_or("off") {
            "off" => Some(TcpMode::Plain),
            "on" => Some(TcpMode::Tls),
            "starttls" => Some(TcpMode::StartTls),
            _ => None,
        }
    }
}

/// Node settings of `connect()` (`[egress] tcp_*`, plus the guard's connect timeout, node host
/// denylist and extra CA).
#[derive(Clone, Debug)]
pub struct TcpEgressConfig {
    pub enabled: bool,
    /// Node `egress.tcp_allowed_ports`.
    pub allowed_ports: Vec<u16>,
    pub max_sockets_per_task: u32,
    pub idle_timeout: Duration,
    pub connect_timeout: Duration,
    /// Node `egress.denied_hosts`.
    pub denied_hosts: Vec<String>,
    /// One more trusted root certificate (PEM), as [`crate::EgressGuardConfig::extra_root_pem`].
    pub extra_root_pem: Option<Vec<u8>>,
}

impl Default for TcpEgressConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allowed_ports: Vec::new(),
            max_sockets_per_task: 4,
            idle_timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(10),
            denied_hosts: Vec::new(),
            extra_root_pem: None,
        }
    }
}

impl TcpEgressConfig {
    /// From `rt-config`'s `[egress]`, with the HTTP guard's connect timeout and extra CA.
    pub fn from_config(egress: &rt_config::EgressConfig, guard: &crate::EgressGuardConfig) -> Self {
        Self {
            enabled: egress.tcp_enabled,
            allowed_ports: egress.tcp_allowed_ports.clone(),
            max_sockets_per_task: egress.tcp_max_sockets_per_task,
            idle_timeout: egress.tcp_idle_timeout,
            connect_timeout: guard.connect_timeout,
            denied_hosts: egress.denied_hosts.clone(),
            extra_root_pem: guard.extra_root_pem.clone(),
        }
    }
}

/// The open-socket slots of one task (`tcp_max_sockets_per_task`). Every [`GuardedTcp`] holds
/// one until it is dropped.
#[derive(Clone, Debug)]
pub struct TcpSockets(Arc<Semaphore>);

impl TcpSockets {
    pub fn new(max: u32) -> Self {
        Self(Arc::new(Semaphore::new(max as usize)))
    }

    /// Sockets that may still be opened.
    pub fn available(&self) -> usize {
        self.0.available_permits()
    }
}

/// Node-wide `connect()` guard. Cheap to share (`Arc`).
pub struct TcpEgress {
    cfg: TcpEgressConfig,
    denylist: Arc<dyn EgressDenylist>,
    resolver: Arc<dyn Resolver>,
    rewrite: Option<ConnectRewrite>,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl TcpEgress {
    /// A guard over `cfg`. An `extra_root_pem` that does not parse leaves TLS with the webpki
    /// roots only (logged).
    pub fn new(cfg: TcpEgressConfig, denylist: Arc<dyn EgressDenylist>) -> Self {
        let tls = tls_config(cfg.extra_root_pem.as_deref());
        Self {
            cfg,
            denylist,
            resolver: Arc::new(SystemResolver),
            rewrite: None,
            tls,
        }
    }

    /// Use `resolver` instead of [`SystemResolver`].
    pub fn with_resolver(mut self, resolver: Arc<dyn Resolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// Install the [`ConnectRewrite`] test seam.
    pub fn with_connect_rewrite(mut self, rewrite: ConnectRewrite) -> Self {
        self.rewrite = Some(rewrite);
        self
    }

    /// Socket slots for one task.
    pub fn task_sockets(&self) -> TcpSockets {
        TcpSockets::new(self.cfg.max_sockets_per_task)
    }

    /// The ports `connect()` may reach under `policy`: node ∩ plan ∩ service.
    pub fn port_allowed(&self, policy: &EgressPolicy, port: u16) -> bool {
        port != 0 && self.cfg.allowed_ports.contains(&port) && policy.tcp_ports.contains(&port)
    }

    /// Validate and open a guest socket to `host:port` (module docs for the order of checks).
    pub async fn connect(
        &self,
        policy: &EgressPolicy,
        budget: &EgressBudget,
        sockets: &TcpSockets,
        host: &str,
        port: u16,
        mode: TcpMode,
    ) -> Result<GuardedTcp, TcpError> {
        if !self.cfg.enabled {
            return Err(TcpError::Disabled);
        }
        if !self.port_allowed(policy, port) {
            return Err(TcpError::PortDenied);
        }
        let host = host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .trim_end_matches('.');
        if host.is_empty() {
            return Err(TcpError::Denied);
        }
        let host = host.to_ascii_lowercase();
        if host_denied(&host, &policy.denied_hosts) || host_denied(&host, &self.cfg.denied_hosts) {
            return Err(TcpError::Denied);
        }
        if !policy.allowed_hosts.is_empty() {
            if !host_allowed(&host, &policy.allowed_hosts) {
                return Err(TcpError::Denied);
            }
        } else if policy.default_deny {
            return Err(TcpError::Denied);
        }
        if budget.usage.quota_left() == Some(0) {
            return Err(TcpError::Quota);
        }
        let permit = sockets
            .0
            .clone()
            .try_acquire_owned()
            .map_err(|_| TcpError::TooManySockets)?;
        let deadline = tokio::time::Instant::from_std(budget.deadline);
        let connect_by = deadline.min(tokio::time::Instant::now() + self.cfg.connect_timeout);

        let ips: Vec<IpAddr> = match host.parse::<IpAddr>() {
            Ok(ip) => vec![ip],
            Err(_) => {
                if is_localhost_name(&host) {
                    return Err(TcpError::Denied);
                }
                match tokio::time::timeout_at(connect_by, self.resolver.resolve(&host)).await {
                    Err(_) => return Err(TcpError::Timeout),
                    Ok(Ok(ips)) if !ips.is_empty() => ips,
                    Ok(_) => return Err(TcpError::Dns),
                }
            }
        };
        if ips.iter().any(|ip| address_blocked(*ip) || self.denylist.contains(*ip)) {
            tracing::warn!(host, port, "tcp egress: refused non-public or self-network address");
            return Err(TcpError::Denied);
        }

        // The validated addresses in order: the first one that answers.
        let mut last = TcpError::Closed;
        let mut tcp = None;
        for ip in &ips {
            let dial = self.rewrite.as_ref().map_or(*ip, |f| f(*ip));
            match tokio::time::timeout_at(connect_by, tokio::net::TcpStream::connect(SocketAddr::new(dial, port))).await
            {
                Ok(Ok(s)) => {
                    tcp = Some((s, *ip));
                    break;
                }
                Ok(Err(_)) => last = TcpError::Closed,
                Err(_) => {
                    last = TcpError::Timeout;
                    break;
                }
            }
        }
        let (tcp, remote_ip) = tcp.ok_or(last)?;
        let _ = tcp.set_nodelay(true);
        let local = tcp.local_addr().ok();
        let remote = SocketAddr::new(remote_ip, port);

        let io: Box<dyn EgressIo> = Box::new(tcp);
        let io = if mode == TcpMode::Tls {
            self.handshake(io, &host, connect_by).await?
        } else {
            io
        };
        let (r, w) = tokio::io::split(io);
        Ok(GuardedTcp {
            reader: Mutex::new(Some(r)),
            writer: Mutex::new(Some(w)),
            host,
            mode,
            tls: self.tls.clone(),
            usage: budget.usage.clone(),
            deadline,
            idle: self.cfg.idle_timeout,
            connect_timeout: self.cfg.connect_timeout,
            remote,
            local,
            secure: std::sync::atomic::AtomicBool::new(mode == TcpMode::Tls),
            _permit: permit,
        })
    }

    async fn handshake(
        &self,
        io: Box<dyn EgressIo>,
        host: &str,
        by: tokio::time::Instant,
    ) -> Result<Box<dyn EgressIo>, TcpError> {
        handshake(self.tls.clone(), io, host, by).await
    }
}

async fn handshake(
    tls: Option<Arc<rustls::ClientConfig>>,
    io: Box<dyn EgressIo>,
    host: &str,
    by: tokio::time::Instant,
) -> Result<Box<dyn EgressIo>, TcpError> {
    let cfg = tls.ok_or(TcpError::TlsHandshake)?;
    let name = rustls::pki_types::ServerName::try_from(host.to_string()).map_err(|_| TcpError::TlsHandshake)?;
    let stream = tokio::time::timeout_at(by, tokio_rustls::TlsConnector::from(cfg).connect(name, io))
        .await
        .map_err(|_| TcpError::Timeout)?
        .map_err(|_| TcpError::TlsHandshake)?;
    Ok(Box::new(stream))
}

/// The TLS client of guest sockets: webpki roots (+ the operator's extra CA), `ring` provider.
fn tls_config(extra_root_pem: Option<&[u8]>) -> Option<Arc<rustls::ClientConfig>> {
    use rustls::pki_types::pem::PemObject as _;
    let mut roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(pem) = extra_root_pem {
        for cert in rustls::pki_types::CertificateDer::pem_slice_iter(pem) {
            match cert.map(|c| roots.add(c)) {
                Ok(Ok(())) => {}
                _ => tracing::warn!("tcp egress: extra_root_pem has a certificate that does not parse"),
            }
        }
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .ok()
        .map(|b| Arc::new(b.with_root_certificates(roots).with_no_client_auth()))
}

/// An open guest socket. Reads and writes may run concurrently (`&self`); dropping it closes
/// the connection and frees the task's socket slot.
pub struct GuardedTcp {
    reader: Mutex<Option<ReadHalf<Box<dyn EgressIo>>>>,
    writer: Mutex<Option<WriteHalf<Box<dyn EgressIo>>>>,
    host: String,
    mode: TcpMode,
    tls: Option<Arc<rustls::ClientConfig>>,
    usage: Arc<EgressUsage>,
    deadline: tokio::time::Instant,
    idle: Duration,
    connect_timeout: Duration,
    remote: SocketAddr,
    local: Option<SocketAddr>,
    secure: std::sync::atomic::AtomicBool,
    _permit: OwnedSemaphorePermit,
}

impl std::fmt::Debug for GuardedTcp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GuardedTcp")
            .field("host", &self.host)
            .field("remote", &self.remote)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl GuardedTcp {
    /// The validated address the socket is connected to.
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local
    }

    /// TLS is on (from the start or after [`Self::start_tls`]).
    pub fn is_secure(&self) -> bool {
        self.secure.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn io_deadline(&self) -> tokio::time::Instant {
        self.deadline.min(tokio::time::Instant::now() + self.idle)
    }

    /// Up to `max` (≤ [`MAX_TCP_READ`]) bytes; empty = the peer closed its side. No data within
    /// the idle timeout fails with `egress_timeout`.
    pub async fn read(&self, max: usize) -> Result<Vec<u8>, TcpError> {
        let mut guard = self.reader.lock().await;
        let r = guard.as_mut().ok_or(TcpError::Closed)?;
        let mut buf = vec![0u8; max.clamp(1, MAX_TCP_READ)];
        let n = match tokio::time::timeout_at(self.io_deadline(), r.read(&mut buf)).await {
            Err(_) => return Err(TcpError::Timeout),
            Ok(Err(_)) => return Err(TcpError::Closed),
            Ok(Ok(n)) => n,
        };
        if n > 0 && !self.usage.consume(n as u64) {
            *guard = None;
            return Err(TcpError::Quota);
        }
        buf.truncate(n);
        Ok(buf)
    }

    /// Write all of `data`; its bytes count toward the egress quota.
    pub async fn write(&self, data: &[u8]) -> Result<(), TcpError> {
        let mut guard = self.writer.lock().await;
        let w = guard.as_mut().ok_or(TcpError::Closed)?;
        if !self.usage.consume(data.len() as u64) {
            *guard = None;
            return Err(TcpError::Quota);
        }
        let io = async {
            w.write_all(data).await?;
            w.flush().await
        };
        match tokio::time::timeout_at(self.io_deadline(), io).await {
            Err(_) => Err(TcpError::Timeout),
            Ok(Err(_)) => Err(TcpError::Closed),
            Ok(Ok(())) => Ok(()),
        }
    }

    /// Upgrade a `secureTransport: "starttls"` socket to TLS (SNI = the connect host name).
    /// Allowed once; a pending read must have finished. The socket is closed on failure.
    pub async fn start_tls(&self) -> Result<(), TcpError> {
        if self.mode != TcpMode::StartTls || self.is_secure() {
            return Err(TcpError::Closed);
        }
        let mut rg = self.reader.lock().await;
        let mut wg = self.writer.lock().await;
        let (r, w) = match (rg.take(), wg.take()) {
            (Some(r), Some(w)) => (r, w),
            _ => return Err(TcpError::Closed),
        };
        let io = r.unsplit(w);
        let by = self.deadline.min(tokio::time::Instant::now() + self.connect_timeout);
        let io = handshake(self.tls.clone(), io, &self.host, by).await?;
        let (r, w) = tokio::io::split(io);
        *rg = Some(r);
        *wg = Some(w);
        self.secure.store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Half-close: no more writes (`writable.close()`); reads continue.
    pub async fn shutdown_write(&self) -> Result<(), TcpError> {
        let mut guard = self.writer.lock().await;
        let w = guard.as_mut().ok_or(TcpError::Closed)?;
        let _ = tokio::time::timeout_at(self.io_deadline(), w.shutdown()).await;
        *guard = None;
        Ok(())
    }

    /// Close both directions. Idempotent; a read in progress finishes first.
    pub async fn close(&self) {
        if let Some(mut w) = self.writer.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_secs(1), w.shutdown()).await;
        }
        self.reader.lock().await.take();
    }
}

/// `deadline` as a std [`Instant`] (tests and executors that hold the task deadline).
pub fn deadline_after(d: Duration) -> Instant {
    Instant::now() + d
}
