//! Guest `connect()` guard (docs/design/project-config.md §10).

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rt_host::{
    EgressBudget, EgressPolicy, EgressUsage, GuardedTcp, Resolver, TcpEgress, TcpEgressConfig, TcpError, TcpMode,
};
use rt_sec::SelfDenylist;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

struct Fixed(Vec<IpAddr>);

#[async_trait]
impl Resolver for Fixed {
    async fn resolve(&self, _host: &str) -> std::io::Result<Vec<IpAddr>> {
        Ok(self.0.clone())
    }
}

const PUBLIC: &str = "93.184.216.34";

fn guard(cfg: TcpEgressConfig, answer: &[&str], dial: Option<IpAddr>) -> TcpEgress {
    let ips = answer.iter().map(|a| a.parse().unwrap()).collect();
    let mut g =
        TcpEgress::new(cfg, Arc::new(SelfDenylist::new(Vec::new(), Vec::new()))).with_resolver(Arc::new(Fixed(ips)));
    if let Some(d) = dial {
        g = g.with_connect_rewrite(Arc::new(move |_| d));
    }
    g
}

fn cfg(ports: &[u16]) -> TcpEgressConfig {
    TcpEgressConfig {
        enabled: true,
        allowed_ports: ports.to_vec(),
        ..TcpEgressConfig::default()
    }
}

fn policy(ports: &[u16]) -> EgressPolicy {
    EgressPolicy {
        tcp_ports: ports.to_vec(),
        ..EgressPolicy::default()
    }
}

fn budget(quota: Option<u64>) -> EgressBudget {
    EgressBudget::shared(
        0,
        Arc::new(Semaphore::new(4)),
        EgressUsage::new(quota),
        Instant::now() + Duration::from_secs(10),
    )
}

async fn echo() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            tokio::spawn(async move {
                let mut b = [0u8; 1024];
                while let Ok(n) = s.read(&mut b).await {
                    if n == 0 || s.write_all(&b[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

async fn open(
    g: &TcpEgress,
    p: &EgressPolicy,
    b: &EgressBudget,
    host: &str,
    port: u16,
) -> Result<GuardedTcp, TcpError> {
    g.connect(p, b, &g.task_sockets(), host, port, TcpMode::Plain).await
}

#[tokio::test]
async fn round_trip_charges_bytes_both_ways() {
    let port = echo().await;
    let g = guard(cfg(&[port]), &[PUBLIC], Some("127.0.0.1".parse().unwrap()));
    let b = budget(None);
    let s = open(&g, &policy(&[port]), &b, "mail.example.com", port).await.unwrap();
    assert_eq!(s.remote_addr().ip().to_string(), PUBLIC);
    s.write(b"hello").await.unwrap();
    let mut got = Vec::new();
    while got.len() < 5 {
        got.extend(s.read(64).await.unwrap());
    }
    assert_eq!(got, b"hello");
    assert_eq!(b.usage.received(), 10);
}

#[tokio::test]
async fn port_must_be_opted_in_at_every_level() {
    let port = echo().await;
    let dial = Some("127.0.0.1".parse().unwrap());
    let b = budget(None);
    // node does not list it
    let g = guard(cfg(&[]), &[PUBLIC], dial);
    assert_eq!(
        open(&g, &policy(&[port]), &b, "a.example.com", port).await.unwrap_err(),
        TcpError::PortDenied
    );
    // plan/service do not
    let g = guard(cfg(&[port]), &[PUBLIC], dial);
    assert_eq!(
        open(&g, &policy(&[]), &b, "a.example.com", port).await.unwrap_err(),
        TcpError::PortDenied
    );
    // disabled node
    let g = guard(
        TcpEgressConfig {
            enabled: false,
            ..cfg(&[port])
        },
        &[PUBLIC],
        dial,
    );
    assert_eq!(
        open(&g, &policy(&[port]), &b, "a.example.com", port).await.unwrap_err(),
        TcpError::Disabled
    );
}

#[tokio::test]
async fn private_and_mixed_answers_are_refused() {
    let b = budget(None);
    for answer in [
        &["10.0.0.5"][..],
        &["127.0.0.1"],
        &["169.254.169.254"],
        &[PUBLIC, "192.168.1.1"],
        &["::1"],
    ] {
        let g = guard(cfg(&[465]), answer, None);
        assert_eq!(
            open(&g, &policy(&[465]), &b, "x.example.com", 465).await.unwrap_err(),
            TcpError::Denied,
            "{answer:?}"
        );
    }
    // literal private address and localhost names
    let g = guard(cfg(&[465]), &[PUBLIC], None);
    for host in ["127.0.0.1", "10.1.2.3", "localhost", "a.localhost", "[::1]"] {
        assert_eq!(
            open(&g, &policy(&[465]), &b, host, 465).await.unwrap_err(),
            TcpError::Denied,
            "{host}"
        );
    }
}

#[tokio::test]
async fn host_lists_apply() {
    let b = budget(None);
    let g = guard(cfg(&[465]), &[PUBLIC], None);
    let p = EgressPolicy {
        denied_hosts: vec!["bad.example.com".into()],
        ..policy(&[465])
    };
    assert_eq!(
        open(&g, &p, &b, "bad.example.com", 465).await.unwrap_err(),
        TcpError::Denied
    );
    let p = EgressPolicy {
        allowed_hosts: vec!["only.example.com".into()],
        ..policy(&[465])
    };
    assert_eq!(
        open(&g, &p, &b, "other.example.com", 465).await.unwrap_err(),
        TcpError::Denied
    );
    let p = EgressPolicy {
        default_deny: true,
        ..policy(&[465])
    };
    assert_eq!(
        open(&g, &p, &b, "other.example.com", 465).await.unwrap_err(),
        TcpError::Denied
    );
}

#[tokio::test]
async fn socket_cap_per_task_and_slot_release() {
    let port = echo().await;
    let g = guard(
        TcpEgressConfig {
            max_sockets_per_task: 1,
            ..cfg(&[port])
        },
        &[PUBLIC],
        Some("127.0.0.1".parse().unwrap()),
    );
    let (p, b, slots) = (policy(&[port]), budget(None), g.task_sockets());
    let first = g
        .connect(&p, &b, &slots, "a.example.com", port, TcpMode::Plain)
        .await
        .unwrap();
    let e = g
        .connect(&p, &b, &slots, "a.example.com", port, TcpMode::Plain)
        .await
        .unwrap_err();
    assert_eq!(e, TcpError::TooManySockets);
    drop(first);
    g.connect(&p, &b, &slots, "a.example.com", port, TcpMode::Plain)
        .await
        .unwrap();
}

#[tokio::test]
async fn byte_budget_ends_the_socket() {
    let port = echo().await;
    let g = guard(cfg(&[port]), &[PUBLIC], Some("127.0.0.1".parse().unwrap()));
    let b = budget(Some(8));
    let s = open(&g, &policy(&[port]), &b, "a.example.com", port).await.unwrap();
    s.write(b"12345").await.unwrap();
    assert_eq!(s.write(b"67890").await.unwrap_err(), TcpError::Quota);
    assert_eq!(s.write(b"x").await.unwrap_err(), TcpError::Closed);
    // an exhausted quota refuses new sockets
    let b0 = budget(Some(0));
    assert_eq!(
        open(&g, &policy(&[port]), &b0, "a.example.com", port)
            .await
            .unwrap_err(),
        TcpError::Quota
    );
}

#[tokio::test]
async fn idle_socket_times_out() {
    let port = echo().await;
    let g = guard(
        TcpEgressConfig {
            idle_timeout: Duration::from_millis(50),
            ..cfg(&[port])
        },
        &[PUBLIC],
        Some("127.0.0.1".parse().unwrap()),
    );
    let s = open(&g, &policy(&[port]), &budget(None), "a.example.com", port)
        .await
        .unwrap();
    assert_eq!(s.read(16).await.unwrap_err(), TcpError::Timeout);
}

#[tokio::test]
async fn start_tls_needs_a_starttls_socket() {
    let port = echo().await;
    let g = guard(cfg(&[port]), &[PUBLIC], Some("127.0.0.1".parse().unwrap()));
    let s = open(&g, &policy(&[port]), &budget(None), "a.example.com", port)
        .await
        .unwrap();
    assert_eq!(s.start_tls().await.unwrap_err(), TcpError::Closed);
}

#[tokio::test]
async fn tls_against_a_plain_peer_fails_the_handshake() {
    let port = echo().await;
    let g = guard(cfg(&[port]), &[PUBLIC], Some("127.0.0.1".parse().unwrap()));
    let r = g
        .connect(
            &policy(&[port]),
            &budget(None),
            &g.task_sockets(),
            "a.example.com",
            port,
            TcpMode::Tls,
        )
        .await;
    assert!(matches!(r, Err(TcpError::TlsHandshake | TcpError::Timeout)));
}
