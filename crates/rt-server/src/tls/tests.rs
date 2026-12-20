//! The public listener's TLS front: HTTP-01 answers, the HTTPS redirect, protocol versions and a real
//! handshake through the accept loop.
use super::*;
use rt_tls::CertState;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn certified(host: &str) -> (rcgen::Certificate, rcgen::KeyPair, Arc<rustls::sign::CertifiedKey>) {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![host.into()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let parsed = rt_tls::parse_chain(&cert.pem(), &key.serialize_pem()).unwrap();
    (cert, key, parsed.key)
}

fn runtime(
    host: &str,
    redirect: bool,
    listen: &str,
    min: TlsMinVersion,
    acme: bool,
) -> (TlsRuntime, rcgen::Certificate) {
    let challenges = Challenges::new();
    let resolver = CertResolver::new(challenges.clone());
    let (cert, _key, ck) = certified(host);
    resolver.set(host, ck);
    let rt = TlsRuntime {
        resolver,
        challenges,
        manager: None,
        listen: listen.into(),
        http_redirect: redirect,
        min_version: min,
        acme_enabled: acme,
    };
    (rt, cert)
}

fn app() -> Router {
    Router::new().route("/x", get(|| async { "plain" }))
}

async fn send(router: &Router, host: Option<&str>, uri: &str) -> Response {
    let mut req = axum::http::Request::builder().uri(uri);
    if let Some(h) = host {
        req = req.header(header::HOST, h);
    }
    router
        .clone()
        .oneshot(req.body(axum::body::Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn certified_hosts_are_redirected_to_https_and_the_rest_pass_through() {
    let (tls, _) = runtime("app.example.com", true, "0.0.0.0:443", TlsMinVersion::Tls12, false);
    let front = public_front(app(), &tls);
    let r = send(&front, Some("app.example.com:80"), "/x?y=1").await;
    assert_eq!(r.status(), StatusCode::PERMANENT_REDIRECT);
    assert_eq!(r.headers()[header::LOCATION], "https://app.example.com/x?y=1");
    let other = send(&front, Some("other.example.com"), "/x").await;
    assert_eq!(other.status(), StatusCode::OK);
    let bracketed = send(&front, Some("[::1]:80"), "/x").await;
    assert_eq!(bracketed.status(), StatusCode::OK);
    let by_uri = send(&front, None, "http://app.example.com/x").await;
    assert_eq!(by_uri.status(), StatusCode::PERMANENT_REDIRECT);
    let no_host = send(&front, None, "/x").await;
    assert_eq!(no_host.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_non_default_https_port_is_kept_in_the_redirect_and_redirects_can_be_off() {
    let (tls, _) = runtime("app.example.com", true, "0.0.0.0:8443", TlsMinVersion::Tls13, false);
    let r = send(&public_front(app(), &tls), Some("app.example.com"), "/x").await;
    assert_eq!(r.headers()[header::LOCATION], "https://app.example.com:8443/x");
    let (off, _) = runtime("app.example.com", false, "not-a-port", TlsMinVersion::Tls13, false);
    let r = send(&public_front(app(), &off), Some("app.example.com"), "/x").await;
    assert_eq!(r.status(), StatusCode::OK);
}

#[tokio::test]
async fn http_01_tokens_are_answered_before_routing() {
    let (tls, _) = runtime("app.example.com", true, "0.0.0.0:443", TlsMinVersion::Tls12, false);
    tls.challenges.put_http("tok", "tok.thumb");
    let front = public_front(app(), &tls);
    let hit = send(&front, Some("app.example.com"), "/.well-known/acme-challenge/tok").await;
    assert_eq!(hit.status(), StatusCode::OK);
    assert_eq!(hit.headers()[header::CONTENT_TYPE], "application/octet-stream");
    let body = axum::body::to_bytes(hit.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"tok.thumb");
    let miss = send(&front, Some("app.example.com"), "/.well-known/acme-challenge/nope").await;
    assert_eq!(miss.status(), StatusCode::NOT_FOUND);
}

#[test]
fn custom_certificates_read_as_external_issued_and_acme_states_pass_through() {
    let custom = view(CertState {
        status: CUSTOM_STATUS.into(),
        not_after: Some(7),
        last_error: None,
    });
    assert_eq!(
        (custom.mode.as_str(), custom.status.as_str(), custom.not_after),
        ("external", "issued", Some(7))
    );
    let acme = view(CertState {
        status: "failed".into(),
        not_after: None,
        last_error: Some("boom".into()),
    });
    assert_eq!(
        (acme.mode.as_str(), acme.status.as_str(), acme.last_error.as_deref()),
        ("acme", "failed", Some("boom"))
    );
}

#[test]
fn the_server_config_offers_h2_and_acme_alpn_only_when_acme_is_on() {
    let (plain, _) = runtime("a.example.com", false, "0.0.0.0:443", TlsMinVersion::Tls13, false);
    assert_eq!(
        server_config(&plain).unwrap().alpn_protocols,
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    );
    let (acme, _) = runtime("a.example.com", false, "0.0.0.0:443", TlsMinVersion::Tls12, true);
    assert_eq!(
        server_config(&acme).unwrap().alpn_protocols.last().unwrap(),
        ACME_TLS_ALPN
    );
}

#[tokio::test]
async fn the_accept_loop_serves_https_by_sni_and_stops_on_shutdown() {
    let (tls, cert) = runtime("localhost", false, "127.0.0.1:0", TlsMinVersion::Tls13, false);
    let (tx, rx) = watch::channel(false);
    let mut servers = Vec::new();
    let limits = ServeLimits {
        grace: Duration::from_millis(200),
        ..ServeLimits::default()
    };
    let addr = bind_tls(&tls, app(), &limits, &rx, &mut servers).await.unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut conn = connector
        .connect(rustls::pki_types::ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    conn.write_all(b"GET /x HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    let _ = conn.read_to_end(&mut out).await;
    let text = String::from_utf8_lossy(&out);
    assert!(text.starts_with("HTTP/1.1 200"), "{text}");
    assert!(text.ends_with("plain"), "{text}");

    // A client that never speaks TLS does not stall the loop.
    let _idle = tokio::net::TcpStream::connect(addr).await.unwrap();
    tx.send(true).unwrap();
    for s in servers {
        tokio::time::timeout(Duration::from_secs(5), s)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
