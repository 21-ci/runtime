//! `/v1/cluster*` and `/v1/node/ready` through the real control router, with a fake
//! [`ClusterControl`] that records what the handlers asked of it. The operator check, validation,
//! status mapping, token hygiene, public heartbeat and the one-hop forwarding rule are all the
//! handlers' job; the fake only answers.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use axum::response::Response;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use rt_sec::{AuthError, Authenticator, Principal};
use rt_types::cluster::{
    ClusterEvent, ClusterMode, ClusterSettings, ClusterSettingsUpdate, ClusterView, CreateClusterRequest, Epoch,
    HeartbeatView, JoinClusterRequest, JoinTokenRequest, JoinTokenResponse, NodePatch, NodeState, NodeView,
    PromoteRequest, TransferRequest, CLUSTER_PROTOCOL_VERSION, HOP_HEADER,
};
use rt_types::{KeyId, Listener, Scopes, TenantId};
use serde_json::{json, Value};
use tower::ServiceExt;

use crate::state::{ClusterApiError, ClusterControl};
use crate::test_support::{node, tenant, TestNode};

/// This node's id as the fake reports it.
const NODE: &str = "n-self";
/// Leader control address used by the not-leader redirect.
const LEADER_ADDR: &str = "10.0.0.9:7946";
/// A join token the fake issues; it must never reach the audit trail.
const TOKEN: &str = "rtc1.c2VjcmV0LW1hcmtlci1kbyBub3QgbG9n";

type Out<'a, T> = Pin<Box<dyn Future<Output = Result<T, ClusterApiError>> + Send + 'a>>;

fn done<'a, T: Send + 'a>(r: Result<T, ClusterApiError>) -> Out<'a, T> {
    Box::pin(std::future::ready(r))
}

fn fail_err(code: &'static str) -> ClusterApiError {
    let status = match code {
        "validation_failed" => 422,
        "cluster_not_enabled" | "cluster_already_member" => 409,
        "not_leader" | "no_quorum" => 503,
        "node_not_found" => 404,
        "stale_generation" => 409,
        "disabled" => 503,
        "invalid_instance" => 400,
        _ => 500,
    };
    ClusterApiError {
        status,
        code,
        message: code.to_string(),
    }
}

/// Records every mutation the handlers call and answers from atomics the test sets.
#[derive(Default)]
struct Fake {
    clustered: AtomicBool,
    leader: AtomicBool,
    quorum: AtomicBool,
    expose_heartbeat: AtomicBool,
    /// Code every mutation fails with (`None` = succeed).
    fail: Mutex<Option<&'static str>>,
    leader_addr: Mutex<Option<String>>,
    calls: Mutex<Vec<&'static str>>,
    /// `x-rt-hop` as seen by `forward`, one entry per forwarded request.
    hops: Mutex<Vec<Option<String>>>,
    event_limit: Mutex<Option<u32>>,
    service_owner: Mutex<Option<bool>>,
    service_hold: Mutex<Option<Arc<crate::cluster::hold::RequestHold>>>,
}

fn fake(clustered: bool, leader: bool, quorum: bool) -> Arc<Fake> {
    let f = Fake::default();
    f.clustered.store(clustered, Ordering::SeqCst);
    f.leader.store(leader, Ordering::SeqCst);
    f.quorum.store(quorum, Ordering::SeqCst);
    Arc::new(f)
}

#[tokio::test]
async fn ingress_rejects_client_addresses_and_generation_conflicts_are_preserved() {
    let f = fake(true, true, true);
    let n = with_cluster(f.clone()).await;
    let (status, _, _) = n
        .call(
            Method::PUT,
            "/v1/cluster/ingress",
            None,
            Some(json!({"node_id":"n-2","enabled":true,"generation":0,"address":"127.0.0.1"})),
        )
        .await;
    assert!(status.is_client_error(), "client cannot add arbitrary upstream URLs");
    assert!(f.calls().is_empty());
    *f.fail.lock() = Some("stale_generation");
    let (status, _, body) = n
        .call(
            Method::PUT,
            "/v1/cluster/ingress",
            None,
            Some(json!({"node_id":"n-2","enabled":true,"generation":0})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "stale_generation");
}

impl Fake {
    fn view(&self) -> ClusterView {
        let clustered = self.clustered.load(Ordering::SeqCst);
        let leader = self.leader.load(Ordering::SeqCst);
        ClusterView {
            mode: if clustered {
                ClusterMode::Cluster
            } else {
                ClusterMode::Single
            },
            cluster_id: clustered.then(|| "cl_test".to_string()),
            name: clustered.then(|| "test".to_string()),
            node_id: NODE.to_string(),
            leader_id: match (clustered, leader) {
                (false, _) => None,
                (true, true) => Some(NODE.to_string()),
                (true, false) => Some("n-leader".to_string()),
            },
            term: 3,
            epoch: Epoch(7),
            has_quorum: self.quorum.load(Ordering::SeqCst),
            voters: 3,
            warning: None,
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            settings: ClusterSettings {
                expose_heartbeat: self.expose_heartbeat.load(Ordering::SeqCst),
                ..Default::default()
            },
        }
    }

    fn record(&self, name: &'static str) -> Result<(), ClusterApiError> {
        self.calls.lock().push(name);
        match *self.fail.lock() {
            Some(code) => Err(fail_err(code)),
            None => Ok(()),
        }
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().clone()
    }
}

impl ClusterControl for Fake {
    fn ingress(&self, update: Option<Value>) -> Out<'_, Value> {
        if update.is_none() {
            return done(Err(fail_err("disabled")));
        }
        self.calls.lock().push("ingress");
        match *self.fail.lock() {
            Some(code) => done(Err(fail_err(code))),
            None => done(Ok(json!({"generation":1,"targets":[],"instances":[],"history":[]}))),
        }
    }
    fn owns_service(&self, _service: rt_types::ServiceId) -> bool {
        self.service_owner.lock().unwrap_or_else(|| self.is_leader())
    }

    fn admit_service(
        &self,
        _service: rt_types::ServiceId,
    ) -> Pin<Box<dyn Future<Output = Result<Option<crate::cluster::hold::AdmissionPermit>, ClusterApiError>> + Send + '_>>
    {
        let hold = self.service_hold.lock().clone();
        Box::pin(async move {
            match hold {
                Some(hold) => hold
                    .admit(0, std::time::Duration::from_millis(5))
                    .await
                    .map(Some)
                    .map_err(|_| ClusterApiError::new(503, "service_fenced", "held")),
                None => Ok(None),
            }
        })
    }

    fn view(&self) -> Pin<Box<dyn Future<Output = ClusterView> + Send + '_>> {
        Box::pin(std::future::ready(Fake::view(self)))
    }

    fn is_leader(&self) -> bool {
        self.leader.load(Ordering::SeqCst)
    }

    fn leader_addr(&self) -> Option<String> {
        self.leader_addr.lock().clone()
    }

    fn leader_id(&self) -> Option<String> {
        self.leader_addr.lock().as_ref().map(|_| "n-leader".to_string())
    }

    fn create(&self, _req: CreateClusterRequest) -> Out<'_, ClusterView> {
        done(self.record("create").map(|()| self.view()))
    }

    fn join(&self, _req: JoinClusterRequest) -> Out<'_, ClusterView> {
        done(self.record("join").map(|()| self.view()))
    }

    fn leave(&self) -> Out<'_, ()> {
        done(self.record("leave"))
    }

    fn nodes(&self) -> Out<'_, Vec<NodeView>> {
        done(self.record("nodes").map(|()| Vec::new()))
    }

    fn patch_node(&self, _id: String, _patch: NodePatch) -> Out<'_, ()> {
        done(self.record("patch_node"))
    }

    fn remove_node(&self, _id: String) -> Out<'_, ()> {
        done(self.record("remove_node"))
    }

    fn issue_token(&self, req: JoinTokenRequest) -> Out<'_, JoinTokenResponse> {
        let _ = req;
        done(self.record("issue_token").map(|()| JoinTokenResponse {
            token: TOKEN.to_string(),
            expires_at: 1_900_000_000,
        }))
    }

    fn put_settings(&self, _patch: ClusterSettingsUpdate) -> Out<'_, ClusterSettings> {
        done(self.record("put_settings").map(|()| ClusterSettings::default()))
    }

    fn transfer(&self, _req: TransferRequest) -> Out<'_, ()> {
        done(self.record("transfer"))
    }

    fn promote(&self, _req: PromoteRequest) -> Out<'_, ()> {
        done(self.record("promote"))
    }

    fn events(&self, limit: u32) -> Out<'_, Vec<ClusterEvent>> {
        *self.event_limit.lock() = Some(limit);
        done(self.record("events").map(|()| Vec::new()))
    }

    fn heartbeat(&self) -> Out<'_, HeartbeatView> {
        let quorum = self.quorum.load(Ordering::SeqCst);
        done(Ok(HeartbeatView {
            node_id: NODE.to_string(),
            healthy: quorum,
            is_leader: self.leader.load(Ordering::SeqCst),
            state: NodeState::Up,
            weight: 50,
        }))
    }

    fn forward(
        &self,
        req: Request<Body>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<Body>, ClusterApiError>> + Send + '_>> {
        let hop = req
            .headers()
            .get(HOP_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        self.hops.lock().push(hop);
        self.calls.lock().push("forward");
        if let Some(code) = *self.fail.lock() {
            return done(Err(fail_err(code)));
        }
        let resp = Response::builder()
            .status(StatusCode::OK)
            .body(Body::from(r#"{"forwarded":true}"#))
            .expect("response");
        done(Ok(resp))
    }
}

/// Every request is the tenant `t`'s key, never the operator.
struct TenantAuth(TenantId);

impl Authenticator for TenantAuth {
    fn authenticate(&self, _parts: &http::request::Parts, _listener: Listener) -> Result<Principal, AuthError> {
        Ok(Principal::Tenant {
            tenant: self.0,
            key: KeyId::new(),
            scopes: Scopes(Default::default()),
            project_ids: None,
            environments: None,
        })
    }
}

async fn with_cluster(f: Arc<Fake>) -> TestNode {
    let mut n = node().await;
    n.state.cluster = f;
    n
}

/// A request without credentials, for the routes that are public.
async fn anon(
    n: &TestNode,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let mut req = req.body(body).expect("request");
    req.extensions_mut().insert(axum::extract::ConnectInfo(
        "198.51.100.7:4000".parse::<std::net::SocketAddr>().expect("addr"),
    ));
    let resp = n.control().oneshot(req).await.expect("router");
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, headers, json)
}

fn create_body(priority: u8) -> Value {
    json!({"name": "acme", "advertise_addr": "10.0.0.1:7946", "priority": priority})
}

// ---- operator gate -----------------------------------------------------------------------------

#[tokio::test]
async fn non_operator_is_refused_on_every_cluster_route() {
    let f = fake(true, true, true);
    let mut n = with_cluster(f.clone()).await;
    let t = tenant(&n, "acme").await;
    n.state.auth = Arc::new(TenantAuth(t));

    let routes: Vec<(Method, &str, Option<Value>)> = vec![
        (Method::GET, "/v1/cluster", None),
        (Method::GET, "/v1/cluster/ingress", None),
        (
            Method::PUT,
            "/v1/cluster/ingress",
            Some(json!({"node_id":"n-2","enabled":true,"generation":0})),
        ),
        (Method::GET, "/v1/cluster/performance", None),
        (Method::POST, "/v1/cluster", Some(create_body(50))),
        (
            Method::POST,
            "/v1/cluster/join",
            Some(json!({"token": TOKEN, "advertise_addr": "10.0.0.2:7946"})),
        ),
        (Method::POST, "/v1/cluster/leave", None),
        (Method::GET, "/v1/cluster/nodes", None),
        (Method::PUT, "/v1/cluster/nodes/n-2", Some(json!({"priority": 10}))),
        (Method::DELETE, "/v1/cluster/nodes/n-2", None),
        (Method::POST, "/v1/cluster/join-tokens", Some(json!({"role": "voter"}))),
        (
            Method::PUT,
            "/v1/cluster/settings",
            Some(json!({"expose_heartbeat": true})),
        ),
        (
            Method::POST,
            "/v1/cluster/leader/transfer",
            Some(json!({"node_id": "n-2"})),
        ),
        (
            Method::POST,
            "/v1/cluster/promote",
            Some(json!({"node_id": "n-2", "confirm": "PROMOTE n-2"})),
        ),
        (Method::GET, "/v1/cluster/events?limit=5", None),
        (Method::GET, "/v1/cluster/placements", None),
        (Method::GET, "/v1/services/svc_test/cluster/migrations", None),
        (
            Method::POST,
            "/v1/services/svc_test/cluster/migrations",
            Some(json!({"to":"n-2"})),
        ),
        (Method::GET, "/v1/services/svc_test/cluster/migrations/mig-test", None),
        (
            Method::POST,
            "/v1/services/svc_test/cluster/migrations/mig-test/abort",
            None,
        ),
        (
            Method::POST,
            "/v1/services/svc_test/cluster/migrations/mig-test/rollback",
            None,
        ),
        (
            Method::PUT,
            "/v1/services/svc_test/placement",
            Some(json!({"pinned":true})),
        ),
    ];
    for (m, uri, body) in routes {
        let (s, _, b) = n.call(m.clone(), uri, None, body).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "{m} {uri}");
        assert_eq!(b["error"]["code"], "insufficient_scope", "{m} {uri}");
    }
    assert!(
        f.calls().is_empty(),
        "a refused request reached the cluster: {:?}",
        f.calls()
    );
}

// ---- reads and validation ----------------------------------------------------------------------

#[tokio::test]
async fn ingress_is_disabled_without_a_configured_adapter_and_performance_is_private() {
    let n = with_cluster(fake(false, false, false)).await;
    let (status, _, body) = n.call(Method::GET, "/v1/cluster/ingress", None, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "disabled");
    let (status, headers, body) = n.call(Method::GET, "/v1/cluster/performance", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["cache-control"], "no-store");
    assert!(body["services"].is_array());
    let (status, _, _) = anon(&n, Method::GET, "/v1/cluster/performance", &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn single_mode_view_reports_no_cluster() {
    let f = fake(false, false, false);
    let n = with_cluster(f).await;
    let (s, _, b) = n.call(Method::GET, "/v1/cluster", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["mode"], "single");
    assert!(b["leader_id"].is_null(), "single node has no leader: {b}");
}

#[tokio::test]
async fn create_rejects_priority_above_100_and_empty_advertise_before_the_cluster_is_touched() {
    let f = fake(false, false, false);
    let n = with_cluster(f.clone()).await;

    let (s, _, b) = n.call(Method::POST, "/v1/cluster", None, Some(create_body(101))).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(b["error"]["code"], "validation_failed");

    let (s, _, b) = n
        .call(
            Method::POST,
            "/v1/cluster",
            None,
            Some(json!({"name": "acme", "advertise_addr": "", "priority": 50})),
        )
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(b["error"]["code"], "validation_failed");

    assert!(
        f.calls().is_empty(),
        "invalid create reached the cluster: {:?}",
        f.calls()
    );

    let (s, _, _) = n.call(Method::POST, "/v1/cluster", None, Some(create_body(50))).await;
    assert!(
        s.is_success(),
        "a valid create must reach the cluster and succeed, got {s}"
    );
    assert_eq!(f.calls(), vec!["create"]);
}

#[tokio::test]
async fn settings_with_bad_timing_are_rejected_before_the_cluster_is_touched() {
    let f = fake(true, true, true);
    let n = with_cluster(f.clone()).await;

    // heartbeat below 100 ms, and election timeout below 4 x heartbeat
    for body in [
        json!({"heartbeat_ms": 50}),
        json!({"heartbeat_ms": 500, "election_timeout_ms": 1000}),
    ] {
        let (s, _, b) = n
            .call(Method::PUT, "/v1/cluster/settings", None, Some(body.clone()))
            .await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(b["error"]["code"], "validation_failed", "{body}");
    }
    assert!(
        f.calls().is_empty(),
        "invalid settings reached the cluster: {:?}",
        f.calls()
    );
}

#[tokio::test]
async fn events_limit_must_be_between_one_and_five_hundred() {
    let f = fake(true, true, true);
    let n = with_cluster(f.clone()).await;

    for limit in ["0", "501"] {
        let uri = format!("/v1/cluster/events?limit={limit}");
        let (s, _, b) = n.call(Method::GET, &uri, None, None).await;
        assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{uri}");
        assert_eq!(b["error"]["code"], "validation_failed", "{uri}");
    }
    assert!(
        f.calls().is_empty(),
        "out-of-range limit reached the cluster: {:?}",
        f.calls()
    );

    let (s, _, _) = n.call(Method::GET, "/v1/cluster/events?limit=500", None, None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(*f.event_limit.lock(), Some(500));
}

// ---- join ---------------------------------------------------------------------------------------

#[tokio::test]
async fn join_answers_202_and_rejects_an_empty_advertise_address() {
    let f = fake(false, false, false);
    let n = with_cluster(f.clone()).await;

    let (s, _, b) = n
        .call(
            Method::POST,
            "/v1/cluster/join",
            None,
            Some(json!({"token": TOKEN, "advertise_addr": ""})),
        )
        .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(b["error"]["code"], "validation_failed");
    assert!(f.calls().is_empty());

    let (s, _, _) = n
        .call(
            Method::POST,
            "/v1/cluster/join",
            None,
            Some(json!({"token": TOKEN, "advertise_addr": "10.0.0.2:7946", "priority": 40})),
        )
        .await;
    assert_eq!(s, StatusCode::ACCEPTED);
    assert_eq!(f.calls(), vec!["join"]);
}

// ---- tokens -------------------------------------------------------------------------------------

#[tokio::test]
async fn join_token_response_is_no_store_and_its_audit_entry_never_holds_the_token() {
    let f = fake(true, true, true);
    let n = with_cluster(f).await;

    let (s, headers, b) = n
        .call(
            Method::POST,
            "/v1/cluster/join-tokens",
            None,
            Some(json!({"role": "voter", "ttl_secs": 900})),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["token"], TOKEN, "the caller gets the token once");
    assert_eq!(
        headers.get("cache-control").map(|v| v.to_str().unwrap_or("")),
        Some("no-store")
    );

    let events = n.audit.0.lock();
    let issued: Vec<String> = events
        .iter()
        .map(|e| format!("{e:?}"))
        .filter(|s| s.contains("cluster.token.issue"))
        .collect();
    assert_eq!(issued.len(), 1, "exactly one cluster.token.issue audit entry");
    for ev in events.iter() {
        let dump = format!("{ev:?}");
        assert!(
            !dump.contains("c2VjcmV0LW1hcmtlci1kbyBub3QgbG9n"),
            "token secret leaked into audit: {dump}"
        );
        assert!(!dump.contains(TOKEN), "token leaked into audit: {dump}");
    }
}

#[tokio::test]
async fn blob_store_credentials_never_reach_the_response_or_the_audit_trail() {
    let f = fake(true, true, true);
    let n = with_cluster(f.clone()).await;
    let body = json!({"blob_store": {
        "endpoint": "http://minio:9000", "bucket": "b", "region": "us-east-1",
        "access_key_id": "AKID-MARKER-7f3", "secret_access_key": "SECRET-MARKER-9c1"
    }});
    let (s, _, b) = n.call(Method::PUT, "/v1/cluster/settings", None, Some(body)).await;
    assert_eq!(s, StatusCode::OK);
    assert!(f.calls().contains(&"put_settings"));
    let resp = b.to_string();
    assert!(!resp.contains("MARKER"), "credentials echoed: {resp}");
    for ev in n.audit.0.lock().iter() {
        let dump = format!("{ev:?}");
        assert!(!dump.contains("MARKER"), "credentials leaked into audit: {dump}");
    }
}

// ---- errors -------------------------------------------------------------------------------------

#[tokio::test]
async fn not_leader_with_a_known_leader_is_503_naming_the_leader_never_a_redirect() {
    let f = fake(true, true, true);
    *f.fail.lock() = Some("not_leader");
    *f.leader_addr.lock() = Some(LEADER_ADDR.to_string());
    let n = with_cluster(f).await;

    let (s, headers, b) = n
        .call(
            Method::POST,
            "/v1/cluster/leader/transfer",
            None,
            Some(json!({"node_id": "n-2"})),
        )
        .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert!(headers.get("location").is_none(), "never a redirect");
    assert_eq!(b["error"]["code"], "not_leader");
    assert_eq!(b["error"]["details"]["leader_id"], "n-leader");
}

#[tokio::test]
async fn not_leader_without_a_known_leader_is_503() {
    let f = fake(true, true, true);
    *f.fail.lock() = Some("not_leader");
    let n = with_cluster(f).await;

    let (s, headers, b) = n
        .call(
            Method::POST,
            "/v1/cluster/leader/transfer",
            None,
            Some(json!({"node_id": "n-2"})),
        )
        .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert!(headers.get("location").is_none(), "no leader known, so no redirect");
    assert!(b["error"]["details"].get("leader_id").is_none());
    assert_eq!(b["error"]["code"], "not_leader");
}

#[tokio::test]
async fn mutation_without_quorum_is_503_no_quorum() {
    let f = fake(true, true, false);
    *f.fail.lock() = Some("no_quorum");
    let n = with_cluster(f).await;

    let (s, _, b) = n.call(Method::DELETE, "/v1/cluster/nodes/n-2", None, None).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(b["error"]["code"], "no_quorum");
}

// ---- public heartbeat ---------------------------------------------------------------------------

#[tokio::test]
async fn heartbeat_is_404_until_the_settings_expose_it() {
    let f = fake(true, false, true);
    let n = with_cluster(f).await;
    let (s, _, _) = anon(&n, Method::GET, "/v1/cluster/heartbeat", &[], None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn exposed_heartbeat_needs_no_auth_and_is_no_store() {
    let f = fake(true, false, true);
    f.expose_heartbeat.store(true, Ordering::SeqCst);
    let n = with_cluster(f).await;
    let (s, headers, b) = anon(&n, Method::GET, "/v1/cluster/heartbeat", &[], None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["healthy"], true);
    assert_eq!(b["state"], "up");
    assert!(
        b.get("node_id").is_none() && b.get("is_leader").is_none() && b.get("weight").is_none(),
        "anonymous body is {{healthy, state}} only: {b}"
    );
    assert_eq!(
        headers.get("cache-control").map(|v| v.to_str().unwrap_or("")),
        Some("no-store")
    );
}

#[tokio::test]
async fn exposed_heartbeat_without_quorum_is_503_with_the_same_body() {
    let f = fake(true, false, false);
    f.expose_heartbeat.store(true, Ordering::SeqCst);
    let n = with_cluster(f).await;
    let (s, _, b) = anon(&n, Method::GET, "/v1/cluster/heartbeat", &[], None).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert!(b.get("node_id").is_none());
    assert_eq!(b["healthy"], false);
}

#[tokio::test]
async fn operator_heartbeat_keeps_the_full_view() {
    let f = fake(true, false, true);
    f.expose_heartbeat.store(true, Ordering::SeqCst);
    let n = with_cluster(f).await;
    let (s, _, b) = anon(
        &n,
        Method::GET,
        "/v1/cluster/heartbeat",
        &[("authorization", &format!("Bearer {}", crate::test_support::ROOT))],
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["node_id"], NODE);
    assert_eq!(b["healthy"], true);
}

#[tokio::test]
async fn heartbeat_without_a_resolvable_client_address_is_refused() {
    let f = fake(true, false, true);
    f.expose_heartbeat.store(true, Ordering::SeqCst);
    let n = with_cluster(f).await;
    let req = Request::builder()
        .uri("/v1/cluster/heartbeat")
        .body(Body::empty())
        .expect("request");
    let resp = n.control().oneshot(req).await.expect("router");
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
}

// ---- forwarding ---------------------------------------------------------------------------------

#[tokio::test]
async fn follower_proxies_a_mutation_once_with_its_own_hop_header() {
    let f = fake(true, false, true);
    let n = with_cluster(f.clone()).await;

    let (s, _, b) = n
        .call(
            Method::POST,
            "/v1/cluster/join-tokens",
            None,
            Some(json!({"role": "voter"})),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["forwarded"], true, "the leader's answer is returned to the caller");
    assert_eq!(*f.hops.lock(), vec![Some(NODE.to_string())]);
    assert!(
        f.calls().iter().all(|c| *c != "issue_token"),
        "a follower must not mint tokens itself"
    );
}

/// Regression (OCI bench): a follower applied `POST /v1/services` and the version upload to its own
/// catalog, answered 2xx, and the leader's next catalog pull erased them. Catalog writes from any
/// principal go to the leader; an unreachable leader is a loud 503, never a local write.
#[tokio::test]
async fn follower_forwards_catalog_writes_and_never_applies_them_locally() {
    let f = fake(true, true, true);
    let mut n = with_cluster(f.clone()).await;
    let t = tenant(&n, "acme").await;
    f.leader.store(false, Ordering::SeqCst);
    let root = std::mem::replace(&mut n.state.auth, Arc::new(TenantAuth(t)));

    let (s, _, b) = n
        .call(
            Method::POST,
            "/v1/services",
            Some(t),
            Some(json!({"slug": "web", "runtime": "deno"})),
        )
        .await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert_eq!(b["forwarded"], true, "the leader's answer is returned to the caller");
    let (s, _, _) = n
        .call(
            Method::POST,
            "/v1/services/web/versions?activate=1",
            Some(t),
            Some(json!({})),
        )
        .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(*f.hops.lock(), vec![Some(NODE.to_string()); 2]);

    *f.fail.lock() = Some("not_leader");
    let (s, _, b) = n
        .call(
            Method::POST,
            "/v1/services",
            Some(t),
            Some(json!({"slug": "api", "runtime": "deno"})),
        )
        .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{b}");
    assert_eq!(b["error"]["code"], "not_leader");

    // Reads stay local and the follower's catalog holds nothing it acknowledged.
    n.state.auth = root;
    let (s, _, b) = n.call(Method::GET, "/v1/services", Some(t), None).await;
    assert_eq!(s, StatusCode::OK, "{b}");
    assert!(!b.to_string().contains("\"slug\""), "follower wrote locally: {b}");
    assert_eq!(f.hops.lock().len(), 3, "a read must not be forwarded");
}

#[tokio::test]
async fn a_request_already_carrying_a_hop_is_not_forwarded_again() {
    let f = fake(true, false, true);
    let n = with_cluster(f.clone()).await;

    let (s, _, b) = anon(
        &n,
        Method::POST,
        "/v1/cluster/join-tokens",
        &[(HOP_HEADER, "n-other")],
        Some(json!({"role": "voter"})),
    )
    .await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(b["error"]["code"], "not_leader");
    assert!(f.hops.lock().is_empty(), "a second hop must never be forwarded");
}

#[tokio::test]
async fn a_client_supplied_hop_header_is_stripped_and_the_request_is_forwarded() {
    let f = fake(true, false, true);
    let n = with_cluster(f.clone()).await;

    let (s, _, _) = n
        .call_with(
            Method::POST,
            "/v1/cluster/join-tokens",
            None,
            &[(HOP_HEADER, "n-forged")],
            Some(json!({"role": "voter"})),
        )
        .await;
    assert_eq!(
        s,
        StatusCode::OK,
        "a forged hop from the public ingress must not block forwarding"
    );
    assert_eq!(
        *f.hops.lock(),
        vec![Some(NODE.to_string())],
        "the forged hop must be replaced, not kept"
    );
}

#[tokio::test]
async fn a_request_bouncing_between_two_non_leaders_stops_after_one_hop() {
    let a = fake(true, false, true);
    let b = fake(true, false, true);
    let na = with_cluster(a.clone()).await;
    let nb = with_cluster(b.clone()).await;

    // A forwards to B over the "peer channel"; B, with a stale view, would forward back to A.
    let mut req = Request::builder()
        .method(Method::POST)
        .uri("/v1/cluster/join-tokens")
        .header("authorization", format!("Bearer {}", crate::test_support::ROOT))
        .header("content-type", "application/json")
        .header(HOP_HEADER, "n-a")
        .body(Body::from(json!({"role": "voter"}).to_string()))
        .expect("request");
    req.extensions_mut().insert(crate::cluster::PeerChannel);
    let resp = nb.control().oneshot(req).await.expect("router");
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(b.hops.lock().is_empty(), "B must not forward a hopped request back");
    assert!(a.hops.lock().is_empty());
    drop(na);
}

#[tokio::test]
async fn invoke_resolves_placement_before_the_listener_handler_runs() {
    let f = fake(true, true, true);
    *f.service_owner.lock() = Some(false);
    let n = with_cluster(f.clone()).await;
    n.state.routes.swap(&rt_types::RouteSnapshot {
        generation: 1,
        entries: vec![rt_types::RouteEntry {
            tenant: TenantId::new(),
            service: rt_types::ServiceId::new(),
            slug: "placement-app".into(),
            runtime: rt_types::RuntimeKind::Deno,
            version: Default::default(),
            digest: rt_types::Digest::of(b"placement"),
            access: rt_types::Access::Public,
            triggers: Default::default(),
            ingress: Default::default(),
            profile: None,
            hosts: vec![],
            project: rt_types::ProjectId::new(),
            environment: rt_types::DEFAULT_ENVIRONMENT.into(),
            call: Default::default(),
            isolated: false,
        }],
        sdk: Default::default(),
    });
    let router = crate::invoke_router(n.state.clone(), Listener::Public);
    let request = || Request::builder().uri("/s/placement-app").body(Body::empty()).unwrap();
    let response = router.clone().oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        f.hops.lock().len(),
        1,
        "control leader must route to the placed primary"
    );

    f.leader.store(false, Ordering::SeqCst);
    *f.service_owner.lock() = Some(true);
    let hold = crate::cluster::hold::RequestHold::new(0, 8);
    hold.freeze(0, std::time::Duration::from_millis(50)).await.unwrap();
    *f.service_hold.lock() = Some(hold);
    let response = router.oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        f.hops.lock().len(),
        1,
        "placed primary must hold rather than proxy to the leader"
    );
}

#[tokio::test]
async fn data_and_queue_requests_follow_placement_even_on_control_leader() {
    let f = fake(true, true, true);
    *f.service_owner.lock() = Some(false);
    let n = with_cluster(f.clone()).await;
    let service = rt_types::ServiceId::new();
    for (method, resource) in [
        (Method::POST, "data/query"),
        (Method::GET, "data/kv"),
        (Method::POST, "queue"),
        (Method::DELETE, "dlq"),
        (Method::POST, "dlq/redrive"),
    ] {
        let (status, _, body) = n
            .call(
                method,
                &format!("/v1/services/{service}/{resource}"),
                None,
                Some(json!({})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["forwarded"], true);
    }
    assert_eq!(f.hops.lock().len(), 5);
}

#[tokio::test]
async fn frozen_primary_holds_data_and_queue_requests_without_executing() {
    let f = fake(true, false, true);
    *f.service_owner.lock() = Some(true);
    let hold = crate::cluster::hold::RequestHold::new(0, 8);
    hold.freeze(0, std::time::Duration::from_millis(50)).await.unwrap();
    *f.service_hold.lock() = Some(hold.clone());
    let n = with_cluster(f.clone()).await;
    let service = rt_types::ServiceId::new();
    for resource in ["data/query", "queue"] {
        let (status, _, body) = n
            .call(
                Method::POST,
                &format!("/v1/services/{service}/{resource}"),
                None,
                Some(json!({})),
            )
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"]["code"], "service_fenced");
    }
    assert!(
        f.hops.lock().is_empty(),
        "a frozen primary must not forward back to the control leader"
    );
    hold.resume(0).unwrap();
}

// ---- readiness ----------------------------------------------------------------------------------

#[tokio::test]
async fn node_ready_is_503_in_cluster_mode_without_quorum() {
    let f = fake(true, false, false);
    let n = with_cluster(f).await;
    let (s, _, _) = anon(&n, Method::GET, "/v1/node/ready", &[], None).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn node_ready_is_200_in_cluster_mode_with_quorum_and_503_while_draining() {
    let f = fake(true, false, true);
    let n = with_cluster(f).await;
    let (s, _, _) = anon(&n, Method::GET, "/v1/node/ready", &[], None).await;
    assert_eq!(s, StatusCode::OK);

    n.facts.draining.store(true, Ordering::SeqCst);
    let (s, _, _) = anon(&n, Method::GET, "/v1/node/ready", &[], None).await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "a draining node is not ready");
}
