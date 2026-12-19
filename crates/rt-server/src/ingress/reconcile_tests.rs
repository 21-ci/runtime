//! The reconciliation against a stateful fake of the HAProxy Data Plane API: create, no-op, disable,
//! conflict retries, ownership, reload failure with compensation, and crash recovery.
use super::*;
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::StatusCode as Code,
    response::{IntoResponse, Response},
    Router,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Fake {
    servers: BTreeMap<(String, String), Value>,
    staged: Option<BTreeMap<(String, String), Value>>,
    version: u64,
    conflicts: u32,
    commits: u32,
    fail_reload: Vec<String>,
    log: Vec<String>,
}

type Shared = Arc<Mutex<Fake>>;

async fn dpa(State(fake): State<Shared>, req: Request) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri
        .path()
        .strip_prefix("/v3/services/haproxy/")
        .unwrap_or("")
        .to_owned();
    let query = uri.query().unwrap_or("").to_owned();
    let body = to_bytes(req.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut f = fake.lock().unwrap();
    f.log.push(format!("{method} {path}"));
    let seg: Vec<&str> = path.split('/').collect();
    let in_tx = query.contains("transaction_id=");
    let view = |f: &Fake| {
        if in_tx {
            f.staged.clone().unwrap_or_else(|| f.servers.clone())
        } else {
            f.servers.clone()
        }
    };
    match (method.as_str(), seg.as_slice()) {
        ("GET", ["configuration", "version"]) => axum::Json(json!(f.version)).into_response(),
        ("POST", ["transactions"]) => {
            if f.conflicts > 0 {
                f.conflicts -= 1;
                return Code::CONFLICT.into_response();
            }
            f.staged = Some(f.servers.clone());
            (Code::CREATED, axum::Json(json!({"id":"t1"}))).into_response()
        }
        ("PUT", ["transactions", _]) => {
            f.commits += 1;
            f.version += 1;
            if let Some(staged) = f.staged.take() {
                f.servers = staged;
            }
            let id = format!("r{}", f.commits);
            (Code::ACCEPTED, [("Reload-ID", id)], axum::Json(json!({}))).into_response()
        }
        ("DELETE", ["transactions", _]) => {
            f.staged = None;
            Code::NO_CONTENT.into_response()
        }
        ("GET", ["reloads", id]) => {
            let status = if f.fail_reload.iter().any(|r| r == id) {
                "failed"
            } else {
                "succeeded"
            };
            axum::Json(json!({"id":id,"status":status})).into_response()
        }
        ("GET", ["configuration", "backends", backend, "servers", name]) => {
            match view(&f).get(&(backend.to_string(), name.to_string())) {
                Some(v) => axum::Json(v.clone()).into_response(),
                None => Code::NOT_FOUND.into_response(),
            }
        }
        ("POST", ["configuration", "backends", backend, "servers"]) => {
            let name = body["name"].as_str().unwrap().to_owned();
            f.staged
                .get_or_insert_with(BTreeMap::new)
                .insert((backend.to_string(), name), body);
            Code::CREATED.into_response()
        }
        ("PUT", ["configuration", "backends", backend, "servers", name]) => {
            f.staged
                .get_or_insert_with(BTreeMap::new)
                .insert((backend.to_string(), name.to_string()), body);
            Code::OK.into_response()
        }
        ("DELETE", ["configuration", "backends", backend, "servers", name]) => {
            if let Some(s) = f.staged.as_mut() {
                s.remove(&(backend.to_string(), name.to_string()));
            }
            Code::NO_CONTENT.into_response()
        }
        _ => Code::NOT_FOUND.into_response(),
    }
}

async fn start(fake: Shared) -> (Target, tokio::task::JoinHandle<()>) {
    let app = Router::new().fallback(dpa).with_state(fake);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let target = Target {
        name: "t".into(),
        url: Url::parse(&format!("http://{addr}/")).unwrap(),
        client: Client::new(),
    };
    (target, server)
}

fn setup(dir: &tempfile::TempDir, enabled: bool) -> (Config, Value) {
    let instances = vec![json!({"node_id":"n1","address":"10.0.0.2","enabled":enabled})];
    let cfg = Config {
        state: dir.path().join("state.json"),
        instances: instances.clone(),
        targets: vec![],
    };
    (cfg, initial_state(&instances))
}

fn server(f: &Fake, backend: &str) -> Option<Value> {
    f.servers.get(&(backend.to_owned(), server_name("n1"))).cloned()
}

#[tokio::test]
async fn creates_both_backends_then_a_second_pass_changes_nothing() {
    let fake: Shared = Default::default();
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    target.apply(&cfg, &mut state).await.unwrap();
    {
        let f = fake.lock().unwrap();
        let nodes = server(&f, "rt_nodes").unwrap();
        assert_eq!(
            (
                nodes["port"].clone(),
                nodes["address"].clone(),
                nodes["disabled"].clone()
            ),
            (json!(443), json!("10.0.0.2"), json!(false))
        );
        assert_eq!(server(&f, "rt_http").unwrap()["port"], json!(80));
    }
    let t = &state["targets"]["t"];
    assert_eq!(
        (
            t["phase"].clone(),
            t["pending"].clone(),
            t["owned"][server_name("n1")].clone()
        ),
        (json!("applied"), Value::Null, json!(true))
    );
    let commits = fake.lock().unwrap().commits;
    target.apply(&cfg, &mut state).await.unwrap();
    assert_eq!(
        fake.lock().unwrap().commits,
        commits,
        "an unchanged desired state commits nothing"
    );
    assert_eq!(
        read_json(&cfg.state, true).unwrap()["targets"]["t"]["phase"],
        json!("applied")
    );
    srv.abort();
}

#[tokio::test]
async fn a_disabled_instance_is_written_through_to_the_owned_entries() {
    let fake: Shared = Default::default();
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    target.apply(&cfg, &mut state).await.unwrap();
    let allow = cfg.instances.clone();
    update_state(
        &mut state,
        &allow,
        &json!({"node_id":"n1","enabled":false,"generation":0}),
    )
    .unwrap();
    target.apply(&cfg, &mut state).await.unwrap();
    let f = fake.lock().unwrap();
    assert_eq!(server(&f, "rt_nodes").unwrap()["disabled"], json!(true));
    assert_eq!(server(&f, "rt_http").unwrap()["disabled"], json!(true));
    assert_eq!(state["targets"]["t"]["applied_generation"], json!(1));
    srv.abort();
}

#[tokio::test]
async fn transaction_conflicts_are_retried_twice_then_reported() {
    let fake: Shared = Default::default();
    fake.lock().unwrap().conflicts = 2;
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    target.apply(&cfg, &mut state).await.unwrap();
    assert!(server(&fake.lock().unwrap(), "rt_nodes").is_some());
    let fake2: Shared = Default::default();
    fake2.lock().unwrap().conflicts = 3;
    let (target2, srv2) = start(fake2.clone()).await;
    let (cfg2, mut state2) = setup(&dir, true);
    let err = target2.apply(&cfg2, &mut state2).await.unwrap_err();
    assert_eq!(err.to_string(), "conflict");
    assert!(fake2.lock().unwrap().servers.is_empty());
    srv.abort();
    srv2.abort();
}

#[tokio::test]
async fn an_entry_the_journal_does_not_own_is_never_taken_over() {
    let fake: Shared = Default::default();
    fake.lock().unwrap().servers.insert(
        ("rt_nodes".into(), server_name("n1")),
        json!({"name":server_name("n1"),"address":"192.0.2.9","port":443}),
    );
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    let err = target.apply(&cfg, &mut state).await.unwrap_err();
    assert_eq!(err.to_string(), "ownership_conflict");
    assert_eq!(
        server(&fake.lock().unwrap(), "rt_nodes").unwrap()["address"],
        json!("192.0.2.9")
    );
    assert!(fake.lock().unwrap().staged.is_none(), "the transaction is aborted");
    srv.abort();
}

#[tokio::test]
async fn a_failed_reload_is_compensated_and_the_journal_is_cleared() {
    let fake: Shared = Default::default();
    fake.lock().unwrap().fail_reload = vec!["r1".into()];
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    let err = target.apply(&cfg, &mut state).await.unwrap_err();
    assert_eq!(err.to_string(), "reload_failed");
    assert_eq!(state["targets"]["t"]["phase"], json!("reloading"));
    assert_eq!(state["targets"]["t"]["pending"]["reload"], json!("r1"));
    // The next pass sees the failed reload, removes only what this journal wrote and reports it.
    let err = target.apply(&cfg, &mut state).await.unwrap_err();
    assert_eq!(err.to_string(), "reload_failed");
    assert!(fake.lock().unwrap().servers.is_empty());
    assert_eq!(state["targets"]["t"]["pending"], Value::Null);
    assert_eq!(
        state["history"].as_array().unwrap().last().unwrap()["reason"],
        json!("rolled_back")
    );
    // With nothing pending and a healthy reload the same desired state now applies.
    fake.lock().unwrap().fail_reload.clear();
    target.apply(&cfg, &mut state).await.unwrap();
    assert!(server(&fake.lock().unwrap(), "rt_nodes").is_some());
    srv.abort();
}

#[tokio::test]
async fn a_commit_whose_reload_id_was_lost_is_compensated_not_claimed() {
    let fake: Shared = Default::default();
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    target.apply(&cfg, &mut state).await.unwrap();
    // A crash after COMMIT and before the Reload-ID was written: pending with the entries already live.
    let name = server_name("n1");
    let changes: Vec<Value> = ["rt_nodes", "rt_http"]
        .iter()
        .map(|b| json!({"backend":b,"name":name,"before":null,"after":fake.lock().unwrap().servers[&(b.to_string(), name.clone())].clone()}))
        .collect();
    state["targets"]["t"]["pending"] = json!({"generation":0,"transaction":"t1","changes":changes});
    state["targets"]["t"]["phase"] = json!("reloading");
    let err = target.apply(&cfg, &mut state).await.unwrap_err();
    assert_eq!(err.to_string(), "reload_pending");
    assert!(
        fake.lock().unwrap().servers.is_empty(),
        "the unconfirmed writes are removed"
    );
    assert_eq!(state["targets"]["t"]["pending"], Value::Null);
    srv.abort();
}

#[tokio::test]
async fn an_interrupted_stage_that_never_committed_is_aborted_and_redone() {
    let fake: Shared = Default::default();
    let (target, srv) = start(fake.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let (cfg, mut state) = setup(&dir, true);
    let name = server_name("n1");
    let change =
        json!({"backend":"rt_nodes","name":name,"before":null,"after":{"name":name,"address":"10.0.0.2","port":443}});
    state["targets"]["t"] = json!({"applied_generation":0,"phase":"applying","error":null,"owned":{},"pending":{"generation":0,"transaction":"t1","changes":[change]}});
    target.apply(&cfg, &mut state).await.unwrap();
    assert_eq!(state["targets"]["t"]["phase"], json!("applied"));
    assert!(state["history"]
        .as_array()
        .unwrap()
        .iter()
        .any(|h| h["reason"] == json!("rolled_back")));
    assert!(server(&fake.lock().unwrap(), "rt_http").is_some());
    srv.abort();
}

#[tokio::test]
async fn replies_that_are_not_json_or_not_ok_are_refused() {
    let app = Router::new().fallback(|| async { (Code::OK, "not json") });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let target = Target {
        name: "t".into(),
        url: Url::parse(&format!("http://{addr}/")).unwrap(),
        client: Client::new(),
    };
    assert!(target.transaction().await.is_err());
    assert!(target.get_server("rt_nodes", "x", Some("t1")).await.is_err());
    assert!(target.reload("bad id").await.is_err());
    srv.abort();
}

#[test]
fn the_response_lists_each_target_with_its_phase() {
    let dir = tempfile::tempdir().unwrap();
    let (mut cfg, mut state) = setup(&dir, true);
    cfg.targets.push(Target {
        name: "t".into(),
        url: Url::parse("https://10.0.0.1/").unwrap(),
        client: Client::new(),
    });
    let pending = response(&cfg, &state);
    assert_eq!(
        (
            pending["targets"][0]["phase"].clone(),
            pending["targets"][0]["applied_generation"].clone()
        ),
        (json!("pending"), json!(0))
    );
    state["targets"]["t"] = json!({"applied_generation":3,"phase":"degraded","error":"conflict"});
    let r = response(&cfg, &state);
    assert_eq!(
        (
            r["targets"][0]["phase"].clone(),
            r["targets"][0]["error"].clone(),
            r["targets"][0]["applied_generation"].clone()
        ),
        (json!("degraded"), json!("conflict"), json!(3))
    );
}

#[test]
fn history_keeps_the_last_64_events_and_server_matching_treats_an_absent_flag_as_enabled() {
    let mut state = initial_state(&[json!({"node_id":"n1","address":"10.0.0.2","enabled":true})]);
    for _ in 0..70 {
        history(&mut state, "x").unwrap();
    }
    assert_eq!(state["history"].as_array().unwrap().len(), 64);
    assert!(matches_server(
        &json!({"a":1,"disabled":false}),
        &json!({"a":1,"disabled":false})
    ));
    assert!(
        matches_server(&json!({"a":1}), &json!({"a":1,"disabled":false})),
        "an absent flag is enabled"
    );
    assert!(!matches_server(
        &json!({"a":1,"disabled":true}),
        &json!({"a":1,"disabled":false})
    ));
    assert!(!matches_server(&json!({"a":2}), &json!({"a":1})));
    assert!(!matches_server(&json!({"a":1}), &json!("scalar")));
}

fn private_file(dir: &Path, name: &str, body: &str, mode: u32) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    std::fs::write(&path, body).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    path.to_string_lossy().into_owned()
}

/// The one test that owns `RT_INGRESS_CONFIG`: it reads the operator's file, keeps the durable desired
/// state across calls, fences updates by generation and reports an unreachable target as degraded.
#[tokio::test]
async fn the_operator_config_drives_a_durable_fenced_state() {
    let dir = tempfile::tempdir().unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["dpa.internal".into()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let ca = private_file(dir.path(), "ca.pem", &cert.pem(), 0o644);
    let crt = private_file(dir.path(), "cert.pem", &cert.pem(), 0o644);
    let k = private_file(dir.path(), "key.pem", &key.serialize_pem(), 0o600);
    let write_config = |instances: Value| {
        let doc = json!({
            "instances": instances,
            "targets": [{"name":"dpa","url":"https://127.0.0.1:1/","ca":ca,"cert":crt,"key":k}],
        });
        private_file(dir.path(), "ingress.json", &doc.to_string(), 0o600)
    };
    // SAFETY: this is the only test of the process that touches `RT_INGRESS_CONFIG`.
    let set = |path: &str| unsafe { std::env::set_var("RT_INGRESS_CONFIG", path) };
    let good = json!([{"node_id":"n1","address":"10.0.0.2","enabled":true}]);
    set(&write_config(good.clone()));

    let first = ingress(None).await.unwrap();
    assert_eq!(first["generation"], json!(0));
    assert_eq!(
        (
            first["targets"][0]["phase"].clone(),
            first["targets"][0]["error"].clone()
        ),
        (json!("degraded"), json!("unavailable"))
    );
    assert_eq!(
        first["history"].as_array().unwrap().last().unwrap()["reason"],
        json!("unavailable")
    );

    let flipped = ingress(Some(json!({"node_id":"n1","enabled":false,"generation":0})))
        .await
        .unwrap();
    assert_eq!(
        (
            flipped["generation"].clone(),
            flipped["instances"][0]["enabled"].clone()
        ),
        (json!(1), json!(false))
    );
    let stale = ingress(Some(json!({"node_id":"n1","enabled":true,"generation":0})))
        .await
        .unwrap_err();
    assert_eq!(stale.to_string(), "stale_generation");
    let unknown = ingress(Some(json!({"node_id":"zz","enabled":true,"generation":1})))
        .await
        .unwrap_err();
    assert_eq!(unknown.to_string(), "invalid_instance");
    // A reconcile pass keeps the durable choice instead of the file's default.
    reconcile().await.unwrap();
    let kept = ingress(None).await.unwrap();
    assert_eq!(kept["instances"][0]["enabled"], json!(false));

    // A config that names an unusable address disables the endpoint.
    for bad in [
        json!([{"node_id":"n1","address":"0.0.0.0","enabled":true}]),
        json!([{"node_id":"n1","address":"10.0.0.2","enabled":true},{"node_id":"n1","address":"10.0.0.3","enabled":true}]),
        json!([{"node_id":"bad id","address":"10.0.0.2","enabled":true}]),
        json!([{"node_id":"n1","address":"10.0.0.2"}]),
    ] {
        set(&write_config(bad));
        assert_eq!(ingress(None).await.unwrap_err().to_string(), "disabled");
    }
    // A target outside the private ranges, and an absent file, are refused as well.
    let public =
        json!({"instances":good,"targets":[{"name":"dpa","url":"https://8.8.8.8/","ca":ca,"cert":crt,"key":k}]});
    set(&private_file(dir.path(), "public.json", &public.to_string(), 0o600));
    assert_eq!(ingress(None).await.unwrap_err().to_string(), "disabled");
    set(&dir.path().join("missing.json").to_string_lossy());
    assert_eq!(ingress(None).await.unwrap_err().to_string(), "disabled");
    // SAFETY: as above, no other thread reads or writes this variable.
    unsafe { std::env::remove_var("RT_INGRESS_CONFIG") };
    assert_eq!(ingress(None).await.unwrap_err().to_string(), "disabled");
}
