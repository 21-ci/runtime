use super::*;
use axum::{extract::State, routing::get, Router};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[tokio::test]
async fn accepted_reload_is_not_applied_until_status_and_readback_succeed() {
    let reads = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/v3/services/haproxy/reloads/r1",
            get(|State(n): State<Arc<AtomicUsize>>| async move {
                n.fetch_add(1, Ordering::SeqCst);
                axum::Json(json!({"id":"r1","status":"succeeded"}))
            }),
        )
        .route(
            "/v3/services/haproxy/configuration/backends/rt_nodes/servers/rt_managed_6e31",
            get(|| async {
                axum::Json(json!({"name":"rt_managed_6e31","address":"10.0.0.2","port":443,"check":"enabled"}))
            }),
        )
        .with_state(reads.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let target = Target {
        name: "test".into(),
        url: Url::parse(&format!("http://{addr}/")).unwrap(),
        client: Client::new(),
    };
    target.reload("r1").await.unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    let changes = vec![
        json!({"backend":"rt_nodes","name":"rt_managed_6e31","after":{"name":"rt_managed_6e31","address":"10.0.0.2","port":443,"check":"enabled","disabled":false}}),
    ];
    assert!(target.verify(&changes, "after").await.unwrap());
    let wrong = vec![json!({"backend":"rt_nodes","name":"rt_managed_6e31","after":{"address":"10.0.0.3"}})];
    assert!(!target.verify(&wrong, "after").await.unwrap());
    server.abort();
}
