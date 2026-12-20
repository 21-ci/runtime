//! Operator engine limits end to end: `PUT /v1/node/engines/{engine}` stops new work of a
//! disabled engine (503 `engine_disabled`), survives a restart, and resumes on enable.

use reqwest::Method;
use serde_json::json;

use crate::common::*;

const HELLO: &str = r#"export default { fetch() { return new Response("hi"); } };"#;

async fn put_engine(node: &impl Node, engine: &str, body: serde_json::Value) -> Resp {
    call(
        root(node, Method::PUT, &format!("/v1/node/engines/{engine}")),
        Some(body),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_cores_refuses_new_work_persists_and_enable_resumes() {
    let mut node = Restartable::boot(|_| {}).await;
    let t = new_tenant(&node, "pro").await;
    let slug = uniq("eng");
    ship(&node, &t.key, &slug, HELLO).await;
    assert_eq!(invoke(&node, &slug, "/").await.s(), 200);

    // A tenant key never reaches the operator route.
    let r = put(&node, &t.key, "/v1/node/engines/deno", json!({"enabled": false})).await;
    assert_eq!(r.s(), 403, "{}", r.text);

    let r = put_engine(&node, "deno", json!({"cpu_cores": 0})).await;
    assert_eq!(r.s(), 200, "{}", r.text);
    assert_eq!(r.json["state"], "disabled");
    let r = invoke(&node, &slug, "/").await;
    assert_eq!(
        (r.s(), r.header("x-rt-reason").as_deref()),
        (503, Some("engine_disabled")),
        "{}",
        r.text
    );

    node.restart().await;
    let r = call(root(&node, Method::GET, "/v1/node/engines"), None).await;
    assert_eq!(r.json["engines"][0]["cpu_cores"], json!(0.0), "{}", r.text);
    assert_eq!(invoke(&node, &slug, "/").await.s(), 503, "limit survives restart");

    let r = put_engine(&node, "deno", json!({"cpu_cores": 0.5})).await;
    assert_eq!((r.s(), r.json["state"].as_str()), (200, Some("active")), "{}", r.text);
    assert_eq!(invoke(&node, &slug, "/").await.s(), 200);

    let r = put_engine(&node, "deno", json!({"cpu_cores": -1})).await;
    assert_eq!((r.s(), r.code().as_str()), (422, "validation_failed"));
}
