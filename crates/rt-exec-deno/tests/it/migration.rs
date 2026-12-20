use crate::common::*;
use std::time::Duration;

const COUNTER: &str = r#"
let counter = 0;
let imports = 0;
export function onMigrateOut() { return { counter }; }
export function onMigrateIn(state: { counter: number }) { counter = state.counter; imports++; }
export default () => Response.json({ counter: ++counter, imports });
"#;

#[test]
fn json_state_round_trip_restores_before_first_request() {
    run_local(async {
        let mut source = Harness::new(cfg0());
        let mut target = Harness::new(cfg0());
        let prepared = source.prepare(&ts_upload(COUNTER)).await;
        let task = spec().http_get("/").finish();
        let service = task.service;
        source.exec.prepare_migration(&task, &prepared);
        source.exec.prewarm(service, 1).await.unwrap();
        let first = source.run(task, &prepared).await;
        assert_eq!(read(first.outcome).await.json()["counter"], 1);
        source.settle(Duration::from_millis(10)).await;
        let state = source.exec.migrate_out(service).await.unwrap().unwrap();
        target.exec.prepare_migration(&spec().http_get("/").finish(), &prepared);
        target.exec.migrate_in(service, state).await.unwrap();
        let restored = target.run(spec().http_get("/").finish(), &prepared).await;
        let body = read(restored.outcome).await.json();
        assert_eq!(body["counter"], 2);
        assert_eq!(body["imports"], 1);
        target.settle(Duration::from_millis(10)).await;
        let next = target.run(spec().http_get("/").finish(), &prepared).await;
        let body = read(next.outcome).await.json();
        assert_eq!(body["counter"], 3);
        assert_eq!(body["imports"], 1);
    });
}

#[test]
fn binary_state_round_trip_preserves_uint8array() {
    run_local(async {
        let source = Harness::new(cfg0());
        let mut target = Harness::new(cfg0());
        let prepared = source
            .prepare(&ts_upload(
                r#"
            let data = new Uint8Array([0, 255, 17]);
            export const onMigrateOut = () => data;
            export function onMigrateIn(state: Uint8Array) {
                if (!(state instanceof Uint8Array)) throw new Error('not binary');
                data = state;
            }
            export default () => Response.json(Array.from(data));
        "#,
            ))
            .await;
        let task = spec().http_get("/").finish();
        let service = task.service;
        source.exec.prepare_migration(&task, &prepared);
        let state = source.exec.migrate_out(service).await.unwrap().unwrap();
        target.exec.prepare_migration(&task, &prepared);
        target.exec.migrate_in(service, state).await.unwrap();
        let result = target.run(task, &prepared).await;
        assert_eq!(read(result.outcome).await.json(), serde_json::json!([0, 255, 17]));
    });
}

#[test]
fn missing_export_hook_returns_none() {
    run_local(async {
        let h = Harness::new(cfg0());
        let prepared = h.prepare(&ts_upload("export default () => new Response('ok');")).await;
        let task = spec().http_get("/").finish();
        h.exec.prepare_migration(&task, &prepared);
        assert!(h.exec.migrate_out(task.service).await.unwrap().is_none());
    });
}

#[test]
fn oversized_json_and_binary_states_fail() {
    run_local(async {
        for value in ["new Uint8Array(1024 * 1024)", "'x'.repeat(1024 * 1024)"] {
            let h = Harness::new(cfg0());
            let prepared = h
                .prepare(&ts_upload(&format!(
                    "export const onMigrateOut = () => {value}; export default () => new Response('ok');"
                )))
                .await;
            let task = spec().http_get("/").finish();
            h.exec.prepare_migration(&task, &prepared);
            let error = h.exec.migrate_out(task.service).await.unwrap_err();
            assert!(error.contains("1 MiB"), "{error}");
        }
    });
}

#[test]
fn synchronous_and_async_export_timeouts_fail() {
    run_local(async {
        for body in [
            "while (true) {}",
            "return new Promise(() => {})",
            "await new Promise(r => setTimeout(r, 1000))",
        ] {
            let h = Harness::new(cfg0());
            let prepared = h
                .prepare(&ts_upload(&format!(
                    "export async function onMigrateOut() {{ {body} }} export default () => new Response('ok');"
                )))
                .await;
            let task = spec().http_get("/").finish();
            h.exec.prepare_migration(&task, &prepared);
            let error = h.exec.migrate_out(task.service).await.unwrap_err();
            assert!(error.contains("timed out"), "{error}");
        }
    });
}

#[test]
fn prewarmed_isolates_are_reused_and_readiness_tracks_eviction() {
    run_local(async {
        let bridge = rt_exec_deno::DenoMigrationBridge::default();
        let mut h = Harness::new(cfg0());
        // The bridge is installed by the production scheduler factory. This harness owns its
        // single Machine and can attach the same command receiver directly.
        let replacement = rt_exec_deno::DenoExecutor::new(
            cfg0(),
            rt_host::HostServices::new(rt_host::HostDeps {
                data: h.data.clone(),
                queue: rt_store::SqliteQueueStore::open_in_memory(5).unwrap(),
                delayed: rt_store::SqliteQueueStore::open_in_memory(5).unwrap(),
                egress: LoopbackEgress::new(&[]),
                denylist: std::sync::Arc::new(rt_sec::SelfDenylist::new(vec![], vec![])),
                calls: std::sync::Arc::new(NoCalls),
                platform: std::sync::Arc::new(NoBindings),
                logs: h.logs.clone(),
                control: h.control.clone(),
                mem: h.gov.clone(),
                sockets: std::sync::Arc::new(rt_host::NoSockets),
                policy: None,
            }),
        )
        .with_migration_bridge(bridge.clone());
        h.exec = replacement;
        let prepared = h
            .prepare(&ts_upload(
                r#"
            const boot = crypto.randomUUID();
            export default async () => {
                await new Promise(r => setTimeout(r, 30));
                return new Response(boot);
            };
        "#,
            ))
            .await;
        let task = spec().http_get("/").finish();
        let service = task.service;
        bridge.prewarm(task, prepared.clone(), 2).await.unwrap();
        assert!(bridge.is_warm(service.service));
        assert_eq!(h.exec.warm_len_of(service, prepared.key), 2);
        let (_, first) = h.start(spec().http_get("/").finish(), &prepared);
        let (_, second) = h.start(spec().http_get("/").finish(), &prepared);
        let ((a, b), ()) = tokio::join!(async { tokio::join!(first, second) }, async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert_eq!(h.exec.warm_len_of(service, prepared.key), 0);
            assert!(!bridge.is_warm(service.service));
        });
        assert_ne!(read(a).await.text(), read(b).await.text());
        h.settle(Duration::from_millis(10)).await;
        assert!(bridge.is_warm(service.service));
        assert_eq!(h.exec.warm_len_of(service, prepared.key), 2);
    });
}
