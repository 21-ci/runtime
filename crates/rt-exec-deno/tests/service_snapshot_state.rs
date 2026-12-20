//! Service snapshots must restore initialized state while sharing the production base's RO heap.
//! Keep base and two different services alive together, then restore another base.

use rt_exec_deno::service_snapshot::{build_in_process, restore_and_run};

/// V8 wants a `'static` blob; the test process exits right after.
fn leaked(blob: Vec<u8>) -> &'static [u8] {
    Box::leak(blob.into_boxed_slice())
}

#[test]
fn a_service_snapshot_restores_with_initialized_state_and_the_web_platform() {
    let a = leaked(
        build_in_process("globalThis.__svc = { n: 40 + 2, items: [1, 2, 3], greet: () => 'hi', add: (a,b) => a+b, make: n => () => n*3 };\nexport {};")
            .expect("snapshot of bundle A"),
    );
    restore_and_run(
        a,
        r#"
        if (globalThis.__svc?.n !== 42) throw new Error("bundle state missing: " + JSON.stringify(globalThis.__svc));
        if (globalThis.__svc.items.join() !== "1,2,3" || globalThis.__svc.greet() !== "hi") throw new Error("state damaged");
        if (__svc.add(3, 4) !== 7 || __svc.make(5)() !== 15 || (() => 99)() !== 99) throw new Error("function identities damaged");
        if (typeof Request !== "function" || typeof Headers !== "function" || typeof crypto?.subtle !== "object") {
            throw new Error("web platform missing from the service snapshot");
        }
        "#,
    )
    .expect("restore A");

    // A second, different service: none of A's state, its own state present.
    let b = leaked(build_in_process("globalThis.__other = 7;\nexport {};").expect("snapshot of bundle B"));
    restore_and_run(
        b,
        r#"if (globalThis.__other !== 7 || "__svc" in globalThis) throw new Error("wrong state: " + Object.keys(globalThis))"#,
    )
    .expect("restore B");
    rt_exec_deno::service_snapshot::restore_coexisting_and_run(
        &[
            (
                a,
                "if (globalThis.__svc?.n !== 42 || '__other' in globalThis) throw new Error('wrong A');",
            ),
            (
                b,
                "if (globalThis.__other !== 7 || '__svc' in globalThis) throw new Error('wrong B');",
            ),
        ],
        "if ('__svc' in globalThis || '__other' in globalThis) throw new Error('service state leaked into base');",
    )
    .expect("base, service A, service B and base coexist in the same isolate group");
}

#[test]
fn a_bundle_that_throws_or_is_not_javascript_fails_the_build() {
    assert!(build_in_process("throw new Error('boom');\nexport {};").is_err());
    assert!(build_in_process("this is not javascript").is_err());
}

#[test]
fn the_entry_top_level_runs_once_at_build_and_never_again_at_restore() {
    const SRC: &str = "globalThis.__runs = (globalThis.__runs ?? 0) + 1;\nexport default () => globalThis.__runs;\nexport const answer = 42;";
    let blob = leaked(build_in_process(SRC).expect("snapshot"));
    rt_exec_deno::service_snapshot::restore_load_entry_and_run(
        blob,
        SRC,
        "if (globalThis.__runs !== 1) throw new Error('top level ran ' + globalThis.__runs + ' times');",
    )
    .expect("restored entry shim loads without re-evaluating the bundle");
}
