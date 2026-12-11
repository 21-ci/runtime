//! `21ci deploy`, `domains add|verify`, `dns records`.
use crate::common;

use common::*;
use httpmock::prelude::*;
use serde_json::json;
use tempfile::TempDir;

fn project_dir() -> TempDir {
    let d = TempDir::new().unwrap();
    write_tree(
        d.path(),
        &[
            ("21ci.toml", "name = \"hello\"\n[vars]\nGREETING = \"hi\"\n"),
            (
                "main.ts",
                "export default { fetch() { return new Response('ok'); } };\n",
            ),
        ],
    );
    d
}

fn changes() -> serde_json::Value {
    json!({"dry_run": true, "changes": [{"kind": "vars", "op": "update", "key": "GREETING", "from": "yo", "to": "hi"}],
           "domains": [], "activated": null, "warnings": []})
}

#[test]
fn deploy_dry_run_prints_the_diff_and_uploads_nothing() {
    let ctx = Ctx::new();
    ctx.lookup("hello", "svc_1");
    let dry = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/services/svc_1/apply")
            .query_param("dry_run", "1")
            .body_includes("\"GREETING\":\"hi\"");
        then.status(200).json_body(changes());
    });
    let up = ctx.server.mock(|when, then| {
        when.method(POST).path("/v1/services/svc_1/versions");
        then.status(201).json_body(version_json(4, "ready"));
    });
    let d = project_dir();
    let out = ctx.run_in(&["deploy", "--dry-run"], Some(d.path()), None).ok();
    dry.assert();
    assert_eq!(up.calls(), 0);
    assert!(out.stderr.contains("~ vars GREETING"), "{}", out.stderr);
}

#[test]
fn deploy_yes_uploads_a_version_then_applies_with_activation() {
    let ctx = Ctx::new();
    ctx.lookup("hello", "svc_1");
    ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/services/svc_1/apply")
            .query_param("dry_run", "1");
        then.status(200).json_body(changes());
    });
    let up = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/services/svc_1/versions")
            .query_param("activate", "0");
        then.status(201).json_body(version_json(4, "ready"));
    });
    let apply = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/services/svc_1/apply")
            .body_includes("\"activate_version\":4")
            .body_includes("\"prune\":true");
        then.status(200)
            .json_body(json!({"dry_run": false, "changes": [], "domains": [], "activated": 4, "warnings": []}));
    });
    let d = project_dir();
    let out = ctx.run_in(&["deploy", "--yes"], Some(d.path()), None).ok();
    up.assert();
    apply.assert();
    assert!(out.stdout.contains("Live:     version 4"), "{}", out.stdout);
}

#[test]
fn domains_add_attaches_the_host_prints_records_and_edits_the_file() {
    let ctx = Ctx::new();
    ctx.lookup("hello", "svc_1");
    let put = ctx.server.mock(|when, then| {
        when.method(PUT).path("/v1/services/svc_1/hosts/shop.example.com");
        then.status(200)
            .json_body(json!({"host": "shop.example.com", "status": "pending", "verify_token": "tok123"}));
    });
    let d = project_dir();
    let out = ctx
        .run_in(&["domains", "add", "Shop.Example.com"], Some(d.path()), None)
        .ok();
    put.assert();
    assert!(
        out.stdout.contains("_rt-verify.shop.example.com TXT tok123"),
        "{}",
        out.stdout
    );
    let toml = std::fs::read_to_string(d.path().join("21ci.toml")).unwrap();
    assert!(toml.contains("[[domains]]\nhost = \"shop.example.com\""), "{toml}");
}

#[test]
fn domains_verify_posts_and_shows_the_status() {
    let ctx = Ctx::new();
    ctx.lookup("hello", "svc_1");
    let m = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/services/svc_1/hosts/shop.example.com/verify");
        then.status(200)
            .json_body(json!({"host": "shop.example.com", "status": "verified", "tls": {"status": "pending"}}));
    });
    let d = project_dir();
    let out = ctx
        .run_in(&["domains", "verify", "shop.example.com"], Some(d.path()), None)
        .ok();
    m.assert();
    assert!(
        out.stdout.contains("shop.example.com (status: verified, tls: pending)"),
        "{}",
        out.stdout
    );
}

#[test]
fn dns_records_list_and_set() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/dns/zones/example.com/records");
        then.status(200)
            .json_body(json!({"items": [{"id": "r1", "name": "@", "type": "A", "ttl": 300, "value": "1.2.3.4"}]}));
    });
    let set = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/dns/zones/example.com/records")
            .json_body(json!({"name": "www", "type": "CNAME", "value": "example.com", "ttl": 60}));
        then.status(201)
            .json_body(json!({"id": "r2", "name": "www", "type": "CNAME", "ttl": 60, "value": "example.com"}));
    });
    let out = ctx.run(&["dns", "records", "list", "example.com"]).ok();
    assert!(
        out.stdout.contains("r1") && out.stdout.contains("1.2.3.4"),
        "{}",
        out.stdout
    );
    let out = ctx
        .run(&[
            "dns",
            "records",
            "set",
            "example.com",
            "www",
            "cname",
            "example.com",
            "--ttl",
            "60",
        ])
        .ok();
    set.assert();
    assert!(out.stdout.contains("Record www CNAME"), "{}", out.stdout);
}
