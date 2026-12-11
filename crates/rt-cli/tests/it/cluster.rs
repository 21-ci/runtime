//! `21ci cluster create | token | join | status | nodes | leave` and `21ci witness --join`.
use crate::common;

use common::*;
use httpmock::prelude::*;
use serde_json::json;

fn auth() -> String {
    format!("Bearer {TOKEN}")
}

fn status_body() -> serde_json::Value {
    json!({"mode": "cluster", "name": "prod", "node_id": "n1", "leader_id": "n1", "term": 3, "epoch": 5,
           "has_quorum": true, "voters": 3, "warning": "only two zones"})
}

#[test]
fn create_posts_the_node_description_and_prints_the_status() {
    let ctx = Ctx::new();
    let m = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster")
            .header("authorization", auth())
            .json_body(json!({
                "name": "prod", "advertise_addr": "10.0.0.1:7946", "region": "eu", "zone": "a", "priority": 80
            }));
        then.status(201).json_body(status_body());
    });
    let out = ctx
        .run(&[
            "cluster",
            "create",
            "--name",
            "prod",
            "--advertise",
            "10.0.0.1:7946",
            "--region",
            "eu",
            "--zone",
            "a",
            "--priority",
            "80",
        ])
        .ok();
    m.assert();
    let l = out.lines();
    assert_eq!(l[0], "Cluster \"prod\" created. Add nodes with `cluster token`.");
    assert!(l.contains(&"Leader: n1".to_string()), "{l:?}");
    assert!(l.contains(&"Quorum: true".to_string()), "{l:?}");
    assert!(l.contains(&"Warning: only two zones".to_string()), "{l:?}");
}

#[test]
fn create_json_prints_the_raw_response() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster")
            .json_body(json!({"name": "p", "advertise_addr": "a.b"}));
        then.status(201).json_body(status_body());
    });
    let out = ctx
        .run(&["--json", "cluster", "create", "--name", "p", "--advertise", "a.b"])
        .ok();
    assert_eq!(out.json(), status_body());
}

#[test]
fn bad_address_or_priority_is_a_usage_error_without_a_request() {
    let ctx = Ctx::new();
    let m = ctx.server.mock(|when, then| {
        when.any_request();
        then.status(200).json_body(json!({}));
    });
    ctx.run(&["cluster", "create", "--name", "p", "--advertise", "http://x"])
        .fails_with(2);
    ctx.run(&[
        "cluster",
        "create",
        "--name",
        "p",
        "--advertise",
        "x",
        "--priority",
        "101",
    ])
    .fails_with(2);
    ctx.run(&["cluster", "join", "t", "--advertise", "x", "--priority", "101"])
        .fails_with(2);
    ctx.run(&["cluster", "join", "t", "--advertise", "x", "--address", "a b"])
        .fails_with(2);
    ctx.run(&["witness", "--join", "t", "--advertise", "a:0"]).fails_with(2);
    m.assert_calls(0);
}

#[test]
fn token_prints_the_secret_on_stdout_and_the_hint_on_stderr() {
    let ctx = Ctx::new();
    let m = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster/join-tokens")
            .header("authorization", auth())
            .json_body(json!({"role": "witness", "ttl_secs": 60}));
        then.status(201).json_body(json!({"token": "jt_abc"}));
    });
    let out = ctx.run(&["cluster", "token", "--role", "witness", "--ttl", "60"]).ok();
    m.assert();
    assert_eq!(out.lines(), vec!["jt_abc"]);
    assert!(out.stderr.contains("valid 60s"), "{}", out.stderr);
    let out = ctx.run(&["cluster", "token", "--role", "bogus"]).fails_with(2);
    assert!(!out.stderr.is_empty());
}

#[test]
fn token_defaults_to_a_voter_for_fifteen_minutes_and_json_passes_through() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster/join-tokens")
            .json_body(json!({"role": "voter", "ttl_secs": 900}));
        then.status(201).json_body(json!({"token": "jt_x"}));
    });
    let out = ctx.run(&["--json", "cluster", "token"]).ok();
    assert_eq!(out.json(), json!({"token": "jt_x"}));
}

#[test]
fn join_and_witness_post_to_the_join_route() {
    let ctx = Ctx::new();
    let j = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster/join")
            .header("authorization", auth())
            .json_body(json!({
                "token": "tok", "advertise_addr": "n2:7946", "address": "seed:7946", "region": "eu", "zone": "b",
                "priority": 10
            }));
        then.status(202).json_body(json!({"state": "syncing"}));
    });
    let out = ctx
        .run(&[
            "cluster",
            "join",
            " tok ",
            "--advertise",
            "n2:7946",
            "--address",
            "seed:7946",
            "--region",
            "eu",
            "--zone",
            "b",
            "--priority",
            "10",
        ])
        .ok();
    j.assert();
    assert!(out.stdout.contains("syncing"), "{}", out.stdout);
    let out = ctx
        .run(&[
            "--json",
            "cluster",
            "join",
            "tok",
            "--advertise",
            "n2:7946",
            "--address",
            "seed:7946",
            "--region",
            "eu",
            "--zone",
            "b",
            "--priority",
            "10",
        ])
        .ok();
    assert_eq!(out.json(), json!({"state": "syncing"}));
    j.assert_calls(2);

    let w = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster/join")
            .json_body(json!({"token": "wt", "advertise_addr": "w:1"}));
        then.status(202).json_body(json!({"state": "syncing"}));
    });
    ctx.run(&["witness", "--join", "wt", "--advertise", "w:1"]).ok();
    w.assert();
}

#[test]
fn status_prints_fields_and_json() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/cluster").header("authorization", auth());
        then.status(200).json_body(status_body());
    });
    let out = ctx.run(&["cluster", "status"]).ok();
    let l = out.lines();
    assert!(l.contains(&"Cluster: prod".to_string()), "{l:?}");
    assert!(l.contains(&"Voters: 3".to_string()), "{l:?}");
    assert_eq!(ctx.run(&["--json", "cluster", "status"]).ok().json(), status_body());
}

#[test]
fn nodes_renders_a_table_from_an_array_or_items_and_notes_when_empty() {
    let ctx = Ctx::new();
    let nodes = json!([
        {"id": "n1", "name": "a", "role": "voter", "state": "active", "is_leader": true, "priority": 90,
         "advertise_addr": "10.0.0.1:7946", "repl_lag_secs": 0},
        {"id": "n2", "name": "b", "role": "replica", "state": "syncing", "priority": 10,
         "advertise_addr": "10.0.0.2:7946", "repl_lag_secs": 4}
    ]);
    let mut m = ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/cluster/nodes");
        then.status(200).json_body(nodes.clone());
    });
    let out = ctx.run(&["cluster", "nodes"]).ok();
    let l = out.lines();
    assert_eq!(l[0], "ID NAME ROLE STATE LEADER PRIORITY ADDRESS LAG(s)");
    assert_eq!(l[1], "n1 a voter active leader 90 10.0.0.1:7946 0");
    assert_eq!(l[2], "n2 b replica syncing - 10 10.0.0.2:7946 4");
    assert_eq!(ctx.run(&["--json", "cluster", "nodes"]).ok().json(), nodes);
    m.delete();

    ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/cluster/nodes");
        then.status(200).json_body(json!({"items": nodes}));
    });
    assert_eq!(ctx.run(&["cluster", "nodes"]).ok().lines().len(), 3);
}

#[test]
fn nodes_with_none_says_so() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/cluster/nodes");
        then.status(200).json_body(json!({"items": []}));
    });
    let out = ctx.run(&["cluster", "nodes"]).ok();
    assert!(out.stdout.is_empty());
    assert!(out.stderr.contains("No nodes found."), "{}", out.stderr);
}

#[test]
fn leave_posts_and_confirms() {
    let ctx = Ctx::new();
    let m = ctx.server.mock(|when, then| {
        when.method(POST)
            .path("/v1/cluster/leave")
            .header("authorization", auth());
        then.status(200).json_body(json!({"ok": true}));
    });
    let out = ctx.run(&["cluster", "leave"]).ok();
    m.assert();
    assert_eq!(out.lines(), vec!["This node left the cluster."]);
    assert_eq!(
        ctx.run(&["--json", "cluster", "leave"]).ok().json(),
        json!({"ok": true})
    );
}

#[test]
fn api_errors_exit_nonzero() {
    let ctx = Ctx::new();
    ctx.server.mock(|when, then| {
        when.method(GET).path("/v1/cluster");
        then.status(403)
            .json_body(json!({"error": {"code": "forbidden", "message": "operator only"}}));
    });
    let out = ctx.run(&["cluster", "status"]).fails_with(1);
    assert!(out.stderr.contains("operator only"), "{}", out.stderr);
}
