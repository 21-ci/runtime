//! Wire-visible helpers around the raft layer: error codes, command display, reply mapping, snapshot
//! restore failures, and label/role patch semantics.

use rt_cluster::raft::{RaftCommand, Reply, StateMachine};
use rt_cluster::ClusterError;
use rt_types::cluster::{ClusterSettingsPatch, NodePatch, NodeRole, NodeState, NodeView};

fn node(id: &str, role: NodeRole) -> NodeView {
    NodeView {
        id: id.to_string(),
        name: id.to_string(),
        advertise_addr: format!("{id}.example.com:7946"),
        region: Some("eu".into()),
        zone: Some("a".into()),
        role,
        state: NodeState::Up,
        priority: 10,
        weight: 100,
        is_leader: false,
        version: "t".to_string(),
        protocol_version: 1,
        last_heartbeat_ms: None,
        rtt_ms: None,
        repl_lag_secs: Some(3.0),
        cpu_pct: None,
        mem_pct: None,
    }
}

#[test]
fn error_codes_are_stable() {
    let cases: Vec<(ClusterError, &str)> = vec![
        (ClusterError::NotEnabled, "cluster_not_enabled"),
        (ClusterError::AlreadyMember, "cluster_already_member"),
        (ClusterError::TokenMalformed, "join_token_malformed"),
        (ClusterError::TokenExpired, "join_token_expired"),
        (ClusterError::TokenRejected, "join_token_rejected"),
        (ClusterError::CaMismatch, "cluster_ca_mismatch"),
        (ClusterError::Unreachable("x".into()), "cluster_unreachable"),
        (ClusterError::NotLeader { leader: None }, "not_leader"),
        (ClusterError::NoQuorum, "no_quorum"),
        (ClusterError::UnknownNode("x".into()), "node_not_found"),
        (ClusterError::Invalid("x".into()), "validation_failed"),
        (ClusterError::ConfirmMismatch, "confirmation_mismatch"),
        (ClusterError::Protocol(9), "cluster_protocol_mismatch"),
        (ClusterError::Internal("x".into()), "internal"),
        (ClusterError::Io(std::io::Error::other("x")), "internal"),
    ];
    for (e, code) in cases {
        assert_eq!(e.code(), code, "{e}");
    }
}

#[test]
fn command_display_names_variant_only() {
    let cmds = vec![
        (
            RaftCommand::AddNode {
                node: node("a", NodeRole::Voter),
            },
            "AddNode",
        ),
        (RaftCommand::RemoveNode { node_id: "a".into() }, "RemoveNode"),
        (
            RaftCommand::PatchNode {
                node_id: "a".into(),
                patch: NodePatch::default(),
            },
            "PatchNode",
        ),
        (
            RaftCommand::PutSettings {
                patch: ClusterSettingsPatch::default(),
            },
            "PutSettings",
        ),
        (
            RaftCommand::AddJoinToken {
                hash: [7; 32],
                role: NodeRole::Voter,
                expires_at: 1,
            },
            "AddJoinToken",
        ),
        (
            RaftCommand::BurnJoinToken {
                hash: [7; 32],
                now_secs: 1,
            },
            "BurnJoinToken",
        ),
        (RaftCommand::BumpEpoch { leader: "a".into() }, "BumpEpoch"),
    ];
    for (c, name) in cmds {
        assert_eq!(c.to_string(), name);
    }
}

#[test]
fn reply_round_trips_through_results() {
    let errs = vec![
        ClusterError::Invalid("bad".into()),
        ClusterError::UnknownNode("n".into()),
        ClusterError::TokenRejected,
        ClusterError::TokenExpired,
    ];
    for e in errs {
        let code = e.code();
        let back = Reply::from(Err(e)).into_result().unwrap_err();
        assert_eq!(back.code(), code);
    }
    assert!(Reply::from(Ok(())).into_result().is_ok());
    let failed = Reply::from(Err(ClusterError::NoQuorum)).into_result().unwrap_err();
    assert_eq!(failed.code(), "internal");
    assert_eq!(
        Reply::Failed("boom".into()).into_result().unwrap_err().to_string(),
        "boom"
    );
}

#[test]
fn restore_rejects_corrupt_and_future_snapshots() {
    assert_eq!(StateMachine::restore(b"not json").unwrap_err().code(), "internal");
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode {
        node: node("a", NodeRole::Voter),
    })
    .unwrap();
    let mut v: serde_json::Value = serde_json::from_slice(&sm.snapshot()).unwrap();
    v["v"] = 999.into();
    let err = StateMachine::restore(&serde_json::to_vec(&v).unwrap()).unwrap_err();
    assert!(err.to_string().contains("999"), "{err}");
    // the untouched snapshot restores to the same state
    assert_eq!(StateMachine::restore(&sm.snapshot()).unwrap(), sm);
}

#[test]
fn patch_clears_labels_drains_and_witness_drops_lag() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode {
        node: node("a", NodeRole::Voter),
    })
    .unwrap();
    sm.apply(RaftCommand::AddNode {
        node: node("b", NodeRole::Replica),
    })
    .unwrap();
    let patch = |p: NodePatch| RaftCommand::PatchNode {
        node_id: "b".into(),
        patch: p,
    };
    sm.apply(patch(NodePatch {
        region: Some(String::new()),
        zone: Some(String::new()),
        drain: Some(true),
        ..NodePatch::default()
    }))
    .unwrap();
    let b = sm.node("b").unwrap();
    assert_eq!(
        (b.region.clone(), b.zone.clone(), b.state),
        (None, None, NodeState::Draining)
    );
    sm.apply(patch(NodePatch {
        drain: Some(false),
        role: Some(NodeRole::Witness),
        ..NodePatch::default()
    }))
    .unwrap();
    let b = sm.node("b").unwrap();
    assert_eq!(
        (b.state, b.role, b.repl_lag_secs),
        (NodeState::Up, NodeRole::Witness, None)
    );
    assert_eq!(
        sm.apply(patch(NodePatch {
            weight: Some(101),
            ..NodePatch::default()
        }))
        .unwrap_err()
        .code(),
        "validation_failed"
    );
    assert_eq!(
        sm.apply(RaftCommand::AddNode {
            node: node("a", NodeRole::Voter)
        })
        .unwrap_err()
        .code(),
        "validation_failed"
    );
    assert_eq!(
        sm.apply(RaftCommand::AddNode {
            node: node("", NodeRole::Voter)
        })
        .unwrap_err()
        .code(),
        "validation_failed"
    );
    sm.apply(RaftCommand::RemoveNode { node_id: "b".into() }).unwrap();
    assert!(sm.is_revoked("b"));
    assert!(sm.node("b").is_none());
    sm.apply(RaftCommand::BumpEpoch { leader: "a".into() }).unwrap();
    assert_eq!(sm.leader(), Some("a"));
    assert!(sm.nodes().iter().any(|n| n.id == "a" && n.is_leader));
}
