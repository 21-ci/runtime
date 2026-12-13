//! Raft state machine tests (phase T: written before the implementation, expected to fail until phase C).
//!
//! Assumed pub API (the implementation must match it):
//! - `rt_cluster::raft::{RaftCommand, StateMachine}`
//! - `RaftCommand::AddNode { node: NodeView }`
//! - `RaftCommand::RemoveNode { node_id: String }`
//! - `RaftCommand::PatchNode { node_id: String, patch: NodePatch }`
//! - `RaftCommand::PutSettings { patch: ClusterSettingsPatch }`
//! - `RaftCommand::AddJoinToken { hash: [u8; 32], role: NodeRole, expires_at: i64 }`
//! - `RaftCommand::BurnJoinToken { hash: [u8; 32], now_secs: i64 }`
//! - `RaftCommand::BumpEpoch { leader: String }`
//! - `StateMachine: Default + Debug + PartialEq`
//! - `StateMachine::apply(&mut self, cmd: RaftCommand) -> Result<(), ClusterError>`
//! - `StateMachine::snapshot_view(&self, node_id: &str) -> ClusterView`
//!   (`warning` is `Some` iff exactly two voters and no witness)
//! - `StateMachine::snapshot(&self) -> Vec<u8>`; `StateMachine::restore(bytes: &[u8]) -> Result<StateMachine, ClusterError>`
//! - `StateMachine::nodes(&self) -> Vec<NodeView>` (sorted by id), `StateMachine::epoch(&self) -> Epoch`
//! - `rt_cluster::raft::testing::Cluster`:
//!   `Cluster::with_roles(roles: &[NodeRole]) -> Cluster` (node ids `n1`..`nN`), `ids(&self) -> Vec<String>`,
//!   `async wait_for_leader(&self, timeout: Duration) -> String` (panics on timeout),
//!   `async kill(&self, id: &str)`, `async view(&self, id: &str) -> ClusterView`, `async shutdown(self)`.

use std::time::Duration;

use rt_cluster::raft::testing::Cluster;
use rt_cluster::raft::{RaftCommand, StateMachine};
use rt_cluster::token::{new_secret, secret_hash};
use rt_cluster::ClusterError;
use rt_types::cluster::{ClusterSettings, ClusterSettingsPatch, Epoch, NodePatch, NodeRole, NodeState, NodeView};

fn node(id: &str, role: NodeRole, priority: u8) -> NodeView {
    NodeView {
        id: id.to_string(),
        name: format!("name-{id}"),
        advertise_addr: format!("{id}.example.com:7946"),
        region: None,
        zone: None,
        role,
        state: NodeState::Up,
        priority,
        weight: 100,
        is_leader: false,
        version: "test".to_string(),
        protocol_version: 1,
        last_heartbeat_ms: None,
        rtt_ms: None,
        repl_lag_secs: None,
        cpu_pct: None,
        mem_pct: None,
    }
}

fn add(sm: &mut StateMachine, id: &str, role: NodeRole, priority: u8) {
    sm.apply(RaftCommand::AddNode {
        node: node(id, role, priority),
    })
    .expect("add node must succeed");
}

#[test]
fn placement_targets_require_live_non_witness_members_and_survive_snapshot() {
    use rt_cluster::raft::migration::MigrationCommand;
    use rt_types::migration::ServicePlacement;
    use rt_types::ServiceId;

    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    add(&mut sm, "b", NodeRole::Voter, 50);
    add(&mut sm, "witness", NodeRole::Witness, 50);
    for (id, state) in [("draining", NodeState::Draining), ("left", NodeState::Left)] {
        let mut member = node(id, NodeRole::Voter, 50);
        member.state = state;
        sm.apply(RaftCommand::AddNode { node: member }).unwrap();
    }
    sm.apply(RaftCommand::BumpEpoch { leader: "a".into() }).unwrap();
    let service = ServiceId::new();
    let placement = ServicePlacement {
        service,
        primary: "a".into(),
        standbys: vec!["b".into()],
        gen: 0,
        pinned: false,
    };
    for target in ["missing", "witness", "draining", "left"] {
        let mut rejected = placement.clone();
        rejected.standbys.push(target.into());
        let before = sm.clone();
        let error = sm
            .apply(RaftCommand::Migration {
                change: MigrationCommand::Configure {
                    placement: rejected,
                    expected_generation: 0,
                },
            })
            .unwrap_err();
        if target == "missing" {
            assert!(matches!(error, ClusterError::UnknownNode(id) if id == target));
        } else {
            assert!(matches!(error, ClusterError::Invalid(code) if code == "invalid_target"));
        }
        assert_eq!(sm, before);
    }
    sm.apply(RaftCommand::Migration {
        change: MigrationCommand::Configure {
            placement: placement.clone(),
            expected_generation: 0,
        },
    })
    .unwrap();
    assert_eq!(sm.migrations().placement(service), Some(placement.clone()));
    let restored = StateMachine::restore(&sm.snapshot()).unwrap();
    assert_eq!(restored.migrations().placement(service), Some(placement));
    assert_eq!(restored, sm);
}

// ---------- membership ----------

#[test]
fn add_node_appears_in_nodes_and_view_voter_count() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    add(&mut sm, "w", NodeRole::Witness, 0);

    let ids: Vec<String> = sm.nodes().into_iter().map(|n| n.id).collect();
    assert_eq!(ids, vec!["a".to_string(), "w".to_string()]);

    let view = sm.snapshot_view("a");
    assert_eq!(view.node_id, "a");
    assert_eq!(view.voters, 2, "witnesses count as voters for quorum");
}

#[test]
fn add_duplicate_node_is_rejected_and_keeps_original() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 40);
    let err = sm
        .apply(RaftCommand::AddNode {
            node: node("a", NodeRole::Replica, 90),
        })
        .expect_err("duplicate id must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    let a = sm.nodes().into_iter().find(|n| n.id == "a").expect("a still present");
    assert_eq!(a.role, NodeRole::Voter);
    assert_eq!(a.priority, 40);
}

#[test]
fn add_node_with_priority_above_100_is_rejected() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::AddNode {
            node: node("a", NodeRole::Voter, 101),
        })
        .expect_err("priority 101 must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    assert!(sm.nodes().is_empty(), "rejected add must not leave a node behind");
}

#[test]
fn remove_unknown_node_is_node_not_found() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::RemoveNode {
            node_id: "ghost".to_string(),
        })
        .expect_err("removing unknown node must fail");
    assert!(
        matches!(&err, ClusterError::UnknownNode(id) if id == "ghost"),
        "got {err:?}"
    );
}

#[test]
fn remove_node_drops_it_from_membership() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    add(&mut sm, "b", NodeRole::Voter, 50);
    sm.apply(RaftCommand::RemoveNode {
        node_id: "b".to_string(),
    })
    .expect("remove");
    let ids: Vec<String> = sm.nodes().into_iter().map(|n| n.id).collect();
    assert_eq!(ids, vec!["a".to_string()]);
    assert_eq!(sm.snapshot_view("a").voters, 1);
}

#[test]
fn patch_node_applies_priority_weight_drain_and_role() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    sm.apply(RaftCommand::PatchNode {
        node_id: "a".to_string(),
        patch: NodePatch {
            priority: Some(90),
            weight: Some(0),
            drain: Some(true),
            ..Default::default()
        },
    })
    .expect("valid patch");
    let a = sm.nodes().into_iter().find(|n| n.id == "a").expect("a");
    assert_eq!(a.priority, 90);
    assert_eq!(a.weight, 0);
    assert_eq!(a.state, NodeState::Draining);
    assert_eq!(a.role, NodeRole::Voter, "absent role stays unchanged");
}

#[test]
fn patch_node_priority_above_100_is_rejected_and_state_untouched() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    let err = sm
        .apply(RaftCommand::PatchNode {
            node_id: "a".to_string(),
            patch: NodePatch {
                priority: Some(101),
                ..Default::default()
            },
        })
        .expect_err("priority 101 must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    let a = sm.nodes().into_iter().find(|n| n.id == "a").expect("a");
    assert_eq!(a.priority, 50);
}

#[test]
fn patch_unknown_node_is_node_not_found() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::PatchNode {
            node_id: "ghost".to_string(),
            patch: NodePatch {
                weight: Some(10),
                ..Default::default()
            },
        })
        .expect_err("patching unknown node must fail");
    assert!(matches!(err, ClusterError::UnknownNode(_)), "got {err:?}");
}

// ---------- settings ----------

#[test]
fn put_settings_with_invalid_timing_is_rejected_and_settings_unchanged() {
    let mut sm = StateMachine::default();
    let before: ClusterSettings = sm.snapshot_view("a").settings;
    // election timeout below 4 x heartbeat
    let err = sm
        .apply(RaftCommand::PutSettings {
            patch: ClusterSettingsPatch {
                heartbeat_ms: Some(1000),
                election_timeout_ms: Some(2000),
                ..Default::default()
            },
        })
        .expect_err("invalid timing must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    assert_eq!(sm.snapshot_view("a").settings, before);
}

#[test]
fn put_settings_with_heartbeat_out_of_range_is_rejected() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::PutSettings {
            patch: ClusterSettingsPatch {
                heartbeat_ms: Some(50),
                ..Default::default()
            },
        })
        .expect_err("heartbeat below 100 must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
}

#[test]
fn put_settings_valid_patch_applies_only_present_fields() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::PutSettings {
        patch: ClusterSettingsPatch {
            heartbeat_ms: Some(250),
            election_timeout_ms: Some(2000),
            auto_failback: Some(true),
            ..Default::default()
        },
    })
    .expect("valid timing");
    let s = sm.snapshot_view("a").settings;
    assert_eq!(s.heartbeat_ms, 250);
    assert_eq!(s.election_timeout_ms, 2000);
    assert!(s.auto_failback);
    assert_eq!(s.auto_failover, ClusterSettings::default().auto_failover);
    assert_eq!(s.expose_heartbeat, ClusterSettings::default().expose_heartbeat);
}

// ---------- join tokens ----------

#[test]
fn join_token_burn_is_single_use() {
    let mut sm = StateMachine::default();
    let hash = secret_hash(&new_secret());
    sm.apply(RaftCommand::AddJoinToken {
        hash,
        role: NodeRole::Voter,
        expires_at: 10_000,
    })
    .expect("add token");
    sm.apply(RaftCommand::BurnJoinToken { hash, now_secs: 100 })
        .expect("first burn succeeds");
    let err = sm
        .apply(RaftCommand::BurnJoinToken { hash, now_secs: 101 })
        .expect_err("second burn must fail");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

#[test]
fn burn_of_unknown_token_is_rejected() {
    let mut sm = StateMachine::default();
    let hash = secret_hash(&new_secret());
    let err = sm
        .apply(RaftCommand::BurnJoinToken { hash, now_secs: 100 })
        .expect_err("never-issued token must not burn");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

#[test]
fn expired_token_cannot_burn() {
    let mut sm = StateMachine::default();
    let hash = secret_hash(&new_secret());
    sm.apply(RaftCommand::AddJoinToken {
        hash,
        role: NodeRole::Replica,
        expires_at: 1_000,
    })
    .expect("add token");
    let err = sm
        .apply(RaftCommand::BurnJoinToken { hash, now_secs: 1_000 })
        .expect_err("token at expiry instant must not burn");
    assert!(matches!(err, ClusterError::TokenExpired), "got {err:?}");
    let err = sm
        .apply(RaftCommand::BurnJoinToken { hash, now_secs: 5_000 })
        .expect_err("token long after expiry must not burn");
    assert!(matches!(err, ClusterError::TokenExpired), "got {err:?}");
}

#[test]
fn burned_token_is_not_resurrected_by_snapshot_restore() {
    let mut sm = StateMachine::default();
    let hash = secret_hash(&new_secret());
    sm.apply(RaftCommand::AddJoinToken {
        hash,
        role: NodeRole::Voter,
        expires_at: 10_000,
    })
    .expect("add token");
    sm.apply(RaftCommand::BurnJoinToken { hash, now_secs: 1 })
        .expect("burn");
    let restored = StateMachine::restore(&sm.snapshot()).expect("restore");
    let mut restored = restored;
    let err = restored
        .apply(RaftCommand::BurnJoinToken { hash, now_secs: 2 })
        .expect_err("burned token must stay burned after restore");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

// ---------- epochs ----------

#[test]
fn bump_epoch_is_strictly_monotonic() {
    let mut sm = StateMachine::default();
    let mut last = sm.epoch();
    for _ in 0..5 {
        sm.apply(RaftCommand::BumpEpoch {
            leader: "a".to_string(),
        })
        .expect("bump");
        let now = sm.epoch();
        assert!(now > last, "epoch must strictly increase: {last:?} -> {now:?}");
        last = now;
    }
    assert_eq!(sm.snapshot_view("a").epoch, last);
}

#[test]
fn epoch_never_decreases_across_snapshot_restore() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::BumpEpoch {
        leader: "a".to_string(),
    })
    .expect("bump");
    sm.apply(RaftCommand::BumpEpoch {
        leader: "b".to_string(),
    })
    .expect("bump");
    let before: Epoch = sm.epoch();
    let restored = StateMachine::restore(&sm.snapshot()).expect("restore");
    assert_eq!(restored.epoch(), before);
}

// ---------- snapshot ----------

#[test]
fn snapshot_restore_roundtrip_is_equal() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 70);
    add(&mut sm, "w", NodeRole::Witness, 0);
    sm.apply(RaftCommand::PutSettings {
        patch: ClusterSettingsPatch {
            auto_failover: Some(false),
            ..Default::default()
        },
    })
    .expect("settings");
    sm.apply(RaftCommand::BumpEpoch {
        leader: "a".to_string(),
    })
    .expect("bump");
    sm.apply(RaftCommand::AddJoinToken {
        hash: secret_hash("pending"),
        role: NodeRole::Replica,
        expires_at: 99_999,
    })
    .expect("token");

    let restored = StateMachine::restore(&sm.snapshot()).expect("restore");
    assert_eq!(restored, sm);
    assert_eq!(restored.snapshot_view("a"), sm.snapshot_view("a"));
}

#[test]
fn restore_rejects_garbage_bytes() {
    let err = StateMachine::restore(b"\x00not a snapshot").expect_err("garbage must fail");
    assert!(
        matches!(err, ClusterError::Internal(_) | ClusterError::Invalid(_)),
        "got {err:?}"
    );
}

// ---------- witness / warning ----------

#[test]
fn two_voters_without_witness_set_warning() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    add(&mut sm, "b", NodeRole::Voter, 50);
    let view = sm.snapshot_view("a");
    assert_eq!(view.voters, 2);
    assert!(view.warning.is_some(), "two voters without witness must warn");
}

#[test]
fn two_voters_plus_witness_has_no_warning() {
    let mut sm = StateMachine::default();
    add(&mut sm, "a", NodeRole::Voter, 50);
    add(&mut sm, "b", NodeRole::Voter, 50);
    add(&mut sm, "w", NodeRole::Witness, 0);
    let view = sm.snapshot_view("a");
    assert_eq!(view.voters, 3);
    assert!(view.warning.is_none(), "witness removes the two-voter hazard");
}

#[test]
fn witness_is_never_a_leader_candidate_in_state() {
    let mut sm = StateMachine::default();
    add(&mut sm, "w", NodeRole::Witness, 100);
    let w = sm.nodes().into_iter().find(|n| n.id == "w").expect("w");
    assert_eq!(w.role, NodeRole::Witness);
    assert!(w.repl_lag_secs.is_none(), "witnesses have no replication lag");
}

// ---------- async: in-process raft cluster ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_voters_elect_one_leader() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter, NodeRole::Voter]);
    let leader = cluster.wait_for_leader(Duration::from_secs(10)).await;
    assert!(cluster.ids().contains(&leader));
    for id in cluster.ids() {
        let view = cluster.view(&id).await;
        assert_eq!(
            view.leader_id.as_deref(),
            Some(leader.as_str()),
            "node {id} must agree on leader"
        );
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_kill_elects_new_leader_and_bumps_epoch() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter, NodeRole::Voter]);
    let old = cluster.wait_for_leader(Duration::from_secs(10)).await;
    let old_epoch = cluster.view(&old).await.epoch;

    cluster.kill(&old).await;

    let survivors: Vec<String> = cluster.ids().into_iter().filter(|id| *id != old).collect();
    let new = cluster.wait_for_leader(Duration::from_secs(15)).await;
    assert_ne!(new, old, "a killed leader cannot remain leader");
    assert!(survivors.contains(&new), "new leader must be a survivor");

    let new_epoch = cluster.view(&new).await.epoch;
    assert!(
        new_epoch > old_epoch,
        "epoch must bump on leader change: {old_epoch:?} -> {new_epoch:?}"
    );
    cluster.shutdown().await;
}

/// Failover must finish within twice the configured election timeout plus a small margin. The harness runs with
/// `election_timeout_ms = 300`; openraft waits its vote lease (`election_timeout_max`) plus a randomised timeout
/// before campaigning, so mapping the configured timeout onto `min = T, max = 2T` took 3T..4T (12–16 s live at 4 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leader_failover_finishes_within_twice_election_timeout() {
    const ELECTION_TIMEOUT: Duration = Duration::from_millis(300);
    let bound = ELECTION_TIMEOUT * 2 + Duration::from_millis(150);
    for _ in 0..3 {
        let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter, NodeRole::Witness]);
        let old = cluster.wait_for_leader(Duration::from_secs(10)).await;
        let started = std::time::Instant::now();
        cluster.kill(&old).await;
        let new = cluster.wait_for_leader(Duration::from_secs(15)).await;
        let took = started.elapsed();
        assert_ne!(new, old);
        assert!(took <= bound, "failover took {took:?}, bound {bound:?}");
        cluster.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_voters_plus_witness_survive_one_voter_loss() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter, NodeRole::Witness]);
    let leader = cluster.wait_for_leader(Duration::from_secs(10)).await;
    let witness_ids: Vec<String> = cluster
        .ids()
        .into_iter()
        .filter(|id| id.as_str() != leader.as_str())
        .collect();
    // kill the leader (a voter); the other voter + witness keep quorum
    cluster.kill(&leader).await;

    let new = cluster.wait_for_leader(Duration::from_secs(15)).await;
    assert_ne!(new, leader);
    let view = cluster.view(&new).await;
    assert!(view.has_quorum, "voter + witness out of three must keep quorum");
    assert!(view.warning.is_none(), "witness present: no two-voter warning");
    assert!(!witness_ids.is_empty());
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_voters_without_witness_expose_warning_in_view() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter]);
    let leader = cluster.wait_for_leader(Duration::from_secs(10)).await;
    for id in cluster.ids() {
        let view = cluster.view(&id).await;
        assert!(view.warning.is_some(), "node {id} must show the two-voter warning");
    }
    let view = cluster.view(&leader).await;
    assert_eq!(view.voters, 2);
    cluster.shutdown().await;
}
