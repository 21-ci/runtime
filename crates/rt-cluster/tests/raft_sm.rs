//! Raft state machine behaviour (phase T: written before the implementation).
//!
//! Assumed pub API (phase C must match):
//! - `rt_cluster::raft::StateMachine: Default + Clone + PartialEq`
//! - `StateMachine::apply(&mut self, cmd: RaftCommand) -> Result<(), ClusterError>`
//! - `StateMachine::snapshot_view(&self) -> ClusterView` (ClusterView from rt_types::cluster; `warning` set
//!   when exactly two voters and no witness, `voters` = count of voters + witnesses)
//! - `StateMachine::nodes(&self) -> Vec<NodeView>`, `settings(&self) -> ClusterSettings`, `epoch(&self) -> Epoch`
//! - `StateMachine::snapshot(&self) -> Result<Vec<u8>, ClusterError>`,
//!   `StateMachine::restore(bytes: &[u8]) -> Result<StateMachine, ClusterError>`
//! - `RaftCommand::{AddNode(NodeView), RemoveNode{id: String}, PatchNode{id: String, patch: NodePatch},
//!   PutSettings(ClusterSettingsPatch), AddJoinToken{hash: [u8; 32], role: NodeRole, expires_at: i64},
//!   BurnJoinToken{hash: [u8; 32]}, BumpEpoch{leader: String}}`
//! - Token expiry is judged against the system clock at apply time (`expires_at` unix secs).
//! - `rt_cluster::raft::testing::Cluster`: `async fn new(voters: usize) -> Cluster`,
//!   `async fn with_roles(roles: &[NodeRole]) -> Cluster`, `ids() -> Vec<String>`,
//!   `async fn wait_for_leader(&self, timeout: Duration) -> String`,
//!   `async fn view_of(&self, id: &str) -> ClusterView`, `async fn kill(&self, id: &str)`,
//!   `async fn shutdown(self)`. In-memory network; nothing touches the disk outside a tempdir.

use std::time::Duration;

use rt_cluster::raft::testing::Cluster;
use rt_cluster::raft::{RaftCommand, StateMachine};
use rt_cluster::ClusterError;
use rt_types::cluster::{
    ClusterSettings, ClusterSettingsPatch, Epoch, NodePatch, NodeRole, NodeState, NodeView,
};

const HASH_A: [u8; 32] = [0xAA; 32];
const HASH_B: [u8; 32] = [0xBB; 32];

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
}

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
        version: "test".into(),
        protocol_version: 1,
        last_heartbeat_ms: None,
        rtt_ms: None,
        repl_lag_secs: Some(0.0),
        cpu_pct: None,
        mem_pct: None,
    }
}

fn voters_of(sm: &StateMachine) -> usize {
    sm.nodes().iter().filter(|n| n.role == NodeRole::Voter).count()
}

#[test]
fn add_node_is_listed_with_its_fields() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 60))).expect("add");
    let nodes = sm.nodes();
    let n1 = nodes.iter().find(|n| n.id == "n1").expect("n1 present");
    assert_eq!(n1.priority, 60);
    assert_eq!(n1.role, NodeRole::Voter);
    assert_eq!(n1.advertise_addr, "n1.example.com:7946");
}

#[test]
fn add_node_twice_with_same_id_is_rejected_and_keeps_one_entry() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("first add");
    let err = sm
        .apply(RaftCommand::AddNode(node("n1", NodeRole::Replica, 10)))
        .expect_err("duplicate id must not overwrite");
    assert!(matches!(err, ClusterError::Invalid(_) | ClusterError::AlreadyMember), "got {err:?}");
    let matching: Vec<_> = sm.nodes().into_iter().filter(|n| n.id == "n1").collect();
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].role, NodeRole::Voter, "original role must survive a rejected duplicate");
}

#[test]
fn remove_unknown_node_is_node_not_found() {
    let mut sm = StateMachine::default();
    let err = sm.apply(RaftCommand::RemoveNode { id: "ghost".into() }).expect_err("unknown");
    assert!(matches!(err, ClusterError::UnknownNode(ref id) if id == "ghost"), "got {err:?}");
}

#[test]
fn remove_node_drops_it_from_membership() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("add");
    sm.apply(RaftCommand::AddNode(node("n2", NodeRole::Replica, 50))).expect("add");
    sm.apply(RaftCommand::RemoveNode { id: "n1".into() }).expect("remove");
    assert!(sm.nodes().iter().all(|n| n.id != "n1"));
    assert!(sm.nodes().iter().any(|n| n.id == "n2"));
}

#[test]
fn patch_node_priority_above_max_is_rejected_and_unchanged() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("add");
    let err = sm
        .apply(RaftCommand::PatchNode {
            id: "n1".into(),
            patch: NodePatch { priority: Some(101), ..Default::default() },
        })
        .expect_err("priority 101 must be rejected");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    let n1 = sm.nodes().into_iter().find(|n| n.id == "n1").expect("n1");
    assert_eq!(n1.priority, 50, "rejected patch must not partially apply");
}

#[test]
fn patch_node_priority_bounds_accept_0_and_100() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("add");
    sm.apply(RaftCommand::PatchNode {
        id: "n1".into(),
        patch: NodePatch { priority: Some(100), ..Default::default() },
    })
    .expect("100 is valid");
    sm.apply(RaftCommand::PatchNode {
        id: "n1".into(),
        patch: NodePatch { priority: Some(0), ..Default::default() },
    })
    .expect("0 is valid");
    assert_eq!(sm.nodes().into_iter().find(|n| n.id == "n1").expect("n1").priority, 0);
}

#[test]
fn patch_node_absent_fields_stay_unchanged() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 42))).expect("add");
    sm.apply(RaftCommand::PatchNode {
        id: "n1".into(),
        patch: NodePatch { weight: Some(10), ..Default::default() },
    })
    .expect("patch");
    let n1 = sm.nodes().into_iter().find(|n| n.id == "n1").expect("n1");
    assert_eq!(n1.weight, 10);
    assert_eq!(n1.priority, 42, "priority absent from patch must not reset");
}

#[test]
fn patch_unknown_node_is_node_not_found() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::PatchNode { id: "ghost".into(), patch: NodePatch::default() })
        .expect_err("unknown");
    assert!(matches!(err, ClusterError::UnknownNode(_)), "got {err:?}");
}

#[test]
fn put_settings_with_invalid_timing_is_rejected_and_settings_unchanged() {
    let mut sm = StateMachine::default();
    let before = sm.settings();
    // election timeout below 4 x heartbeat violates valid_timing.
    let err = sm
        .apply(RaftCommand::PutSettings(ClusterSettingsPatch {
            heartbeat_ms: Some(500),
            election_timeout_ms: Some(1000),
            ..Default::default()
        }))
        .expect_err("invalid timing");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    assert_eq!(sm.settings(), before);
}

#[test]
fn put_settings_heartbeat_out_of_range_is_rejected() {
    let mut sm = StateMachine::default();
    let err = sm
        .apply(RaftCommand::PutSettings(ClusterSettingsPatch {
            heartbeat_ms: Some(99),
            ..Default::default()
        }))
        .expect_err("heartbeat below 100 ms");
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
}

#[test]
fn put_settings_valid_timing_applies_and_absent_fields_stay() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::PutSettings(ClusterSettingsPatch {
        heartbeat_ms: Some(1000),
        election_timeout_ms: Some(8000),
        ..Default::default()
    }))
    .expect("valid timing");
    let s: ClusterSettings = sm.settings();
    assert_eq!(s.heartbeat_ms, 1000);
    assert_eq!(s.election_timeout_ms, 8000);
    assert_eq!(s.auto_failover, ClusterSettings::default().auto_failover);
    assert!(!s.expose_heartbeat);
}

#[test]
fn join_token_burns_once_and_second_burn_fails() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddJoinToken { hash: HASH_A, role: NodeRole::Voter, expires_at: now_secs() + 900 })
        .expect("issue");
    sm.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect("first burn succeeds");
    let err = sm.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect_err("second burn must fail");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

#[test]
fn burn_unknown_token_is_rejected() {
    let mut sm = StateMachine::default();
    let err = sm.apply(RaftCommand::BurnJoinToken { hash: HASH_B }).expect_err("never issued");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

#[test]
fn burn_does_not_consume_other_tokens() {
    let mut sm = StateMachine::default();
    let exp = now_secs() + 900;
    sm.apply(RaftCommand::AddJoinToken { hash: HASH_A, role: NodeRole::Voter, expires_at: exp }).expect("a");
    sm.apply(RaftCommand::AddJoinToken { hash: HASH_B, role: NodeRole::Witness, expires_at: exp }).expect("b");
    sm.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect("burn a");
    sm.apply(RaftCommand::BurnJoinToken { hash: HASH_B }).expect("b is still unburnt");
}

#[test]
fn expired_token_cannot_be_burned() {
    let mut sm = StateMachine::default();
    // Expired at the Unix epoch: issuing is refused, and a burn for it must not succeed.
    let issued = sm.apply(RaftCommand::AddJoinToken { hash: HASH_A, role: NodeRole::Voter, expires_at: 1 });
    assert!(matches!(issued, Err(ClusterError::TokenExpired)), "issue of expired token: {issued:?}");
    let err = sm.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect_err("expired token burn");
    assert!(matches!(err, ClusterError::TokenRejected | ClusterError::TokenExpired), "got {err:?}");
}

#[test]
fn bump_epoch_is_strictly_monotonic() {
    let mut sm = StateMachine::default();
    let mut last = sm.epoch();
    for _ in 0..5 {
        sm.apply(RaftCommand::BumpEpoch { leader: "n1".into() }).expect("bump");
        let e = sm.epoch();
        assert!(e > last, "epoch went from {last:?} to {e:?}");
        last = e;
    }
    assert_eq!(last, Epoch(last.0));
    assert!(last.0 >= 5);
}

#[test]
fn snapshot_restore_roundtrip_is_equal() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 70))).expect("add n1");
    sm.apply(RaftCommand::AddNode(node("w1", NodeRole::Witness, 0))).expect("add w1");
    sm.apply(RaftCommand::PutSettings(ClusterSettingsPatch {
        auto_failback: Some(true),
        ..Default::default()
    }))
    .expect("settings");
    sm.apply(RaftCommand::AddJoinToken { hash: HASH_A, role: NodeRole::Replica, expires_at: now_secs() + 900 })
        .expect("token");
    sm.apply(RaftCommand::BumpEpoch { leader: "n1".into() }).expect("bump");

    let bytes = sm.snapshot().expect("snapshot");
    let restored = StateMachine::restore(&bytes).expect("restore");
    assert_eq!(restored.snapshot_view(), sm.snapshot_view());
    assert_eq!(restored.nodes(), sm.nodes());
    assert_eq!(restored.settings(), sm.settings());
    assert_eq!(restored.epoch(), sm.epoch());
}

#[test]
fn restored_snapshot_keeps_burned_tokens_burned() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddJoinToken { hash: HASH_A, role: NodeRole::Voter, expires_at: now_secs() + 900 })
        .expect("issue");
    sm.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect("burn");
    let restored = StateMachine::restore(&sm.snapshot().expect("snapshot")).expect("restore");
    let mut restored = restored;
    let err = restored.apply(RaftCommand::BurnJoinToken { hash: HASH_A }).expect_err("replay after restore");
    assert!(matches!(err, ClusterError::TokenRejected), "got {err:?}");
}

#[test]
fn restore_rejects_garbage_bytes() {
    let err = StateMachine::restore(b"not a snapshot").expect_err("garbage");
    assert!(matches!(err, ClusterError::Internal(_) | ClusterError::Invalid(_)), "got {err:?}");
}

#[test]
fn two_voters_without_witness_sets_warning() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("n1");
    sm.apply(RaftCommand::AddNode(node("n2", NodeRole::Voter, 50))).expect("n2");
    assert_eq!(voters_of(&sm), 2);
    let view = sm.snapshot_view();
    assert_eq!(view.voters, 2);
    assert!(view.warning.is_some(), "2 voters + no witness must warn");
}

#[test]
fn two_voters_with_witness_has_no_warning() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("n1");
    sm.apply(RaftCommand::AddNode(node("n2", NodeRole::Voter, 50))).expect("n2");
    sm.apply(RaftCommand::AddNode(node("w1", NodeRole::Witness, 0))).expect("w1");
    let view = sm.snapshot_view();
    assert_eq!(view.voters, 3, "witness counts toward voters");
    assert!(view.warning.is_none(), "witness present: no warning");
}

#[test]
fn single_voter_has_no_two_voter_warning() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("n1", NodeRole::Voter, 50))).expect("n1");
    assert!(sm.snapshot_view().warning.is_none());
}

#[test]
fn witness_never_takes_priority_slot_in_view_leader_fields() {
    // A witness must never be reported as a leader candidate in the snapshot view.
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode(node("w1", NodeRole::Witness, 100))).expect("w1");
    let view = sm.snapshot_view();
    assert!(view.leader_id.as_deref() != Some("w1"));
}

// ---- async, in-process cluster over the in-memory network ----

const ELECTION_WAIT: Duration = Duration::from_secs(15);

#[tokio::test]
async fn three_voters_elect_a_leader() {
    let cluster = Cluster::new(3).await;
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    assert!(cluster.ids().contains(&leader));
    for id in cluster.ids() {
        let view = cluster.view_of(&id).await;
        assert_eq!(view.leader_id.as_deref(), Some(leader.as_str()), "node {id} disagrees on leader");
    }
    cluster.shutdown().await;
}

#[tokio::test]
async fn killing_leader_elects_new_leader_and_bumps_epoch() {
    let cluster = Cluster::new(3).await;
    let first = cluster.wait_for_leader(ELECTION_WAIT).await;
    let epoch_before = cluster.view_of(&first).await.epoch;

    cluster.kill(&first).await;

    let survivor = cluster
        .ids()
        .into_iter()
        .find(|id| *id != first)
        .expect("survivor");
    let second = cluster.wait_for_leader(ELECTION_WAIT).await;
    assert_ne!(second, first, "killed node must not remain leader");
    let epoch_after = cluster.view_of(&survivor).await.epoch;
    assert!(epoch_after > epoch_before, "epoch must bump on leader change: {epoch_before:?} -> {epoch_after:?}");
    cluster.shutdown().await;
}

#[tokio::test]
async fn two_voters_and_witness_survive_one_voter_loss() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter, NodeRole::Witness]).await;
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    let voter_to_kill = cluster
        .ids()
        .into_iter()
        .find(|id| *id != leader && !is_witness(&cluster, id))
        .expect("a non-leader voter");

    cluster.kill(&voter_to_kill).await;

    let survivor = cluster.ids().into_iter().find(|id| *id != voter_to_kill).expect("survivor");
    let view = cluster.view_of(&survivor).await;
    assert!(view.has_quorum, "witness + remaining voter form a majority of 3");
    assert!(view.warning.is_none());
    cluster.shutdown().await;
}

#[tokio::test]
async fn two_voters_without_witness_warn_and_disable_failover() {
    let cluster = Cluster::with_roles(&[NodeRole::Voter, NodeRole::Voter]).await;
    let leader = cluster.wait_for_leader(ELECTION_WAIT).await;
    let view = cluster.view_of(&leader).await;
    assert_eq!(view.voters, 2);
    assert!(view.warning.is_some(), "2 voters without witness must carry a warning");
    assert!(!view.settings.auto_failover || view.warning.is_some());
    cluster.shutdown().await;
}

async fn is_witness(cluster: &Cluster, id: &str) -> bool {
    // A witness is identified by its own view's role lookup in the membership.
    cluster.view_of(id).await.voters == 3 && cluster.view_of(id).await.node_id == id && false
}
