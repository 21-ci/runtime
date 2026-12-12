//! Failure detector and preferred-leader policy (contract: multi-node.md §5/§8, /tmp/contract-cluster.md).
//!
//! Assumed API (implemented in phase C):
//! - `FailureDetector::new(heartbeat_ms: u32, election_timeout_ms: u32) -> FailureDetector`
//! - `FailureDetector::observe(&mut self, node_id: &str, at_ms: i64, rtt_ms: Option<f64>, load: Load)`
//! - `FailureDetector::state(&self, node_id: &str, now_ms: i64) -> NodeState`
//! - `FailureDetector::sample(&self, node_id: &str) -> Option<Sample>` (last observation, for assertions)
//! - `pub struct Load { pub cpu_pct: f64, pub mem_pct: f64 }`
//! - `pub struct Sample { pub at_ms: i64, pub rtt_ms: Option<f64>, pub load: Load }`
//! - `preferred_leader(nodes: &[NodeView], settings: &ClusterSettings) -> Option<String>`

use rt_cluster::health::{preferred_leader, FailureDetector, Load};
use rt_types::cluster::{ClusterSettings, NodeRole, NodeState, NodeView};

const HB_MS: u32 = 500;
const ELECTION_MS: u32 = 4000;
const T0: i64 = 1_000_000;

fn detector() -> FailureDetector {
    FailureDetector::new(HB_MS, ELECTION_MS)
}

fn load(cpu: f64, mem: f64) -> Load {
    Load {
        cpu_pct: cpu,
        mem_pct: mem,
    }
}

fn node(id: &str, role: NodeRole, state: NodeState, priority: u8, lag: Option<f64>) -> NodeView {
    NodeView {
        id: id.to_string(),
        name: format!("name-{id}"),
        advertise_addr: format!("{id}.example.internal:7946"),
        region: None,
        zone: None,
        role,
        state,
        priority,
        weight: 100,
        is_leader: false,
        version: "test".to_string(),
        protocol_version: 1,
        last_heartbeat_ms: Some(T0),
        rtt_ms: Some(1.0),
        repl_lag_secs: lag,
        cpu_pct: Some(10.0),
        mem_pct: Some(10.0),
    }
}

// ---- Failure detector: liveness states -------------------------------------------------------

#[test]
fn unknown_node_is_down() {
    let fd = detector();
    assert_eq!(fd.state("never-seen", T0), NodeState::Down);
}

#[test]
fn node_is_up_strictly_below_three_heartbeats() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + 3 * HB_MS as i64 - 1), NodeState::Up);
}

#[test]
fn node_becomes_suspect_exactly_at_three_heartbeats() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + 3 * HB_MS as i64), NodeState::Suspect);
}

#[test]
fn node_stays_suspect_until_just_before_election_timeout() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + ELECTION_MS as i64 - 1), NodeState::Suspect);
}

#[test]
fn node_is_down_at_exactly_election_timeout() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + ELECTION_MS as i64), NodeState::Down);
}

#[test]
fn node_stays_down_long_after_election_timeout() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + 10 * ELECTION_MS as i64), NodeState::Down);
}

#[test]
fn fresh_heartbeat_restores_down_node_to_up() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + ELECTION_MS as i64), NodeState::Down);
    fd.observe("n1", T0 + ELECTION_MS as i64, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + ELECTION_MS as i64), NodeState::Up);
}

#[test]
fn heartbeat_resets_the_three_heartbeat_window() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    let refreshed = T0 + 2 * HB_MS as i64;
    fd.observe("n1", refreshed, Some(1.0), load(1.0, 1.0));
    // Measured from the refresh, not from the first observation.
    assert_eq!(fd.state("n1", refreshed + 3 * HB_MS as i64 - 1), NodeState::Up);
    assert_eq!(fd.state("n1", refreshed + 3 * HB_MS as i64), NodeState::Suspect);
}

#[test]
fn out_of_order_observation_does_not_regress_liveness() {
    let mut fd = detector();
    fd.observe("n1", T0 + 10_000, Some(1.0), load(1.0, 1.0));
    // A late-arriving older heartbeat must not move last-seen backwards.
    fd.observe("n1", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("n1", T0 + 10_000 + 3 * HB_MS as i64 - 1), NodeState::Up);
}

#[test]
fn nodes_are_tracked_independently() {
    let mut fd = detector();
    fd.observe("alive", T0 + ELECTION_MS as i64, Some(1.0), load(1.0, 1.0));
    fd.observe("silent", T0, Some(1.0), load(1.0, 1.0));
    assert_eq!(fd.state("alive", T0 + ELECTION_MS as i64), NodeState::Up);
    assert_eq!(fd.state("silent", T0 + ELECTION_MS as i64), NodeState::Down);
}

// ---- Failure detector: samples ---------------------------------------------------------------

#[test]
fn observe_records_rtt_and_load() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(12.5), load(37.0, 81.0));
    let s = fd.sample("n1").expect("sample recorded after observe");
    assert_eq!(s.at_ms, T0);
    assert_eq!(s.rtt_ms, Some(12.5));
    assert_eq!(s.load.cpu_pct, 37.0);
    assert_eq!(s.load.mem_pct, 81.0);
}

#[test]
fn newer_observation_replaces_rtt_and_load() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(12.5), load(37.0, 81.0));
    fd.observe("n1", T0 + HB_MS as i64, Some(3.0), load(5.0, 6.0));
    let s = fd.sample("n1").expect("sample recorded");
    assert_eq!(s.at_ms, T0 + HB_MS as i64);
    assert_eq!(s.rtt_ms, Some(3.0));
    assert_eq!(s.load.cpu_pct, 5.0);
    assert_eq!(s.load.mem_pct, 6.0);
}

#[test]
fn observation_without_rtt_records_none_not_stale_rtt() {
    let mut fd = detector();
    fd.observe("n1", T0, Some(12.5), load(1.0, 1.0));
    fd.observe("n1", T0 + HB_MS as i64, None, load(1.0, 1.0));
    let s = fd.sample("n1").expect("sample recorded");
    assert_eq!(s.rtt_ms, None);
}

#[test]
fn unknown_node_has_no_sample() {
    let fd = detector();
    assert!(fd.sample("never-seen").is_none());
}

// ---- Preferred leader ------------------------------------------------------------------------

#[test]
fn preferred_leader_picks_highest_priority_up_voter() {
    let nodes = vec![
        node("low", NodeRole::Voter, NodeState::Up, 10, Some(0.0)),
        node("high", NodeRole::Voter, NodeState::Up, 90, Some(0.2)),
        node("mid", NodeRole::Voter, NodeState::Up, 50, Some(0.1)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("high")
    );
}

#[test]
fn preferred_leader_ties_break_on_lowest_id() {
    let nodes = vec![
        node("zeta", NodeRole::Voter, NodeState::Up, 70, Some(0.0)),
        node("alpha", NodeRole::Voter, NodeState::Up, 70, Some(0.0)),
        node("mike", NodeRole::Voter, NodeState::Up, 70, Some(0.0)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("alpha")
    );
}

#[test]
fn preferred_leader_never_selects_witness_or_replica() {
    let nodes = vec![
        node("witness", NodeRole::Witness, NodeState::Up, 100, None),
        node("replica", NodeRole::Replica, NodeState::Up, 100, Some(0.0)),
        node("voter", NodeRole::Voter, NodeState::Up, 1, Some(0.0)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("voter")
    );
}

#[test]
fn preferred_leader_is_none_when_only_witnesses_and_replicas_are_up() {
    let nodes = vec![
        node("witness", NodeRole::Witness, NodeState::Up, 100, None),
        node("replica", NodeRole::Replica, NodeState::Up, 100, Some(0.0)),
    ];
    assert_eq!(preferred_leader(&nodes, &ClusterSettings::default()), None);
}

#[test]
fn preferred_leader_excludes_voter_lagging_more_than_one_second() {
    let nodes = vec![
        node("lagging", NodeRole::Voter, NodeState::Up, 100, Some(1.0001)),
        node("caught-up", NodeRole::Voter, NodeState::Up, 10, Some(0.5)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("caught-up")
    );
}

#[test]
fn preferred_leader_accepts_lag_of_exactly_one_second() {
    let nodes = vec![node("edge", NodeRole::Voter, NodeState::Up, 40, Some(1.0))];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("edge")
    );
}

#[test]
fn preferred_leader_excludes_voter_with_unknown_lag() {
    let nodes = vec![
        node("unknown-lag", NodeRole::Voter, NodeState::Up, 100, None),
        node("known", NodeRole::Voter, NodeState::Up, 5, Some(0.0)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("known")
    );
}

#[test]
fn preferred_leader_excludes_voter_with_nan_lag() {
    let nodes = vec![
        node("nan-lag", NodeRole::Voter, NodeState::Up, 100, Some(f64::NAN)),
        node("known", NodeRole::Voter, NodeState::Up, 5, Some(0.0)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("known")
    );
}

#[test]
fn preferred_leader_excludes_nodes_that_are_not_up() {
    let nodes = vec![
        node("suspect", NodeRole::Voter, NodeState::Suspect, 100, Some(0.0)),
        node("down", NodeRole::Voter, NodeState::Down, 100, Some(0.0)),
        node("draining", NodeRole::Voter, NodeState::Draining, 100, Some(0.0)),
        node("joining", NodeRole::Voter, NodeState::Joining, 100, Some(0.0)),
        node("left", NodeRole::Voter, NodeState::Left, 100, Some(0.0)),
        node("up", NodeRole::Voter, NodeState::Up, 1, Some(0.0)),
    ];
    assert_eq!(
        preferred_leader(&nodes, &ClusterSettings::default()).as_deref(),
        Some("up")
    );
}

#[test]
fn preferred_leader_is_none_when_no_candidate_is_eligible() {
    let nodes = vec![
        node("suspect", NodeRole::Voter, NodeState::Suspect, 100, Some(0.0)),
        node("lagging", NodeRole::Voter, NodeState::Up, 100, Some(5.0)),
        node("witness", NodeRole::Witness, NodeState::Up, 100, None),
    ];
    assert_eq!(preferred_leader(&nodes, &ClusterSettings::default()), None);
}

#[test]
fn preferred_leader_is_none_for_empty_membership() {
    assert_eq!(preferred_leader(&[], &ClusterSettings::default()), None);
}
