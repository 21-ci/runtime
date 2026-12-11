//! Failure detector (up / suspect / down) and the preferred-leader policy.

use std::collections::HashMap;

use rt_types::cluster::{ClusterSettings, NodeRole, NodeState, NodeView};

/// Maximum replication lag for a voter to be a leadership candidate.
const MAX_LEADER_LAG_SECS: f64 = 1.0;

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Load {
    pub cpu_pct: f64,
    pub mem_pct: f64,
}

/// Last observation of a node.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub at_ms: i64,
    pub rtt_ms: Option<f64>,
    pub load: Load,
}

#[derive(Debug)]
pub struct FailureDetector {
    heartbeat_ms: i64,
    election_timeout_ms: i64,
    samples: HashMap<String, Sample>,
}

impl FailureDetector {
    pub fn new(heartbeat_ms: u32, election_timeout_ms: u32) -> Self {
        Self {
            heartbeat_ms: i64::from(heartbeat_ms),
            election_timeout_ms: i64::from(election_timeout_ms),
            samples: HashMap::new(),
        }
    }

    /// Record a heartbeat. An observation older than the stored one is ignored.
    pub fn observe(&mut self, node_id: &str, at_ms: i64, rtt_ms: Option<f64>, load: Load) {
        let sample = Sample { at_ms, rtt_ms, load };
        match self.samples.get_mut(node_id) {
            Some(cur) => {
                if at_ms >= cur.at_ms {
                    *cur = sample;
                }
            }
            None => {
                self.samples.insert(node_id.to_owned(), sample);
            }
        }
    }

    pub fn state(&self, node_id: &str, now_ms: i64) -> NodeState {
        let Some(s) = self.samples.get(node_id) else {
            return NodeState::Down;
        };
        let age = now_ms.saturating_sub(s.at_ms);
        if age < self.heartbeat_ms.saturating_mul(3) {
            NodeState::Up
        } else if age < self.election_timeout_ms {
            NodeState::Suspect
        } else {
            NodeState::Down
        }
    }

    pub fn sample(&self, node_id: &str) -> Option<Sample> {
        self.samples.get(node_id).copied()
    }

    /// Forget a node (removed from membership).
    pub fn forget(&mut self, node_id: &str) {
        self.samples.remove(node_id);
    }
}

/// Highest-priority Up voter caught up within 1 s; ties go to the lowest id; witnesses and
/// replicas never.
pub fn preferred_leader(nodes: &[NodeView], _settings: &ClusterSettings) -> Option<String> {
    nodes
        .iter()
        .filter(|n| {
            n.role == NodeRole::Voter
                && n.state == NodeState::Up
                && n.repl_lag_secs.is_some_and(|l| l <= MAX_LEADER_LAG_SECS)
        })
        .min_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)))
        .map(|n| n.id.clone())
}
