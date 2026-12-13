//! Per-service migration and ownership wire contract.
use crate::ServiceId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationState {
    Pending,
    Preparing,
    CopyingData,
    CatchingUp,
    Warming,
    Freezing,
    FinalSync,
    Flipping,
    Committed,
    Aborting,
    Aborted,
    Failed,
}
impl MigrationState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Aborted | Self::Failed)
    }
    pub fn can_abort(self) -> bool {
        !matches!(
            self,
            Self::Flipping | Self::Committed | Self::Aborting | Self::Aborted | Self::Failed
        )
    }
    pub fn permits(self, next: Self) -> bool {
        use MigrationState::*;
        matches!(
            (self, next),
            (Pending, Preparing)
                | (Preparing, CopyingData)
                | (CopyingData, CatchingUp)
                | (CatchingUp, Warming)
                | (Warming, Freezing)
                | (Freezing, FinalSync)
                | (FinalSync, Flipping)
                | (Flipping, Committed)
                | (Aborting, Aborted)
        ) || (self.can_abort() && next == Aborting)
            || (!self.terminal() && next == Failed)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MigrationOptions {
    pub drain_timeout_ms: u32,
    pub max_hold_ms: u32,
    pub max_lag_bytes: u64,
    pub include_queues: bool,
    pub handoff: bool,
    pub dry_run: bool,
}
impl Default for MigrationOptions {
    fn default() -> Self {
        Self {
            drain_timeout_ms: 10_000,
            max_hold_ms: 2_000,
            max_lag_bytes: 1 << 20,
            include_queues: true,
            handoff: true,
            dry_run: false,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationRequest {
    pub to: String,
    #[serde(flatten)]
    pub opts: MigrationOptions,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationProgress {
    pub bytes_copied: u64,
    pub bytes_total: u64,
    pub lag_bytes: u64,
    pub lag_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migration {
    pub id: String,
    pub service: ServiceId,
    pub from: String,
    pub to: String,
    pub state: MigrationState,
    pub revision: u64,
    pub expected_generation: u64,
    pub started_at: i64,
    pub updated_at: i64,
    pub opts: MigrationOptions,
    pub progress: MigrationProgress,
    pub pause_ms: Option<u32>,
    pub error: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServicePlacement {
    pub service: ServiceId,
    pub primary: String,
    pub standbys: Vec<String>,
    pub gen: u64,
    pub pinned: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandbyState {
    Cold,
    Synced,
    Warm,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandbyStatus {
    pub node: String,
    pub state: StandbyState,
    pub lag_bytes: Option<u64>,
    pub lag_ms: Option<u64>,
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_transition_matches_the_state_table() {
        use MigrationState::*;
        let states = [
            Pending,
            Preparing,
            CopyingData,
            CatchingUp,
            Warming,
            Freezing,
            FinalSync,
            Flipping,
            Committed,
            Aborting,
            Aborted,
            Failed,
        ];
        for from in states {
            for to in states {
                let expected = match from {
                    Pending => matches!(to, Preparing | Aborting | Failed),
                    Preparing => matches!(to, CopyingData | Aborting | Failed),
                    CopyingData => matches!(to, CatchingUp | Aborting | Failed),
                    CatchingUp => matches!(to, Warming | Aborting | Failed),
                    Warming => matches!(to, Freezing | Aborting | Failed),
                    Freezing => matches!(to, FinalSync | Aborting | Failed),
                    FinalSync => matches!(to, Flipping | Aborting | Failed),
                    Flipping => matches!(to, Committed | Failed),
                    Aborting => matches!(to, Aborted | Failed),
                    Committed | Aborted | Failed => false,
                };
                assert_eq!(from.permits(to), expected, "{from:?} -> {to:?}");
            }
        }
    }
    #[test]
    fn request_options_default_without_changing_target() {
        let request: MigrationRequest = serde_json::from_str(r#"{"to":"target-node"}"#).unwrap();
        assert_eq!(request.to, "target-node");
        assert_eq!(request.opts, MigrationOptions::default());
        let request: MigrationRequest =
            serde_json::from_str(r#"{"to":"target-node","max_hold_ms":150,"handoff":false}"#).unwrap();
        assert_eq!(request.opts.max_hold_ms, 150);
        assert!(!request.opts.handoff);
    }
    #[test]
    fn irreversible_commit_boundary() {
        use MigrationState::*;
        let states = [
            Pending,
            Preparing,
            CopyingData,
            CatchingUp,
            Warming,
            Freezing,
            FinalSync,
            Flipping,
            Committed,
        ];
        for pair in states.windows(2) {
            assert!(pair[0].permits(pair[1]));
        }
        for (i, state) in states.iter().enumerate() {
            assert!(!state.permits(*state));
            assert_eq!(state.permits(Aborting), i < 7);
            for earlier in &states[..i] {
                assert!(!state.permits(*earlier));
            }
        }
        assert!(!Committed.permits(Failed));
        assert!(!Flipping.permits(Aborting));
        assert!(Aborting.permits(Aborted));
    }
}
