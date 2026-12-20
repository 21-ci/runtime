//! Quorum-committed service ownership. No process-local routing cache authorizes a cutover.
use crate::ClusterError;
use rt_types::{
    migration::{Migration, MigrationState, ServicePlacement},
    ServiceId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MigrationCommand {
    Start {
        migration: Migration,
    },
    Transition {
        id: String,
        expected_revision: u64,
        state: MigrationState,
        now_ms: i64,
        pause_ms: Option<u32>,
        error: Option<String>,
    },
    Configure {
        placement: ServicePlacement,
        expected_generation: u64,
    },
    /// Source has drained and durably revoked its write lease. This ACK must precede Flip.
    Revoke {
        service: ServiceId,
        generation: u64,
        owner: String,
    },
    Progress {
        id: String,
        expected_revision: u64,
        progress: rt_types::migration::MigrationProgress,
        now_ms: i64,
    },
    /// Quorum authorization to restore the source during a pre-cutover abort.
    Resume {
        id: String,
        expected_revision: u64,
    },
    Flip {
        id: String,
        expected_revision: u64,
        now_ms: i64,
    },
    /// The primary is down: promote one of its standbys. Revokes the old generation so the former
    /// primary cannot serve again unless a later placement hands the service back.
    Failover {
        service: ServiceId,
        expected_generation: u64,
        from: String,
        to: String,
    },
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationAuthority {
    placements: BTreeMap<ServiceId, ServicePlacement>,
    migrations: BTreeMap<String, Migration>,
    revoked: BTreeMap<ServiceId, u64>,
}
fn invalid(code: &str) -> ClusterError {
    ClusterError::Invalid(code.to_owned())
}
impl MigrationAuthority {
    pub fn active_migrations(&self) -> Vec<Migration> {
        self.migrations
            .values()
            .filter(|m| !m.state.terminal())
            .cloned()
            .collect()
    }

    pub fn placements(&self) -> Vec<ServicePlacement> {
        self.placements.values().cloned().collect()
    }
    pub fn placement(&self, service: ServiceId) -> Option<ServicePlacement> {
        self.placements.get(&service).cloned()
    }
    pub fn migration(&self, id: &str) -> Option<Migration> {
        self.migrations.get(id).cloned()
    }
    pub fn migrations(&self, service: ServiceId) -> Vec<Migration> {
        let mut out: Vec<_> = self
            .migrations
            .values()
            .filter(|m| m.service == service)
            .cloned()
            .collect();
        out.sort_by_key(|m| std::cmp::Reverse((m.started_at, m.id.clone())));
        out.truncate(20);
        out
    }
    pub fn revoked(&self, service: ServiceId, generation: u64) -> bool {
        self.revoked.get(&service) == Some(&generation)
    }
    pub fn apply(&mut self, change: MigrationCommand, default_primary: Option<&str>) -> Result<(), ClusterError> {
        use MigrationCommand::*;
        match change {
            Start { migration: m } => {
                if let Some(existing) = self.migrations.get(&m.id) {
                    return if existing == &m {
                        Ok(())
                    } else {
                        Err(invalid("migration_id_conflict"))
                    };
                }
                if self
                    .migrations
                    .values()
                    .any(|v| v.service == m.service && !v.state.terminal())
                {
                    return Err(invalid("migration_in_progress"));
                }
                let p = self.placements.get(&m.service);
                let generation = p.map_or(0, |p| p.gen);
                let primary = p.map(|p| p.primary.as_str()).or(default_primary);
                if generation != m.expected_generation || primary != Some(m.from.as_str()) {
                    return Err(invalid("placement_changed"));
                }
                if p.is_some_and(|p| p.pinned) {
                    return Err(invalid("service_pinned"));
                }
                if m.from == m.to || m.state != MigrationState::Pending || m.revision != 0 {
                    return Err(invalid("invalid_migration"));
                }
                self.migrations.insert(m.id.clone(), m);
                Ok(())
            }
            Transition {
                id,
                expected_revision,
                state,
                now_ms,
                pause_ms,
                error,
            } => {
                let m = self
                    .migrations
                    .get_mut(&id)
                    .ok_or_else(|| invalid("migration_not_found"))?;
                if m.revision != expected_revision {
                    return Err(invalid("migration_revision_changed"));
                }
                // Only Flip may enter Flipping: it updates ownership in the same log entry.
                if state == MigrationState::Flipping || !m.state.permits(state) {
                    return Err(invalid("invalid_migration_transition"));
                }
                m.state = state;
                m.revision += 1;
                m.updated_at = now_ms;
                if pause_ms.is_some() {
                    m.pause_ms = pause_ms;
                }
                m.error = error;
                // Reopening after an abort requires a new authorized owner lease, not a local timer.
                if state == MigrationState::Aborted {
                    self.revoked.remove(&m.service);
                }
                Ok(())
            }
            Configure {
                placement,
                expected_generation,
            } => {
                let generation = self.placements.get(&placement.service).map_or(0, |p| p.gen);
                if generation != expected_generation || placement.gen != generation {
                    return Err(invalid("placement_changed"));
                }
                if self
                    .migrations
                    .values()
                    .any(|m| m.service == placement.service && !m.state.terminal())
                {
                    return Err(invalid("migration_in_progress"));
                }
                if self
                    .placements
                    .get(&placement.service)
                    .map(|p| p.primary.as_str())
                    .or(default_primary)
                    != Some(placement.primary.as_str())
                {
                    return Err(invalid("placement_changed"));
                }
                self.placements.insert(placement.service, placement);
                Ok(())
            }
            Revoke {
                service,
                generation,
                owner,
            } => {
                let p = self.placements.get(&service);
                if p.map_or(0, |p| p.gen) != generation
                    || p.map(|p| p.primary.as_str()).or(default_primary) != Some(owner.as_str())
                {
                    return Err(invalid("placement_changed"));
                }
                if !self
                    .migrations
                    .values()
                    .any(|m| m.service == service && m.state == MigrationState::FinalSync && m.from == owner)
                {
                    return Err(invalid("source_not_frozen"));
                }
                self.revoked.insert(service, generation);
                Ok(())
            }
            Progress {
                id,
                expected_revision,
                progress,
                now_ms,
            } => {
                let m = self
                    .migrations
                    .get_mut(&id)
                    .ok_or_else(|| invalid("migration_not_found"))?;
                if m.revision != expected_revision || m.state.terminal() || m.state == MigrationState::Flipping {
                    return Err(invalid("migration_revision_changed"));
                }
                m.progress = progress;
                m.updated_at = now_ms;
                m.revision += 1;
                Ok(())
            }
            Resume { id, expected_revision } => {
                let m = self.migrations.get(&id).ok_or_else(|| invalid("migration_not_found"))?;
                if m.state != MigrationState::Aborting || m.revision != expected_revision {
                    return Err(invalid("invalid_migration_transition"));
                }
                self.revoked.remove(&m.service);
                Ok(())
            }
            Failover {
                service,
                expected_generation,
                from,
                to,
            } => {
                let p = self
                    .placements
                    .get(&service)
                    .ok_or_else(|| invalid("placement_changed"))?;
                if p.gen != expected_generation || p.primary != from || !p.standbys.contains(&to) {
                    return Err(invalid("placement_changed"));
                }
                if p.pinned {
                    return Err(invalid("service_pinned"));
                }
                if self
                    .migrations
                    .values()
                    .any(|m| m.service == service && !m.state.terminal())
                {
                    return Err(invalid("migration_in_progress"));
                }
                let generation = p.gen.checked_add(1).ok_or_else(|| invalid("generation_exhausted"))?;
                let mut standbys = p.standbys.clone();
                standbys.retain(|n| n != &to);
                standbys.push(from.clone());
                let pinned = p.pinned;
                self.revoked.insert(service, p.gen);
                self.placements.insert(
                    service,
                    ServicePlacement {
                        service,
                        primary: to,
                        standbys,
                        gen: generation,
                        pinned,
                    },
                );
                Ok(())
            }
            Flip {
                id,
                expected_revision,
                now_ms,
            } => {
                let m = self.migrations.get(&id).ok_or_else(|| invalid("migration_not_found"))?;
                if m.revision != expected_revision || m.state != MigrationState::FinalSync {
                    return Err(invalid("invalid_migration_transition"));
                }
                let p = self.placements.get(&m.service);
                if p.map_or(0, |p| p.gen) != m.expected_generation
                    || p.map(|p| p.primary.as_str()).or(default_primary) != Some(m.from.as_str())
                {
                    return Err(invalid("placement_changed"));
                }
                if !self.revoked(m.service, m.expected_generation) {
                    return Err(invalid("source_not_fenced"));
                }
                let mut standbys = p.map_or_else(Vec::new, |p| p.standbys.clone());
                standbys.retain(|n| n != &m.to);
                if !standbys.contains(&m.from) {
                    standbys.push(m.from.clone());
                }
                let generation = m
                    .expected_generation
                    .checked_add(1)
                    .ok_or_else(|| invalid("generation_exhausted"))?;
                let pinned = p.is_some_and(|p| p.pinned);
                self.placements.insert(
                    m.service,
                    ServicePlacement {
                        service: m.service,
                        primary: m.to.clone(),
                        standbys,
                        gen: generation,
                        pinned,
                    },
                );
                let m = self.migrations.get_mut(&id).expect("migration exists");
                m.state = MigrationState::Flipping;
                m.revision += 1;
                m.updated_at = now_ms;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[path = "migration_tests.rs"]
mod tests;
