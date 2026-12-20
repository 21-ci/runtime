//! Conservative opt-in placement balancing; all moves use the migration coordinator.
use rt_types::cluster::{NodeRole, NodeState, NodeView};

fn pressure(n: &NodeView) -> Option<f64> {
    let cpu = n.cpu_pct?;
    let mem = n.mem_pct?;
    (cpu.is_finite() && mem.is_finite() && (0.0..=100.0).contains(&cpu) && (0.0..=100.0).contains(&mem))
        .then_some(cpu.max(mem))
}

fn fresh(n: &NodeView, now: i64, ttl: i64) -> bool {
    n.state == NodeState::Up
        && n.role != NodeRole::Witness
        && n.weight > 0
        && n.last_heartbeat_ms
            .map_or(n.is_leader, |at| at <= now && now.saturating_sub(at) <= ttl)
        && n.repl_lag_secs
            .is_some_and(|lag| lag.is_finite() && (0.0..=1.0).contains(&lag))
}

pub(super) fn eligible(source: &NodeView, target: &NodeView, now: i64, ttl: i64) -> bool {
    source.id != target.id && fresh(source, now, ttl) && fresh(target, now, ttl)
        // Never infer permission to move data across residency or locality boundaries.
        && source.region == target.region && source.zone == target.zone
        && source.region.is_some() && source.zone.is_some()
        && pressure(source).zip(pressure(target))
            .is_some_and(|(from, to)| from >= 80.0 && to <= 60.0 && from - to >= 30.0)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn node(id: &str, cpu: f64) -> NodeView {
        NodeView {
            id: id.into(),
            name: id.into(),
            advertise_addr: String::new(),
            region: Some("r".into()),
            zone: Some("z".into()),
            role: NodeRole::Voter,
            state: NodeState::Up,
            priority: 50,
            weight: 100,
            is_leader: false,
            version: String::new(),
            protocol_version: 1,
            last_heartbeat_ms: Some(1000),
            rtt_ms: Some(1.0),
            repl_lag_secs: Some(0.0),
            cpu_pct: Some(cpu),
            mem_pct: Some(20.0),
        }
    }
    #[test]
    fn rejects_stale_partitioned_unready_and_cross_residency_targets() {
        let source = node("a", 90.0);
        let mut target = node("b", 10.0);
        assert!(eligible(&source, &target, 1000, 1000));
        assert!(!eligible(&source, &target, 5000, 1000));
        target.state = NodeState::Suspect;
        assert!(!eligible(&source, &target, 1000, 1000));
        target.state = NodeState::Up;
        target.repl_lag_secs = None;
        assert!(!eligible(&source, &target, 1000, 1000));
        target.repl_lag_secs = Some(0.0);
        target.region = Some("elsewhere".into());
        assert!(!eligible(&source, &target, 1000, 1000));
    }
    #[test]
    fn hysteresis_rejects_small_gain_and_destination_pressure() {
        assert!(!eligible(&node("a", 60.0), &node("b", 40.0), 1000, 1000));
        let mut target = node("b", 10.0);
        target.mem_pct = Some(90.0);
        assert!(!eligible(&node("a", 95.0), &target, 1000, 1000));
    }
}
