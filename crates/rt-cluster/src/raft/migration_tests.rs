use super::*;
use rt_types::migration::{MigrationOptions, MigrationProgress};
fn pending(service: ServiceId) -> Migration {
    Migration {
        id: "migration-test".into(),
        service,
        from: "a".into(),
        to: "b".into(),
        state: MigrationState::Pending,
        revision: 0,
        expected_generation: 0,
        started_at: 1,
        updated_at: 1,
        opts: MigrationOptions::default(),
        progress: MigrationProgress::default(),
        pause_ms: None,
        error: None,
    }
}
fn transition(a: &mut MigrationAuthority, next: MigrationState) -> Result<(), ClusterError> {
    let m = a.migration("migration-test").unwrap();
    a.apply(
        MigrationCommand::Transition {
            id: m.id,
            expected_revision: m.revision,
            state: next,
            now_ms: 2,
            pause_ms: None,
            error: None,
        },
        Some("a"),
    )
}
#[test]
fn flip_requires_frozen_source_and_is_atomic() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    a.apply(
        MigrationCommand::Start {
            migration: pending(service),
        },
        Some("a"),
    )
    .unwrap();
    for state in [
        MigrationState::Preparing,
        MigrationState::CopyingData,
        MigrationState::CatchingUp,
        MigrationState::Warming,
        MigrationState::Freezing,
        MigrationState::FinalSync,
    ] {
        transition(&mut a, state).unwrap();
    }
    let m = a.migration("migration-test").unwrap();
    let flip = MigrationCommand::Flip {
        id: m.id,
        expected_revision: m.revision,
        now_ms: 3,
    };
    let before = a.clone();
    assert!(a.apply(flip.clone(), Some("a")).is_err());
    assert_eq!(a, before);
    assert!(transition(&mut a, MigrationState::Flipping).is_err());
    a.apply(
        MigrationCommand::Revoke {
            service,
            generation: 0,
            owner: "a".into(),
        },
        Some("a"),
    )
    .unwrap();
    a.apply(flip.clone(), Some("a")).unwrap();
    let p = a.placement(service).unwrap();
    assert_eq!(p.primary, "b");
    assert_eq!(p.gen, 1);
    assert_eq!(p.standbys, ["a"]);
    assert_eq!(a.migration("migration-test").unwrap().state, MigrationState::Flipping);
    assert!(a.apply(flip, Some("a")).is_err());
    assert!(transition(&mut a, MigrationState::Aborting).is_err());
    transition(&mut a, MigrationState::Committed).unwrap();
    assert!(transition(&mut a, MigrationState::Failed).is_err());
    let bytes = serde_json::to_vec(&a).unwrap();
    assert_eq!(serde_json::from_slice::<MigrationAuthority>(&bytes).unwrap(), a);
}
#[test]
fn source_resumption_requires_quorum_abort_authorization() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    a.apply(
        MigrationCommand::Start {
            migration: pending(service),
        },
        Some("a"),
    )
    .unwrap();
    for state in [
        MigrationState::Preparing,
        MigrationState::CopyingData,
        MigrationState::CatchingUp,
        MigrationState::Warming,
        MigrationState::Freezing,
        MigrationState::FinalSync,
    ] {
        transition(&mut a, state).unwrap();
    }
    a.apply(
        MigrationCommand::Revoke {
            service,
            generation: 0,
            owner: "a".into(),
        },
        Some("a"),
    )
    .unwrap();
    let current = a.migration("migration-test").unwrap();
    assert!(a
        .apply(
            MigrationCommand::Resume {
                id: current.id,
                expected_revision: current.revision
            },
            Some("a")
        )
        .is_err());
    assert!(a.revoked(service, 0));
    transition(&mut a, MigrationState::Aborting).unwrap();
    let current = a.migration("migration-test").unwrap();
    a.apply(
        MigrationCommand::Resume {
            id: current.id,
            expected_revision: current.revision,
        },
        Some("a"),
    )
    .unwrap();
    assert!(!a.revoked(service, 0));
    assert_eq!(a.migration("migration-test").unwrap().state, MigrationState::Aborting);
    let bytes = serde_json::to_vec(&a).unwrap();
    assert_eq!(serde_json::from_slice::<MigrationAuthority>(&bytes).unwrap(), a);
}

#[test]
fn competing_migration_and_stale_revision_leave_state_unchanged() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    let m = pending(service);
    a.apply(MigrationCommand::Start { migration: m.clone() }, Some("a"))
        .unwrap();
    a.apply(MigrationCommand::Start { migration: m.clone() }, Some("a"))
        .unwrap();
    let mut competing = m;
    competing.id = "competing".into();
    let before = a.clone();
    assert!(a
        .apply(MigrationCommand::Start { migration: competing }, Some("a"))
        .is_err());
    assert!(a
        .apply(
            MigrationCommand::Transition {
                id: "migration-test".into(),
                expected_revision: 10,
                state: MigrationState::Preparing,
                now_ms: 2,
                pause_ms: None,
                error: None
            },
            Some("a")
        )
        .is_err());
    assert_eq!(a, before);
    transition(&mut a, MigrationState::Aborting).unwrap();
    transition(&mut a, MigrationState::Aborted).unwrap();
    assert!(transition(&mut a, MigrationState::Preparing).is_err());
}
