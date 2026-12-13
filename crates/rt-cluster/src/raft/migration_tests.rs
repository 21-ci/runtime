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
fn placement_configuration_fences_changes_and_pinned_migrations() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    let mut placement = ServicePlacement {
        service,
        primary: "a".into(),
        standbys: vec!["b".into(), "c".into()],
        gen: 0,
        pinned: true,
    };
    let configure = |placement: ServicePlacement, expected_generation| MigrationCommand::Configure {
        placement,
        expected_generation,
    };
    a.apply(configure(placement.clone(), 0), Some("a")).unwrap();
    assert_eq!(a.placements(), [placement.clone()]);
    let before = a.clone();
    assert!(matches!(
        a.apply(MigrationCommand::Start { migration: pending(service) }, Some("a")),
        Err(ClusterError::Invalid(code)) if code == "service_pinned"
    ));
    assert!(a.apply(configure(placement.clone(), 1), Some("a")).is_err());
    let mut stale = placement.clone();
    stale.gen = 1;
    assert!(a.apply(configure(stale, 0), Some("a")).is_err());
    let mut wrong_owner = placement.clone();
    wrong_owner.primary = "b".into();
    assert!(a.apply(configure(wrong_owner, 0), Some("a")).is_err());
    assert_eq!(a, before);

    placement.pinned = false;
    a.apply(configure(placement.clone(), 0), Some("a")).unwrap();
    a.apply(
        MigrationCommand::Start {
            migration: pending(service),
        },
        Some("a"),
    )
    .unwrap();
    let before = a.clone();
    assert!(matches!(
        a.apply(configure(placement, 0), Some("a")),
        Err(ClusterError::Invalid(code)) if code == "migration_in_progress"
    ));
    assert_eq!(a, before);
}

#[test]
fn progress_is_revisioned_and_terminal_migrations_reject_updates() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    a.apply(
        MigrationCommand::Start {
            migration: pending(service),
        },
        Some("a"),
    )
    .unwrap();
    let progress = MigrationProgress {
        bytes_copied: 256,
        bytes_total: 1024,
        lag_bytes: 32,
        lag_ms: 5,
    };
    let update = |expected_revision| MigrationCommand::Progress {
        id: "migration-test".into(),
        expected_revision,
        progress: progress.clone(),
        now_ms: 10,
    };
    a.apply(update(0), Some("a")).unwrap();
    let m = a.migration("migration-test").unwrap();
    assert_eq!(m.progress, progress);
    assert_eq!((m.revision, m.updated_at), (1, 10));
    let before = a.clone();
    assert!(a.apply(update(0), Some("a")).is_err());
    assert_eq!(a, before);
    a.apply(
        MigrationCommand::Transition {
            id: m.id,
            expected_revision: m.revision,
            state: MigrationState::Failed,
            now_ms: 11,
            pause_ms: Some(17),
            error: Some("copy failed".into()),
        },
        Some("a"),
    )
    .unwrap();
    let m = a.migration("migration-test").unwrap();
    assert_eq!(m.pause_ms, Some(17));
    assert_eq!(m.error.as_deref(), Some("copy failed"));
    assert_eq!((m.revision, m.updated_at), (2, 11));
    assert!(a.active_migrations().is_empty());
    let before = a.clone();
    assert!(a.apply(update(2), Some("a")).is_err());
    assert_eq!(a, before);
    assert_eq!(a.migrations(service), [m]);
    assert!(a.migrations(ServiceId::new()).is_empty());
}

#[test]
fn migration_history_keeps_the_twenty_newest_in_deterministic_order() {
    let service = ServiceId::new();
    let mut a = MigrationAuthority::default();
    for index in 0..23 {
        let mut m = pending(service);
        m.id = format!("migration-{index:02}");
        m.started_at = index / 2;
        a.apply(MigrationCommand::Start { migration: m.clone() }, Some("a"))
            .unwrap();
        a.apply(
            MigrationCommand::Transition {
                id: m.id,
                expected_revision: 0,
                state: MigrationState::Failed,
                now_ms: 20,
                pause_ms: None,
                error: None,
            },
            Some("a"),
        )
        .unwrap();
    }
    let ids: Vec<_> = a.migrations(service).into_iter().map(|m| m.id).collect();
    let expected: Vec<_> = (3..23).rev().map(|index| format!("migration-{index:02}")).collect();
    assert_eq!(ids, expected);
    assert!(a.active_migrations().is_empty());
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
