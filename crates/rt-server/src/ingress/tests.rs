use super::*;

#[test]
fn targets_reject_public_dns_credentials_redirectable_paths_and_plaintext() {
    for url in [
        "http://127.0.0.1:5555",
        "https://example.com",
        "https://8.8.8.8",
        "https://user@127.0.0.1",
        "https://127.0.0.1/v3",
        "https://127.0.0.1/?x=1",
    ] {
        assert!(target_url(url).is_err(), "{url}");
    }
    for url in [
        "https://127.0.0.1:5556",
        "https://10.0.0.2:6443/",
        "https://[fd00::1]:6443/",
    ] {
        assert!(target_url(url).is_ok(), "{url}");
    }
}

#[test]
fn updates_are_generation_fenced_and_allowlist_only() {
    let instances = vec![json!({"node_id":"n1","address":"10.0.0.2","enabled":true})];
    let mut state = initial_state(&instances);
    assert_eq!(
        update_state(
            &mut state,
            &instances,
            &json!({"node_id":"n1","enabled":false,"generation":1})
        )
        .unwrap_err()
        .to_string(),
        "stale_generation"
    );
    assert_eq!(
        update_state(
            &mut state,
            &instances,
            &json!({"node_id":"https://8.8.8.8","enabled":false,"generation":0})
        )
        .unwrap_err()
        .to_string(),
        "invalid_instance"
    );
    update_state(
        &mut state,
        &instances,
        &json!({"node_id":"n1","enabled":false,"generation":0}),
    )
    .unwrap();
    assert_eq!(state["generation"], 1);
    assert_eq!(state["instances"][0]["enabled"], false);
    assert!(update_state(
        &mut state,
        &instances,
        &json!({"node_id":"n1","enabled":true,"generation":0})
    )
    .is_err());
}

#[test]
fn ownership_names_are_injective_and_preserve_unowned_entries() {
    assert_ne!(server_name("a-b"), server_name("a_b"));
    let desired = json!({"name":server_name("n1"),"address":"10.0.0.2","port":443,"disabled":false,"check":"enabled"});
    assert!(matches_server(&desired, &desired));
    let changed = json!({"name":server_name("n1"),"address":"10.0.0.3","port":443,"disabled":false,"check":"enabled"});
    assert!(
        !matches_server(&changed, &desired),
        "rollback must not overwrite concurrent edits"
    );
}

#[test]
fn durable_state_survives_restart_and_refuses_nonprivate_files() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ingress.state.json");
    let state = initial_state(&[]);
    durable(&path, &state).unwrap();
    assert_eq!(read_json(&path, true).unwrap(), state);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(read_json(&path, true).is_err());
}
