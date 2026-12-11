//! Join token contract: `rtc1.` + base64url(no pad) JSON of `JoinTokenBody`, single use,
//! TTL-checked by `check_fresh`, plus helpers for secrets and peer addresses.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rt_cluster::token::{check_fresh, decode, encode, new_secret, normalize_address, secret_hash};
use rt_cluster::ClusterError;
use rt_types::cluster::{JoinTokenBody, NodeRole, JOIN_TOKEN_PREFIX};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

fn secret32() -> String {
    URL_SAFE_NO_PAD.encode([7u8; 32])
}

fn valid_body() -> JoinTokenBody {
    JoinTokenBody {
        v: 1,
        cluster_id: "01HZCLUSTER0000000000000000".into(),
        seeds: vec!["10.0.0.1:7946".into()],
        ca_sha256: "a".repeat(64),
        secret: secret32(),
        role: NodeRole::Voter,
        expires_at: 2_000_000_000,
    }
}

/// Builds a raw token string from an arbitrary body, bypassing `encode`'s output.
fn raw(body: &JoinTokenBody) -> String {
    format!(
        "{JOIN_TOKEN_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(body).unwrap())
    )
}

fn assert_malformed(token: &str) {
    match decode(token) {
        Err(ClusterError::TokenMalformed) => {}
        other => panic!("expected TokenMalformed for {token:?}, got {other:?}"),
    }
}

fn assert_malformed_body(body: &JoinTokenBody) {
    assert_malformed(&raw(body));
}

// ---- encode / decode -------------------------------------------------------

#[test]
fn roundtrip_preserves_every_field() {
    for role in [NodeRole::Voter, NodeRole::Replica, NodeRole::Witness] {
        let mut body = valid_body();
        body.role = role;
        body.seeds = vec!["node.example.com:7000".into(), "[::1]:7946".into()];
        let token = encode(&body);
        assert!(token.starts_with(JOIN_TOKEN_PREFIX), "missing prefix: {token}");
        let decoded = decode(&token).expect("encoded token must decode");
        assert_eq!(decoded, body);
    }
}

#[test]
fn encoded_token_is_unpadded_base64url() {
    let token = encode(&valid_body());
    let payload = &token[JOIN_TOKEN_PREFIX.len()..];
    assert!(!payload.contains('='), "padding must not be present");
    assert!(
        payload
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
        "payload must be base64url: {payload}"
    );
}

#[test]
fn decode_rejects_missing_prefix() {
    let body = valid_body();
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&body).unwrap());
    assert_malformed(&payload);
}

#[test]
fn decode_rejects_wrong_prefix() {
    let token = encode(&valid_body());
    let payload = &token[JOIN_TOKEN_PREFIX.len()..];
    assert_malformed(&format!("rtc2.{payload}"));
    assert_malformed(&format!("rtc1{payload}"));
    assert_malformed(&format!("RTC1.{payload}"));
}

#[test]
fn decode_rejects_empty_string() {
    assert_malformed("");
    assert_malformed(JOIN_TOKEN_PREFIX);
}

#[test]
fn decode_rejects_bad_base64() {
    assert_malformed("rtc1.!!!not-base64!!!");
    assert_malformed("rtc1.abc def");
    assert_malformed("rtc1.eyJ2IjoxfQ+/");
}

#[test]
fn decode_rejects_padded_base64() {
    let token = encode(&valid_body());
    assert_malformed(&format!("{token}=="));
}

#[test]
fn decode_rejects_non_json_payload() {
    let payload = URL_SAFE_NO_PAD.encode(b"this is not json");
    assert_malformed(&format!("{JOIN_TOKEN_PREFIX}{payload}"));
}

#[test]
fn decode_rejects_oversized_token() {
    let mut body = valid_body();
    body.cluster_id = "x".repeat(5_000);
    let token = raw(&body);
    assert!(token.len() > 4 * 1024);
    assert_malformed(&token);
}

#[test]
fn decode_rejects_unknown_version() {
    for v in [0u32, 2, 99] {
        let mut body = valid_body();
        body.v = v;
        assert_malformed_body(&body);
    }
}

#[test]
fn decode_accepts_version_one() {
    let body = valid_body();
    assert_eq!(body.v, 1);
    assert_eq!(decode(&raw(&body)).unwrap(), body);
}

#[test]
fn decode_rejects_empty_seeds() {
    let mut body = valid_body();
    body.seeds.clear();
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_more_than_sixteen_seeds() {
    let mut body = valid_body();
    body.seeds = (0..17).map(|i| format!("10.0.0.{}:7946", i + 1)).collect();
    assert_malformed_body(&body);
}

#[test]
fn decode_accepts_sixteen_seeds() {
    let mut body = valid_body();
    body.seeds = (0..16).map(|i| format!("10.0.0.{}:7946", i + 1)).collect();
    assert_eq!(decode(&raw(&body)).unwrap(), body);
}

#[test]
fn decode_accepts_ip_dns_and_ipv6_seeds() {
    let mut body = valid_body();
    body.seeds = vec![
        "10.0.0.1:7946".into(),
        "node.example.com:7946".into(),
        "[2001:db8::1]:7946".into(),
    ];
    assert_eq!(decode(&raw(&body)).unwrap(), body);
}

#[test]
fn decode_rejects_seed_with_scheme() {
    for seed in ["https://10.0.0.1:7946", "tcp://node.example.com:7946"] {
        let mut body = valid_body();
        body.seeds = vec![seed.into()];
        assert_malformed_body(&body);
    }
}

#[test]
fn decode_rejects_seed_with_path() {
    let mut body = valid_body();
    body.seeds = vec!["node.example.com:7946/peer".into()];
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_seed_with_userinfo() {
    let mut body = valid_body();
    body.seeds = vec!["admin@node.example.com:7946".into()];
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_seed_with_port_zero() {
    let mut body = valid_body();
    body.seeds = vec!["10.0.0.1:0".into()];
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_seed_with_port_out_of_range() {
    let mut body = valid_body();
    body.seeds = vec!["10.0.0.1:70000".into()];
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_seed_without_port() {
    let mut body = valid_body();
    body.seeds = vec!["10.0.0.1".into()];
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_seed_with_invalid_host() {
    for seed in ["bad host:7946", "bad_host:7946", ":7946", "node..example.com:7946"] {
        let mut body = valid_body();
        body.seeds = vec![seed.into()];
        assert_malformed_body(&body);
    }
}

#[test]
fn decode_rejects_ca_sha256_not_64_chars() {
    for ca in ["a".repeat(63), "a".repeat(65), String::new()] {
        let mut body = valid_body();
        body.ca_sha256 = ca;
        assert_malformed_body(&body);
    }
}

#[test]
fn decode_rejects_ca_sha256_uppercase_or_non_hex() {
    let mut body = valid_body();
    body.ca_sha256 = "A".repeat(64);
    assert_malformed_body(&body);

    let mut body = valid_body();
    body.ca_sha256 = "g".repeat(64);
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_secret_not_32_bytes() {
    for len in [0usize, 16, 31, 33, 64] {
        let mut body = valid_body();
        body.secret = URL_SAFE_NO_PAD.encode(vec![1u8; len]);
        assert_malformed_body(&body);
    }
}

#[test]
fn decode_rejects_secret_not_base64url() {
    let mut body = valid_body();
    body.secret = "!!!!".repeat(11);
    assert_malformed_body(&body);
}

#[test]
fn decode_rejects_wrong_json_types() {
    let payload = URL_SAFE_NO_PAD.encode(
        br#"{"v":1,"cluster_id":"c","seeds":"10.0.0.1:7946","ca_sha256":"a","secret":"x","role":"voter","expires_at":1}"#,
    );
    assert_malformed(&format!("{JOIN_TOKEN_PREFIX}{payload}"));
}

// ---- expiry ----------------------------------------------------------------

#[test]
fn check_fresh_accepts_token_before_expiry() {
    let mut body = valid_body();
    body.expires_at = 1_000;
    assert!(check_fresh(&body, 0).is_ok());
    assert!(check_fresh(&body, 999).is_ok());
}

#[test]
fn check_fresh_rejects_token_at_and_after_expiry() {
    let mut body = valid_body();
    body.expires_at = 1_000;
    for now in [1_000i64, 1_001, i64::MAX] {
        match check_fresh(&body, now) {
            Err(ClusterError::TokenExpired) => {}
            other => panic!("expected TokenExpired at now={now}, got {other:?}"),
        }
    }
}

#[test]
fn check_fresh_rejects_token_at_exact_expiry_second() {
    let mut body = valid_body();
    body.expires_at = 5;
    assert!(matches!(
        check_fresh(&body, 5),
        Err(ClusterError::TokenExpired)
    ));
}

// ---- secret hashing and generation -----------------------------------------

#[test]
fn secret_hash_is_stable_for_same_input() {
    let s = secret32();
    assert_eq!(secret_hash(&s), secret_hash(&s));
}

#[test]
fn secret_hash_differs_for_different_inputs() {
    let a = secret_hash(&secret32());
    let b = secret_hash(&URL_SAFE_NO_PAD.encode([8u8; 32]));
    assert_ne!(a, b);
    assert_ne!(secret_hash("abc"), secret_hash("abd"));
}

#[test]
fn secret_hash_is_sha256_of_the_secret_string() {
    let s = "some-secret";
    let expected: [u8; 32] = Sha256::digest(s.as_bytes()).into();
    assert_eq!(secret_hash(s), expected);
}

#[test]
fn secret_hash_does_not_expose_the_secret() {
    let s = secret32();
    let h = secret_hash(&s);
    assert_ne!(h.as_slice(), s.as_bytes());
}

#[test]
fn new_secret_decodes_to_thirty_two_bytes() {
    let s = new_secret();
    let bytes = URL_SAFE_NO_PAD.decode(&s).expect("secret must be base64url no pad");
    assert_eq!(bytes.len(), 32);
    assert_eq!(s.len(), 43);
    assert!(!s.contains('='));
}

#[test]
fn new_secret_is_unique_across_calls() {
    let mut seen = HashSet::new();
    for _ in 0..64 {
        assert!(seen.insert(new_secret()), "new_secret returned a duplicate");
    }
}

#[test]
fn new_secret_is_accepted_by_token_decode() {
    let mut body = valid_body();
    body.secret = new_secret();
    assert_eq!(decode(&raw(&body)).unwrap(), body);
}

// ---- address normalisation -------------------------------------------------

#[test]
fn normalize_ipv4_without_port_gets_default_port() {
    assert_eq!(normalize_address("1.2.3.4", 7946).unwrap(), "1.2.3.4:7946");
}

#[test]
fn normalize_ipv4_with_port_is_kept() {
    assert_eq!(normalize_address("1.2.3.4:7000", 7946).unwrap(), "1.2.3.4:7000");
}

#[test]
fn normalize_ipv6_with_port_is_kept() {
    assert_eq!(normalize_address("[::1]:7946", 7946).unwrap(), "[::1]:7946");
}

#[test]
fn normalize_bare_domain_gets_default_port() {
    assert_eq!(
        normalize_address("node.example.com", 7946).unwrap(),
        "node.example.com:7946"
    );
}

#[test]
fn normalize_domain_with_port_is_kept() {
    assert_eq!(
        normalize_address("node.example.com:7000", 7946).unwrap(),
        "node.example.com:7000"
    );
}

#[test]
fn normalize_uses_the_given_default_port() {
    assert_eq!(normalize_address("10.0.0.9", 9000).unwrap(), "10.0.0.9:9000");
}

#[test]
fn normalize_rejects_http_scheme() {
    for addr in ["http://node.example.com", "https://1.2.3.4:7946", "tcp://node:7946"] {
        assert!(
            normalize_address(addr, 7946).is_err(),
            "scheme must be rejected: {addr}"
        );
    }
}

#[test]
fn normalize_rejects_path() {
    for addr in ["node.example.com/peer", "1.2.3.4:7946/x", "node.example.com:7946/"] {
        assert!(
            normalize_address(addr, 7946).is_err(),
            "path must be rejected: {addr}"
        );
    }
}

#[test]
fn normalize_rejects_userinfo() {
    assert!(normalize_address("admin@node.example.com", 7946).is_err());
}

#[test]
fn normalize_rejects_empty() {
    assert!(normalize_address("", 7946).is_err());
    assert!(normalize_address("   ", 7946).is_err());
}

#[test]
fn normalize_rejects_port_zero() {
    assert!(normalize_address("1.2.3.4:0", 7946).is_err());
    assert!(normalize_address("node.example.com:0", 7946).is_err());
}

#[test]
fn normalize_rejects_port_out_of_range() {
    assert!(normalize_address("1.2.3.4:70000", 7946).is_err());
}

#[test]
fn normalize_rejects_longer_than_253_chars() {
    let label = "a".repeat(60);
    let long = format!("{label}.{label}.{label}.{label}.example");
    assert!(long.len() > 253);
    assert!(normalize_address(&long, 7946).is_err());
}

#[test]
fn normalize_accepts_exactly_253_chars_domain() {
    let label = "a".repeat(61);
    // three 61-char labels + 3 dots = 186; one more dot + 66-char label = 253 total.
    let name = format!("{label}.{label}.{label}.{}", "b".repeat(66));
    assert_eq!(name.len(), 253);
    assert!(normalize_address(&name, 7946).is_ok());
}

#[test]
fn normalize_rejects_unicode_and_whitespace() {
    for addr in ["näme.example.com", "node example.com", "node\t.example.com", "例え.jp", " 1.2.3.4"] {
        assert!(
            normalize_address(addr, 7946).is_err(),
            "must be rejected: {addr:?}"
        );
    }
}

#[test]
fn normalize_rejects_garbage_port() {
    assert!(normalize_address("node.example.com:abc", 7946).is_err());
    assert!(normalize_address("1.2.3.4:", 7946).is_err());
}
