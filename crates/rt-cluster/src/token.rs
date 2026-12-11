//! Join token: `rtc1.` + base64url(no pad) JSON of [`JoinTokenBody`], single use, TTL-checked.

use std::net::{IpAddr, Ipv6Addr};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::rngs::OsRng;
use rand::RngCore;
use rt_types::cluster::{JoinTokenBody, JOIN_TOKEN_PREFIX};
use sha2::{Digest, Sha256};

use crate::ClusterError;

const MAX_TOKEN_LEN: usize = 4 * 1024;
const MAX_SEEDS: usize = 16;
const SECRET_BYTES: usize = 32;

/// Encode a token body as `rtc1.<base64url>`.
pub fn encode(body: &JoinTokenBody) -> String {
    // Serialising plain strings/numbers cannot fail.
    let json = serde_json::to_vec(body).unwrap_or_default();
    format!("{JOIN_TOKEN_PREFIX}{}", URL_SAFE_NO_PAD.encode(json))
}

/// Decode and structurally validate a token. Freshness is checked by [`check_fresh`].
pub fn decode(s: &str) -> Result<JoinTokenBody, ClusterError> {
    if s.len() > MAX_TOKEN_LEN {
        return Err(ClusterError::TokenMalformed);
    }
    let payload = s
        .strip_prefix(JOIN_TOKEN_PREFIX)
        .ok_or(ClusterError::TokenMalformed)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| ClusterError::TokenMalformed)?;
    let body: JoinTokenBody =
        serde_json::from_slice(&bytes).map_err(|_| ClusterError::TokenMalformed)?;
    validate(&body)?;
    Ok(body)
}

fn validate(b: &JoinTokenBody) -> Result<(), ClusterError> {
    let bad = ClusterError::TokenMalformed;
    if b.v != 1 || b.seeds.is_empty() || b.seeds.len() > MAX_SEEDS {
        return Err(bad);
    }
    for seed in &b.seeds {
        match parse_host_port(seed) {
            Some((_, Some(_))) => {}
            _ => return Err(ClusterError::TokenMalformed),
        }
    }
    let hex_ok = b.ca_sha256.len() == 64
        && b.ca_sha256
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c));
    if !hex_ok {
        return Err(ClusterError::TokenMalformed);
    }
    match URL_SAFE_NO_PAD.decode(&b.secret) {
        Ok(v) if v.len() == SECRET_BYTES => Ok(()),
        _ => Err(ClusterError::TokenMalformed),
    }
}

/// Reject tokens at or after `expires_at`.
pub fn check_fresh(b: &JoinTokenBody, now_secs: i64) -> Result<(), ClusterError> {
    if now_secs >= b.expires_at {
        Err(ClusterError::TokenExpired)
    } else {
        Ok(())
    }
}

/// SHA-256 of the secret string; only this hash is stored by the cluster.
pub fn secret_hash(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

/// 32 random bytes, base64url without padding.
pub fn new_secret() -> String {
    let mut b = [0u8; SECRET_BYTES];
    OsRng.fill_bytes(&mut b);
    URL_SAFE_NO_PAD.encode(b)
}

/// Normalise a peer address to `host:port`, adding `default_port` when absent.
pub fn normalize_address(addr: &str, default_port: u16) -> Result<String, ClusterError> {
    let invalid = || ClusterError::Invalid(format!("invalid address {addr:?}"));
    let (host, port) = parse_host_port(addr).ok_or_else(invalid)?;
    let port = port.unwrap_or(default_port);
    if port == 0 {
        return Err(invalid());
    }
    Ok(if host.parse::<Ipv6Addr>().is_ok() {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    })
}

/// Splits `host[:port]` into host (without brackets) and optional non-zero port.
fn parse_host_port(s: &str) -> Option<(&str, Option<u16>)> {
    let (host, port_str) = if let Some(rest) = s.strip_prefix('[') {
        let (h, tail) = rest.split_once(']')?;
        h.parse::<Ipv6Addr>().ok()?;
        match tail {
            "" => (h, None),
            t => (h, Some(t.strip_prefix(':')?)),
        }
    } else if s.parse::<Ipv6Addr>().is_ok() {
        (s, None)
    } else {
        match s.split_once(':') {
            None => (s, None),
            Some((h, p)) => (h, Some(p)),
        }
    };
    if !valid_host(host) {
        return None;
    }
    let port = match port_str {
        None => None,
        Some(p) => {
            if p.is_empty() || !p.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            match p.parse::<u16>() {
                Ok(0) | Err(_) => return None,
                Ok(n) => Some(n),
            }
        }
    };
    Some((host, port))
}

fn valid_host(h: &str) -> bool {
    if h.is_empty() || h.len() > 253 {
        return false;
    }
    if h.parse::<IpAddr>().is_ok() {
        return true;
    }
    h.split('.').all(|l| {
        !l.is_empty()
            && l.len() <= 63
            && !l.starts_with('-')
            && !l.ends_with('-')
            && l.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
    })
}
