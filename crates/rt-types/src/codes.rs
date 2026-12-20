//! Stable error/reason code strings added by the project-config work
//! (docs/design/project-config.md §4, §5, §8, §9, §10). Guest- and API-visible; never change a
//! value. Older codes stay where they were defined (`outcome.rs`, `rt-api` error mapping).

// ---- guest: outbound TCP `connect()` (`Error.code`, §10) ---------------------------------------

/// Host refused by the egress allow/deny lists or the SSRF classifier (same as `fetch`).
pub const EGRESS_DENIED: &str = "egress_denied";
/// Port not in node `tcp_allowed_ports` ∩ plan `egress_tcp_ports` ∩ service `egress.tcp_ports`.
pub const EGRESS_PORT_DENIED: &str = "egress_port_denied";
/// The host name did not resolve.
pub const EGRESS_DNS: &str = "egress_dns";
/// Connect (or TLS handshake) did not finish in time.
pub const EGRESS_TIMEOUT: &str = "egress_timeout";
/// The daily egress quota ran out.
pub const EGRESS_QUOTA: &str = "egress_quota";
/// Node `egress.tcp_enabled = false`.
pub const TCP_DISABLED: &str = "tcp_disabled";
/// More than `egress.tcp_max_sockets_per_task` open sockets.
pub const TCP_TOO_MANY_SOCKETS: &str = "tcp_too_many_sockets";
/// TLS (`secureTransport: "on"` or `startTls()`) failed.
pub const TLS_HANDSHAKE_FAILED: &str = "tls_handshake_failed";
/// Read/write on a closed socket.
pub const SOCKET_CLOSED: &str = "socket_closed";

/// Every guest-visible `connect()` code.
pub const TCP_CODES: &[&str] = &[
    EGRESS_DENIED,
    EGRESS_PORT_DENIED,
    EGRESS_DNS,
    EGRESS_TIMEOUT,
    EGRESS_QUOTA,
    TCP_DISABLED,
    TCP_TOO_MANY_SOCKETS,
    TLS_HANDSHAKE_FAILED,
    SOCKET_CLOSED,
];

// ---- build: Node compat (§9) -----------------------------------------------------------------

/// `node:*` (or a bare built-in) imported without `compatibility_flags = ["nodejs_compat"]`
/// (422, `details.module`).
pub const NODE_COMPAT_REQUIRED: &str = "node_compat_required";
/// A Node built-in that rt does not provide (`fs`, `child_process`, …) (422, `details.module`).
pub const NODE_MODULE_UNSUPPORTED: &str = "node_module_unsupported";

// ---- control API: generic --------------------------------------------------------------------

pub const VALIDATION_FAILED: &str = "validation_failed";
pub const QUOTA_EXCEEDED: &str = "quota_exceeded";
pub const RATE_LIMITED: &str = "rate_limited";

// ---- control API: assets (§4.1) --------------------------------------------------------------

/// 413, `details.limit`, `details.path`.
pub const ASSETS_TOO_LARGE: &str = "assets_too_large";
/// 413, more than `assets.max_files` files.
pub const ASSETS_TOO_MANY: &str = "assets_too_many";
/// 422, `_headers`/`_redirects` parse error: `details.file`, `line`, `message`.
pub const ASSETS_RULES_INVALID: &str = "assets_rules_invalid";
/// 422, uploaded blob does not match its SHA-256 or size.
pub const ASSET_HASH_MISMATCH: &str = "asset_hash_mismatch";
/// 409, version creation with blobs still missing (`details.missing`).
pub const ASSETS_INCOMPLETE: &str = "assets_incomplete";
/// 410, the asset upload is past `expires_at` or already used.
pub const UPLOAD_EXPIRED: &str = "upload_expired";

// ---- control API: apply (§5) -----------------------------------------------------------------

/// 422, `details.missing`: names in `secrets_required` the service lacks.
pub const SECRETS_MISSING: &str = "secrets_missing";
/// 422, unknown `compatibility_flags` entry.
pub const COMPAT_FLAG_UNKNOWN: &str = "compat_flag_unknown";
/// 422, `compatibility_date` after [`crate::compat::MAX_COMPAT_DATE`] (`details.max`).
pub const COMPAT_DATE_UNSUPPORTED: &str = "compat_date_unsupported";
/// 403, `details.port`, `details.allowed`.
pub const EGRESS_PORT_NOT_ALLOWED: &str = "egress_port_not_allowed";
/// 409, a step failed after earlier ones were written: `details.applied`, `details.failed`.
pub const APPLY_PARTIAL: &str = "apply_partial";
pub const VERSION_NOT_FOUND: &str = "version_not_found";

// ---- control API: DNS (§8) -------------------------------------------------------------------

/// 404, node `[dns].enabled = false`.
pub const DNS_DISABLED: &str = "dns_disabled";
/// 403, reserved, under `routing.base_domain`, or not a registrable name.
pub const ZONE_NOT_ALLOWED: &str = "zone_not_allowed";
/// 409, another tenant holds the zone.
pub const ZONE_TAKEN: &str = "zone_taken";
/// 422, `details.index`, `details.message`.
pub const RECORD_INVALID: &str = "record_invalid";
/// 409, CNAME next to other data of the same name.
pub const RECORD_CONFLICT: &str = "record_conflict";

#[cfg(test)]
mod tests {
    #[test]
    fn codes_are_snake_case_and_unique() {
        let all = [
            super::TCP_CODES,
            &[
                super::NODE_COMPAT_REQUIRED,
                super::NODE_MODULE_UNSUPPORTED,
                super::ASSETS_TOO_LARGE,
                super::ASSETS_TOO_MANY,
                super::ASSETS_RULES_INVALID,
                super::ASSET_HASH_MISMATCH,
                super::ASSETS_INCOMPLETE,
                super::UPLOAD_EXPIRED,
                super::SECRETS_MISSING,
                super::COMPAT_FLAG_UNKNOWN,
                super::COMPAT_DATE_UNSUPPORTED,
                super::EGRESS_PORT_NOT_ALLOWED,
                super::APPLY_PARTIAL,
                super::DNS_DISABLED,
                super::ZONE_NOT_ALLOWED,
                super::ZONE_TAKEN,
                super::RECORD_INVALID,
                super::RECORD_CONFLICT,
            ],
        ]
        .concat();
        let mut seen = std::collections::HashSet::new();
        for c in all {
            assert!(c.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'), "{c}");
            assert!(seen.insert(c), "duplicate {c}");
        }
    }
}
