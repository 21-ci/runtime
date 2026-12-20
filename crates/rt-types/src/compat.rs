//! Compatibility contract of a service version (docs/design/project-config.md §9):
//! `compatibility_date` and `compatibility_flags`.
//!
//! Single source for `rt-build` (resolver: which `node:*` specifiers are external) and the Deno
//! executor (loader: which `node:*` modules exist), because `rt-build` must not depend on an
//! executor.

use serde::{Deserialize, Serialize};

use crate::codes;

/// The latest `compatibility_date` this build understands. A later date is refused with
/// `compat_date_unsupported` (`details.max` = this value).
pub const MAX_COMPAT_DATE: &str = "2026-12-10";

/// Most entries `compatibility_flags` may hold.
pub const MAX_COMPAT_FLAGS: usize = 16;

/// A known compatibility flag. Unknown flags are refused (`compat_flag_unknown`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum CompatFlag {
    /// `nodejs_compat`: the curated `node:*` modules, `globalThis.Buffer` and `process`.
    #[serde(rename = "nodejs_compat")]
    NodejsCompat,
    /// `service_snapshot`: the single-module bundle's top level is deterministic (no time,
    /// randomness, env or I/O) and may be run once at build time into a per-service V8 snapshot
    /// instead of at every isolate start.
    #[serde(rename = "service_snapshot")]
    ServiceSnapshot,
}

impl CompatFlag {
    pub const ALL: &'static [CompatFlag] = &[CompatFlag::NodejsCompat, CompatFlag::ServiceSnapshot];

    pub const fn as_str(self) -> &'static str {
        match self {
            CompatFlag::NodejsCompat => "nodejs_compat",
            CompatFlag::ServiceSnapshot => "service_snapshot",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|f| f.as_str() == s)
    }
}

impl std::fmt::Display for CompatFlag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Node built-in modules served from `js/node/*.js` under `nodejs_compat`, as `node:<name>` and as
/// the bare `<name>`. Sub-paths (`stream/web`) are listed explicitly.
pub const NODE_BUILTINS: &[&str] = &[
    "assert",
    "async_hooks",
    "buffer",
    "crypto",
    "dns",
    "events",
    "net",
    "os",
    "path",
    "process",
    "querystring",
    "stream",
    "stream/promises",
    "stream/web",
    "string_decoder",
    "timers",
    "tls",
    "url",
    "util",
    "zlib",
];

/// Node built-ins that resolve under `nodejs_compat` to a module throwing
/// `ERR_NOT_SUPPORTED_ON_RT` at import; the build reports `node_module_unsupported`.
pub const NODE_UNSUPPORTED: &[&str] = &[
    "child_process",
    "cluster",
    "dgram",
    "diagnostics_channel",
    "fs",
    "fs/promises",
    "http",
    "http2",
    "https",
    "inspector",
    "module",
    "perf_hooks",
    "readline",
    "repl",
    "sys",
    "trace_events",
    "tty",
    "v8",
    "vm",
    "wasi",
    "worker_threads",
];

/// How a module specifier relates to the Node built-ins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeModule {
    /// In [`NODE_BUILTINS`]; the name without `node:`.
    Supported(&'static str),
    /// In [`NODE_UNSUPPORTED`]; the name without `node:`.
    Unsupported(&'static str),
}

/// Classify `node:x`, or a bare `x` naming a built-in. `None` for every other specifier
/// (including an unknown `node:x`, which the resolver reports as not found).
pub fn node_module(specifier: &str) -> Option<NodeModule> {
    let name = specifier.strip_prefix("node:").unwrap_or(specifier);
    if let Some(n) = NODE_BUILTINS.iter().find(|n| **n == name) {
        return Some(NodeModule::Supported(n));
    }
    NODE_UNSUPPORTED
        .iter()
        .find(|n| **n == name)
        .map(|n| NodeModule::Unsupported(n))
}

/// Why a compatibility setting is refused. `code()` is the stable API error code.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompatError {
    #[error("compatibility_date `{0}` is not a YYYY-MM-DD date")]
    BadDate(String),
    #[error("compatibility_date `{date}` is later than this node supports ({max})")]
    DateUnsupported { date: String, max: &'static str },
    #[error("unknown compatibility flag `{0}`")]
    FlagUnknown(String),
    #[error("at most {MAX_COMPAT_FLAGS} compatibility flags")]
    TooManyFlags,
}

impl CompatError {
    pub const fn code(&self) -> &'static str {
        match self {
            CompatError::BadDate(_) | CompatError::TooManyFlags => codes::VALIDATION_FAILED,
            CompatError::DateUnsupported { .. } => codes::COMPAT_DATE_UNSUPPORTED,
            CompatError::FlagUnknown(_) => codes::COMPAT_FLAG_UNKNOWN,
        }
    }
}

/// A real calendar date `YYYY-MM-DD` (years 2000..=9999).
pub fn valid_compat_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let num = |r: std::ops::Range<usize>| -> Option<u32> {
        b[r].iter().try_fold(0u32, |acc, c| {
            c.is_ascii_digit().then(|| acc * 10 + u32::from(c - b'0'))
        })
    };
    let (Some(y), Some(m), Some(d)) = (num(0..4), num(5..7), num(8..10)) else {
        return false;
    };
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    y >= 2000 && (1..=days).contains(&d)
}

/// Check a date against [`MAX_COMPAT_DATE`]. ISO dates compare correctly as strings.
pub fn check_compat_date(date: &str) -> Result<(), CompatError> {
    if !valid_compat_date(date) {
        return Err(CompatError::BadDate(date.to_string()));
    }
    if date > MAX_COMPAT_DATE {
        return Err(CompatError::DateUnsupported {
            date: date.to_string(),
            max: MAX_COMPAT_DATE,
        });
    }
    Ok(())
}

/// Parse flags into a sorted, deduplicated set; the first unknown flag fails.
pub fn parse_compat_flags<S: AsRef<str>>(flags: &[S]) -> Result<Vec<CompatFlag>, CompatError> {
    if flags.len() > MAX_COMPAT_FLAGS {
        return Err(CompatError::TooManyFlags);
    }
    let mut out = Vec::with_capacity(flags.len());
    for f in flags {
        let f = f.as_ref();
        out.push(CompatFlag::parse(f).ok_or_else(|| CompatError::FlagUnknown(f.to_string()))?);
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_must_be_real_and_not_beyond_the_build() {
        assert!(check_compat_date("2026-12-01").is_ok());
        assert!(check_compat_date(MAX_COMPAT_DATE).is_ok());
        assert!(check_compat_date("2024-02-29").is_ok());
        for bad in [
            "2023-02-29",
            "2026-13-01",
            "2026-00-10",
            "2026-1-01",
            "20261201",
            "1999-12-31",
            "2026-12-1x",
        ] {
            assert_eq!(check_compat_date(bad), Err(CompatError::BadDate(bad.into())), "{bad}");
        }
        let e = check_compat_date("2099-01-01").unwrap_err();
        assert_eq!(e.code(), "compat_date_unsupported");
    }

    #[test]
    fn flags_are_known_deduplicated_and_unknown_ones_name_the_flag() {
        assert_eq!(
            parse_compat_flags(&["nodejs_compat", "nodejs_compat"]).unwrap(),
            vec![CompatFlag::NodejsCompat]
        );
        assert!(parse_compat_flags::<&str>(&[]).unwrap().is_empty());
        let e = parse_compat_flags(&["nodejs_compat_v2"]).unwrap_err();
        assert_eq!(e, CompatError::FlagUnknown("nodejs_compat_v2".into()));
        assert_eq!(e.code(), "compat_flag_unknown");
        assert_eq!(
            serde_json::to_string(&CompatFlag::NodejsCompat).unwrap(),
            "\"nodejs_compat\""
        );
    }

    #[test]
    fn node_specifiers_are_classified_with_and_without_the_prefix() {
        assert_eq!(node_module("node:buffer"), Some(NodeModule::Supported("buffer")));
        assert_eq!(node_module("stream/web"), Some(NodeModule::Supported("stream/web")));
        assert_eq!(node_module("node:fs"), Some(NodeModule::Unsupported("fs")));
        assert_eq!(node_module("node:nope"), None);
        assert_eq!(node_module("lodash"), None);
        assert!(NODE_BUILTINS.iter().all(|n| !NODE_UNSUPPORTED.contains(n)));
    }
}
