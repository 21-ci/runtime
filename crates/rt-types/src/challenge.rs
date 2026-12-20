//! Seam between ACME (`rt-tls`) and the built-in DNS server (`rt-dns`) for DNS-01 challenges
//! (docs/design/project-config.md §7.2, §8). Defined here so neither crate depends on the other;
//! `rt-dns` implements it, `rt-server` hands it to `rt-tls`.

/// Publishes `_acme-challenge` TXT records in the in-memory DNS overlay.
pub trait ChallengeSink: Send + Sync {
    /// Whether `name` (e.g. `_acme-challenge.example.com`) lies in an active zone this node serves
    /// authoritatively. DNS-01 is only attempted when this is `true`.
    fn serves(&self, name: &str) -> bool;

    /// Add a TXT `value` at `name` (several may coexist for wildcard + apex orders).
    /// `Err` carries a stable reason (`dns_disabled`, `zone_not_allowed`).
    fn put_txt(&self, name: &str, value: &str) -> Result<(), &'static str>;

    /// Remove one TXT `value` at `name`; removing an absent record is not an error.
    fn remove_txt(&self, name: &str, value: &str);
}
