//! rt-tls (L3): certificates for custom hosts (docs/design/project-config.md §7.2).
//!
//! - [`CertResolver`]: rustls SNI resolver over an in-memory map (`ArcSwap`), answers the
//!   `acme-tls/1` ALPN with the pending TLS-ALPN-01 certificate, and never falls back to a
//!   default certificate.
//! - [`Challenges`]: pending HTTP-01 responses and TLS-ALPN-01 certificates.
//! - [`AcmeManager`]: the renewal task (`tick`): orders missing and expiring certificates with
//!   `instant-acme`, stores them in `meta.db` (`tls_certs`, key sealed with the master key).
//!
//! The listener and the HTTP-01 route live in `rt-server`; this crate owns no sockets.

#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]

mod challenges;
mod error;
mod manager;
mod pem;
mod resolver;

pub use challenges::Challenges;
pub use error::TlsError;
pub use manager::{AcmeManager, AcmeSettings, CertState, HostPolicy, ACCOUNT_SECRET, CUSTOM_STATUS};
pub use pem::{covers, parse_chain, ParsedCert};
pub use resolver::{CertResolver, ACME_TLS_ALPN};
