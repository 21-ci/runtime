//! The ACME renewal task: which hosts need a certificate, ordering, storage, backoff.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use instant_acme::{
    Account, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier, NewAccount, NewOrder, Order,
    OrderStatus, RetryPolicy,
};
use parking_lot::Mutex;
use rt_config::{AcmeChallenge, AcmeConfig};
use rt_sec::{PlanSource, Sealed, SecretsBackend};
use rt_store::{SqliteMetaStore, TlsCertRow};
use rt_types::{system_tenant, ChallengeSink, TenantId};
use serde::{Deserialize, Serialize};

use crate::{parse_chain, CertResolver, Challenges, TlsError};

/// `node_secrets` row holding the sealed ACME account.
pub const ACCOUNT_SECRET: &str = "acme_account";

const BACKOFF_MIN: Duration = Duration::from_secs(3600);
const BACKOFF_MAX: Duration = Duration::from_secs(24 * 3600);
const HOUR_MS: i64 = 3_600_000;

/// What `[acme]` and `[routing]` give the manager (restart-only sections).
#[derive(Clone, Debug)]
pub struct AcmeSettings {
    pub acme: AcmeConfig,
    /// `routing.base_domain`; empty = no operator certificate.
    pub base_domain: String,
}

/// Certificate state of one host, as served to `HostView.tls`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CertState {
    /// `none` | `pending` | `issued` | `renewing` | `failed`.
    pub status: String,
    pub not_after: Option<i64>,
    pub last_error: Option<String>,
}

struct Backoff {
    fails: u32,
    next_at: i64,
}

#[derive(Serialize, Deserialize)]
struct StoredAccount {
    directory_url: String,
    credentials: AccountCredentials,
}

#[derive(Default)]
struct Cleanup {
    http: Vec<String>,
    alpn: Vec<String>,
    txt: Vec<(String, String)>,
}

enum Outcome {
    Done,
    Failed,
    /// The node-wide order cap is spent: stop this pass.
    RateLimited,
}

pub struct AcmeManager {
    settings: AcmeSettings,
    meta: Arc<SqliteMetaStore>,
    secrets: Arc<dyn SecretsBackend>,
    plans: Arc<dyn PlanSource>,
    resolver: Arc<CertResolver>,
    challenges: Arc<Challenges>,
    dns: Option<Arc<dyn ChallengeSink>>,
    account: tokio::sync::Mutex<Option<Account>>,
    orders: Mutex<VecDeque<i64>>,
    backoff: Mutex<HashMap<String, Backoff>>,
    states: DashMap<String, CertState>,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn key_aad(host: &str) -> Vec<u8> {
    format!("tls|{host}").into_bytes()
}

/// A certificate is due when none is usable or it expires within `renew_ms`.
fn due(row: Option<&TlsCertRow>, now: i64, renew_ms: i64) -> bool {
    let Some(row) = row else { return true };
    match row.status.as_str() {
        "issued" | "renewing" if row.chain_pem.is_some() => {
            row.not_after.is_none_or(|na| na.saturating_sub(renew_ms) <= now)
        }
        _ => true,
    }
}

fn backoff_delay(fails: u32) -> Duration {
    BACKOFF_MIN
        .saturating_mul(1u32 << fails.saturating_sub(1).min(5))
        .min(BACKOFF_MAX)
}

impl AcmeManager {
    pub fn new(
        settings: AcmeSettings,
        meta: Arc<SqliteMetaStore>,
        secrets: Arc<dyn SecretsBackend>,
        plans: Arc<dyn PlanSource>,
        resolver: Arc<CertResolver>,
        challenges: Arc<Challenges>,
        dns: Option<Arc<dyn ChallengeSink>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            settings,
            meta,
            secrets,
            plans,
            resolver,
            challenges,
            dns,
            account: tokio::sync::Mutex::new(None),
            orders: Mutex::new(VecDeque::new()),
            backoff: Mutex::new(HashMap::new()),
            states: DashMap::new(),
        })
    }

    pub fn resolver(&self) -> &Arc<CertResolver> {
        &self.resolver
    }

    pub fn challenges(&self) -> &Arc<Challenges> {
        &self.challenges
    }

    pub fn state(&self, host: &str) -> Option<CertState> {
        self.states.get(&host.to_ascii_lowercase()).map(|s| s.clone())
    }

    fn set_state(&self, host: &str, status: &str, not_after: Option<i64>, last_error: Option<String>) {
        self.states.insert(
            host.to_string(),
            CertState {
                status: status.to_string(),
                not_after,
                last_error,
            },
        );
    }

    /// Fill the resolver and the status map from `meta.db` (startup).
    pub async fn load(&self) -> Result<(), TlsError> {
        let now = now_ms();
        for row in self.meta.tls_certs_list(None).await? {
            self.set_state(&row.host, &row.status, row.not_after, row.last_error.clone());
            if row.status == "failed" {
                self.backoff.lock().insert(
                    row.host.clone(),
                    Backoff {
                        fails: 1,
                        next_at: row.updated_at.saturating_add(BACKOFF_MIN.as_millis() as i64),
                    },
                );
            }
            let (Some(chain), Some(sealed)) = (&row.chain_pem, &row.key_sealed) else {
                continue;
            };
            if row.not_after.is_some_and(|na| na <= now) {
                continue;
            }
            match self
                .open_key(&row.host, sealed)
                .and_then(|key| parse_chain(chain, &key))
            {
                Ok(p) => self.resolver.set(&row.host, p.key),
                Err(e) => tracing::warn!(host = %row.host, error = %e, "stored certificate unusable"),
            }
        }
        Ok(())
    }

    fn open_key(&self, host: &str, sealed: &[u8]) -> Result<String, TlsError> {
        let sealed = Sealed::from_bytes(sealed).map_err(|e| TlsError::Seal(e.to_string()))?;
        let pt = self
            .secrets
            .open(&key_aad(host), &sealed)
            .map_err(|e| TlsError::Seal(e.to_string()))?;
        String::from_utf8(pt.to_vec()).map_err(|_| TlsError::Seal("key is not utf-8".into()))
    }

    /// Hosts that should have a certificate: active hosts, the base domain, and its wildcard.
    async fn desired(&self) -> Result<BTreeMap<String, TenantId>, TlsError> {
        let mut out: BTreeMap<String, TenantId> = self
            .meta
            .hosts_active_with_tenant()
            .await?
            .into_iter()
            .map(|(h, t)| (h.to_ascii_lowercase(), t))
            .collect();
        let base = self
            .settings
            .base_domain
            .trim()
            .trim_end_matches('.')
            .to_ascii_lowercase();
        if !base.is_empty() {
            if self.settings.acme.base_domain_wildcard {
                out.insert(format!("*.{base}"), system_tenant());
            }
            out.insert(base, system_tenant());
        }
        Ok(out)
    }

    /// One renewal pass: drop certificates of hosts that went away, order missing and expiring
    /// ones. Failures are recorded per host with exponential backoff (1 h … 24 h).
    pub async fn tick(&self) {
        if let Err(e) = self.tick_inner().await {
            tracing::warn!(error = %e, "tls renewal pass failed");
        }
    }

    async fn tick_inner(&self) -> Result<(), TlsError> {
        let desired = self.desired().await?;
        let rows: HashMap<String, TlsCertRow> = self
            .meta
            .tls_certs_list(None)
            .await?
            .into_iter()
            .map(|r| (r.host.clone(), r))
            .collect();
        for host in rows.keys().filter(|h| !desired.contains_key(*h)) {
            self.meta.tls_cert_delete(host).await?;
            self.resolver.remove(host);
            self.states.remove(host);
            self.backoff.lock().remove(host);
        }
        let renew_ms = i64::try_from(self.settings.acme.renew_before.as_millis()).unwrap_or(i64::MAX);
        for (host, tenant) in desired {
            let row = rows.get(&host);
            let now = now_ms();
            if !due(row, now, renew_ms) {
                continue;
            }
            if self.backoff.lock().get(&host).is_some_and(|b| b.next_at > now) {
                continue;
            }
            if row.is_none_or(|r| r.chain_pem.is_none()) && self.over_plan(tenant).await? {
                let msg = "plan limit acme_max_certs reached".to_string();
                self.fail(&host, tenant, &msg, now).await?;
                continue;
            }
            if matches!(self.issue(&host, tenant, row).await, Outcome::RateLimited) {
                tracing::warn!("acme order cap reached, remaining hosts wait for the next pass");
                break;
            }
        }
        Ok(())
    }

    /// The tenant already holds `plan.acme_max_certs` issued certificates (the system tenant is exempt).
    async fn over_plan(&self, tenant: TenantId) -> Result<bool, TlsError> {
        if tenant == system_tenant() {
            return Ok(false);
        }
        let max = self.plans.plan_for(tenant).acme_max_certs as usize;
        let held = self
            .meta
            .tls_certs_list(Some(tenant))
            .await?
            .iter()
            .filter(|r| r.chain_pem.is_some())
            .count();
        Ok(held >= max)
    }

    /// Record a failure: row status, in-memory status, backoff.
    async fn fail(&self, host: &str, tenant: TenantId, msg: &str, now: i64) -> Result<(), TlsError> {
        match self
            .meta
            .tls_cert_set_status(host, "failed", Some(msg.to_string()), now)
            .await
        {
            Ok(()) => {}
            Err(rt_store::StoreError::NotFound) => {
                self.meta
                    .tls_cert_put(TlsCertRow {
                        host: host.to_string(),
                        tenant_id: tenant,
                        chain_pem: None,
                        key_sealed: None,
                        not_before: None,
                        not_after: None,
                        status: "failed".into(),
                        last_error: Some(msg.to_string()),
                        updated_at: now,
                    })
                    .await?;
            }
            Err(e) => return Err(e.into()),
        }
        let not_after = self.states.get(host).and_then(|s| s.not_after);
        self.set_state(host, "failed", not_after, Some(msg.to_string()));
        let mut b = self.backoff.lock();
        let e = b.entry(host.to_string()).or_insert(Backoff { fails: 0, next_at: 0 });
        e.fails = e.fails.saturating_add(1);
        e.next_at = now.saturating_add(backoff_delay(e.fails).as_millis() as i64);
        Ok(())
    }

    /// Node-wide order cap (`max_orders_per_hour`, sliding window). Records the order if admitted.
    fn admit(&self, now: i64) -> bool {
        let mut q = self.orders.lock();
        while q.front().is_some_and(|t| now.saturating_sub(*t) >= HOUR_MS) {
            q.pop_front();
        }
        if q.len() >= self.settings.acme.max_orders_per_hour as usize {
            return false;
        }
        q.push_back(now);
        true
    }

    async fn issue(&self, host: &str, tenant: TenantId, row: Option<&TlsCertRow>) -> Outcome {
        let now = now_ms();
        if !self.admit(now) {
            return Outcome::RateLimited;
        }
        let renewing = row.is_some_and(|r| r.chain_pem.is_some());
        let status = if renewing { "renewing" } else { "pending" };
        let res = async {
            match row {
                Some(_) => self.meta.tls_cert_set_status(host, status, None, now).await?,
                None => {
                    self.meta
                        .tls_cert_put(TlsCertRow {
                            host: host.to_string(),
                            tenant_id: tenant,
                            chain_pem: None,
                            key_sealed: None,
                            not_before: None,
                            not_after: None,
                            status: status.into(),
                            last_error: None,
                            updated_at: now,
                        })
                        .await?
                }
            }
            self.set_state(host, status, row.and_then(|r| r.not_after), None);
            let (chain, key) = self.order(host).await?;
            let parsed = parse_chain(&chain, &key)?;
            let sealed = self.secrets.seal(&key_aad(host), key.as_bytes()).to_bytes();
            self.meta
                .tls_cert_put(TlsCertRow {
                    host: host.to_string(),
                    tenant_id: tenant,
                    chain_pem: Some(chain),
                    key_sealed: Some(sealed),
                    not_before: Some(parsed.not_before),
                    not_after: Some(parsed.not_after),
                    status: "issued".into(),
                    last_error: None,
                    updated_at: now_ms(),
                })
                .await?;
            self.resolver.set(host, parsed.key);
            self.set_state(host, "issued", Some(parsed.not_after), None);
            self.backoff.lock().remove(host);
            Ok::<_, TlsError>(parsed.not_after)
        }
        .await;
        match res {
            Ok(not_after) => {
                let event = if renewing { "tls.renewed" } else { "tls.issued" };
                tracing::info!(event, host, tenant = %tenant, not_after, "certificate stored");
                Outcome::Done
            }
            Err(e) => {
                let msg = e.to_string();
                tracing::warn!(event = "tls.failed", host, tenant = %tenant, error = %msg, "certificate order failed");
                if let Err(e) = self.fail(host, tenant, &msg, now_ms()).await {
                    tracing::warn!(host, error = %e, "recording the certificate failure failed");
                }
                Outcome::Failed
            }
        }
    }

    async fn account(&self) -> Result<Account, TlsError> {
        let mut guard = self.account.lock().await;
        if let Some(a) = &*guard {
            return Ok(a.clone());
        }
        let acme = &self.settings.acme;
        if let Some(bytes) = self.meta.node_secret_get(ACCOUNT_SECRET).await? {
            let sealed = Sealed::from_bytes(&bytes).map_err(|e| TlsError::Seal(e.to_string()))?;
            let pt = self
                .secrets
                .open(ACCOUNT_SECRET.as_bytes(), &sealed)
                .map_err(|e| TlsError::Seal(e.to_string()))?;
            let stored: StoredAccount = serde_json::from_slice(&pt).map_err(|e| TlsError::Seal(e.to_string()))?;
            if stored.directory_url == acme.directory_url {
                let account = self.builder()?.from_credentials(stored.credentials).await?;
                *guard = Some(account.clone());
                return Ok(account);
            }
        }
        let contacts: Vec<&str> = acme.contact.iter().map(String::as_str).collect();
        let (account, credentials) = self
            .builder()?
            .create(
                &NewAccount {
                    contact: &contacts,
                    terms_of_service_agreed: acme.accept_terms,
                    only_return_existing: false,
                },
                acme.directory_url.clone(),
                None,
            )
            .await?;
        let json = serde_json::to_vec(&StoredAccount {
            directory_url: acme.directory_url.clone(),
            credentials,
        })
        .map_err(|e| TlsError::Seal(e.to_string()))?;
        let sealed = self.secrets.seal(ACCOUNT_SECRET.as_bytes(), &json).to_bytes();
        self.meta.node_secret_put(ACCOUNT_SECRET, sealed, now_ms()).await?;
        *guard = Some(account.clone());
        Ok(account)
    }

    /// HTTPS directories use the platform verifier; `http://` (a loopback Pebble, validated by
    /// `[acme]`) uses a plain client.
    fn builder(&self) -> Result<instant_acme::AccountBuilder, TlsError> {
        if self.settings.acme.directory_url.starts_with("http://") {
            let client: hyper_util::client::legacy::Client<_, instant_acme::BodyWrapper<bytes::Bytes>> =
                hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                    .build(hyper_util::client::legacy::connect::HttpConnector::new());
            Ok(Account::builder_with_http(Box::new(client)))
        } else {
            Ok(Account::builder()?)
        }
    }

    /// First entry of `acme.challenges` the CA offers and this node can answer.
    fn pick(&self, avail: &[ChallengeType], wildcard: bool, dns_name: &str) -> Option<ChallengeType> {
        self.settings.acme.challenges.iter().find_map(|c| {
            let (kind, ok) = match c {
                AcmeChallenge::Http01 => (ChallengeType::Http01, !wildcard),
                AcmeChallenge::TlsAlpn01 => (ChallengeType::TlsAlpn01, !wildcard),
                AcmeChallenge::Dns01 => (
                    ChallengeType::Dns01,
                    self.dns.as_ref().is_some_and(|d| d.serves(dns_name)),
                ),
            };
            (ok && avail.contains(&kind)).then_some(kind)
        })
    }

    /// Returns `(chain_pem, key_pem)`.
    async fn order(&self, host: &str) -> Result<(String, String), TlsError> {
        let account = self.account().await?;
        let mut order = account
            .new_order(&NewOrder::new(&[Identifier::Dns(host.to_string())]))
            .await?;
        let mut cleanup = Cleanup::default();
        let res = self.drive(&mut order, host, &mut cleanup).await;
        for t in &cleanup.http {
            self.challenges.remove_http(t);
        }
        for h in &cleanup.alpn {
            self.challenges.remove_alpn(h);
        }
        if let Some(dns) = &self.dns {
            for (name, value) in &cleanup.txt {
                dns.remove_txt(name, value);
            }
        }
        res
    }

    async fn drive(&self, order: &mut Order, host: &str, cleanup: &mut Cleanup) -> Result<(String, String), TlsError> {
        let wildcard = host.starts_with("*.");
        let dns_name = format!("_acme-challenge.{}", host.trim_start_matches("*."));
        {
            let mut authzs = order.authorizations();
            while let Some(next) = authzs.next().await {
                let mut authz = next?;
                match authz.status {
                    AuthorizationStatus::Pending => {}
                    AuthorizationStatus::Valid => continue,
                    s => return Err(TlsError::Acme(format!("authorization is {s:?}"))),
                }
                let avail: Vec<ChallengeType> = authz.challenges.iter().map(|c| c.r#type.clone()).collect();
                let Some(kind) = self.pick(&avail, wildcard, &dns_name) else {
                    return Err(TlsError::Acme("no usable challenge type offered".into()));
                };
                let mut ch = authz
                    .challenge(kind.clone())
                    .ok_or_else(|| TlsError::Acme("challenge vanished".into()))?;
                let ka = ch.key_authorization();
                match kind {
                    ChallengeType::Http01 => {
                        self.challenges.put_http(&ch.token, ka.as_str());
                        cleanup.http.push(ch.token.clone());
                    }
                    ChallengeType::TlsAlpn01 => {
                        self.challenges.put_alpn(host, ka.digest().as_ref())?;
                        cleanup.alpn.push(host.to_string());
                    }
                    ChallengeType::Dns01 => {
                        let value = ka.dns_value();
                        let Some(dns) = &self.dns else {
                            return Err(TlsError::Acme("dns-01 without a DNS server".into()));
                        };
                        dns.put_txt(&dns_name, &value)
                            .map_err(|e| TlsError::Acme(format!("dns-01: {e}")))?;
                        cleanup.txt.push((dns_name.clone(), value));
                    }
                    _ => return Err(TlsError::Acme("unsupported challenge type".into())),
                }
                ch.set_ready().await?;
            }
        }
        let status = order.poll_ready(&RetryPolicy::default()).await?;
        if status != OrderStatus::Ready {
            return Err(TlsError::Acme(format!("order ended {status:?}")));
        }
        let key = order.finalize().await?;
        let chain = order.poll_certificate(&RetryPolicy::default()).await?;
        Ok((chain, key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httpmock::prelude::*;
    use rt_sec::{LocalSecrets, MasterKey};
    use rt_types::Plan;

    struct Plans(u32);
    impl PlanSource for Plans {
        fn plan_for(&self, _: TenantId) -> Plan {
            Plan {
                acme_max_certs: self.0,
                ..Plan::default()
            }
        }
    }

    fn row(status: &str, chain: bool, not_after: Option<i64>) -> TlsCertRow {
        TlsCertRow {
            host: "h".into(),
            tenant_id: TenantId::from_u128(1),
            chain_pem: chain.then(|| "x".to_string()),
            key_sealed: None,
            not_before: None,
            not_after,
            status: status.into(),
            last_error: None,
            updated_at: 0,
        }
    }

    fn manager(
        dir: &std::path::Path,
        url: &str,
        base: &str,
        max_orders: u32,
    ) -> (Arc<AcmeManager>, Arc<SqliteMetaStore>) {
        let meta = SqliteMetaStore::open(&dir.join("meta.db")).unwrap();
        let challenges = Challenges::new();
        let acme = AcmeConfig {
            enabled: true,
            directory_url: url.into(),
            accept_terms: true,
            max_orders_per_hour: max_orders,
            ..AcmeConfig::default()
        };
        let m = AcmeManager::new(
            AcmeSettings {
                acme,
                base_domain: base.into(),
            },
            meta.clone(),
            Arc::new(LocalSecrets::new(&MasterKey::generate())),
            Arc::new(Plans(10)),
            CertResolver::new(challenges.clone()),
            challenges,
            None,
        );
        (m, meta)
    }

    #[test]
    fn due_rules() {
        let day = 86_400_000;
        let now = 100 * day;
        assert!(due(None, now, 30 * day));
        assert!(!due(Some(&row("issued", true, Some(now + 60 * day))), now, 30 * day));
        assert!(due(Some(&row("issued", true, Some(now + 10 * day))), now, 30 * day));
        assert!(due(Some(&row("failed", true, Some(now + 60 * day))), now, 30 * day));
        assert!(due(Some(&row("pending", false, None)), now, 30 * day));
        assert!(due(Some(&row("issued", false, None)), now, 30 * day));
    }

    #[test]
    fn backoff_grows_from_an_hour_to_a_day() {
        assert_eq!(backoff_delay(1), Duration::from_secs(3600));
        assert_eq!(backoff_delay(2), Duration::from_secs(7200));
        assert_eq!(backoff_delay(4), Duration::from_secs(8 * 3600));
        assert_eq!(backoff_delay(9), Duration::from_secs(24 * 3600));
    }

    #[test]
    fn order_cap_is_a_sliding_hour() {
        let dir = tempfile::tempdir().unwrap();
        let (m, _) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 2);
        assert!(m.admit(0));
        assert!(m.admit(10));
        assert!(!m.admit(20));
        assert!(m.admit(HOUR_MS));
        assert!(!m.admit(HOUR_MS + 5));
    }

    #[tokio::test]
    async fn failing_directory_marks_failed_and_backs_off() {
        let server = MockServer::start_async().await;
        let dirmock = server
            .mock_async(|when, then| {
                when.method(GET).path("/directory");
                then.status(500);
            })
            .await;
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), &server.url("/directory"), "base.test", 20);
        m.tick().await;
        let r = meta.tls_cert_get("base.test").await.unwrap().unwrap();
        assert_eq!(r.status, "failed");
        assert!(r.last_error.is_some());
        let s = m.state("base.test").unwrap();
        assert_eq!(s.status, "failed");
        assert!(!m.resolver().has("base.test"));
        assert_eq!(dirmock.calls_async().await, 1);
        // Backoff: the next pass does not contact the CA again.
        m.tick().await;
        assert_eq!(dirmock.calls_async().await, 1);
    }

    #[tokio::test]
    async fn load_serves_stored_certs_and_tick_drops_unwanted_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 20);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["old.example.com".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let sealed = m
            .secrets
            .seal(&key_aad("old.example.com"), key.serialize_pem().as_bytes())
            .to_bytes();
        let parsed = parse_chain(&cert.pem(), &key.serialize_pem()).unwrap();
        meta.tls_cert_put(TlsCertRow {
            host: "old.example.com".into(),
            tenant_id: TenantId::from_u128(1),
            chain_pem: Some(cert.pem()),
            key_sealed: Some(sealed),
            not_before: Some(parsed.not_before),
            not_after: Some(parsed.not_after),
            status: "issued".into(),
            last_error: None,
            updated_at: 1,
        })
        .await
        .unwrap();
        m.load().await.unwrap();
        assert!(m.resolver().has("old.example.com"));
        assert_eq!(m.state("old.example.com").unwrap().status, "issued");
        // No active host and no base domain: the certificate goes away.
        m.tick().await;
        assert!(!m.resolver().has("old.example.com"));
        assert!(meta.tls_cert_get("old.example.com").await.unwrap().is_none());
        assert!(m.state("old.example.com").is_none());
    }
}
