//! The ACME renewal task: which hosts need a certificate, ordering, storage, backoff.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, OnceLock};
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

/// `tls_certs.status` of an uploaded certificate: never ordered, never renewed by the node.
pub const CUSTOM_STATUS: &str = "custom";

/// Which hosts may get a certificate on demand (first SNI) and are kept by the renewal pass.
pub trait HostPolicy: Send + Sync {
    /// The tenant owning `host` when it is a service slug under the base domain (the system
    /// tenant) or a mapped custom host; `None` for every other name.
    fn allow(&self, host: &str) -> Option<TenantId>;
    /// The policy's view of the world is loaded (an empty one must not prune certificates).
    fn ready(&self) -> bool;
}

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
    policy: OnceLock<Arc<dyn HostPolicy>>,
    inflight: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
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
        CUSTOM_STATUS => false,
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
            policy: OnceLock::new(),
            inflight: DashMap::new(),
        })
    }

    /// Enable on-demand issuance and keep certificates of hosts the policy allows.
    pub fn set_policy(&self, policy: Arc<dyn HostPolicy>) {
        let _ = self.policy.set(policy);
    }

    /// Make sure `host` has a certificate, ordering one now (HTTP-01 / the configured challenge)
    /// when the policy allows the name and the order caps and the host's backoff permit.
    /// Concurrent calls for one host share a single order. `true` = a certificate is served.
    pub async fn ensure(&self, host: &str) -> bool {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        if self.resolver.has(&host) {
            return true;
        }
        let Some(tenant) = self.policy.get().and_then(|p| p.allow(&host)) else {
            return false;
        };
        let lock = self
            .inflight
            .entry(host.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        let served = self.ensure_locked(&host, tenant).await;
        drop(_guard);
        self.inflight.remove_if(&host, |_, l| Arc::strong_count(l) <= 2);
        served
    }

    async fn ensure_locked(&self, host: &str, tenant: TenantId) -> bool {
        if self.resolver.has(host) {
            return true;
        }
        let now = now_ms();
        if self.backoff.lock().get(host).is_some_and(|b| b.next_at > now) {
            return false;
        }
        let row = match self.meta.tls_cert_get(host).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(host, error = %e, "on-demand certificate lookup failed");
                return false;
            }
        };
        if row.as_ref().is_some_and(|r| r.status == CUSTOM_STATUS) {
            return false; // an uploaded certificate is never replaced by an order
        }
        if row.as_ref().is_none_or(|r| r.chain_pem.is_none()) && self.over_plan(tenant).await.unwrap_or(true) {
            let _ = self.fail(host, tenant, "plan limit acme_max_certs reached", now).await;
            return false;
        }
        tracing::info!(event = "tls.on_demand", host, "ordering a certificate on first use");
        let outcome = self.issue(host, tenant, row.as_ref()).await;
        matches!(outcome, Outcome::Done) && self.resolver.has(host)
    }

    /// Store an uploaded certificate for `host` (sealed key), serve it, and stop ordering one.
    /// The leaf must name the host, match the key and not be expired.
    pub async fn put_custom(
        &self,
        host: &str,
        tenant: TenantId,
        chain_pem: &str,
        key_pem: &str,
    ) -> Result<CertState, TlsError> {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let parsed = parse_chain(chain_pem, key_pem)?;
        if !crate::covers(chain_pem, &host)? {
            return Err(TlsError::Cert(format!("the certificate does not name {host}")));
        }
        let now = now_ms();
        if parsed.not_after <= now {
            return Err(TlsError::Cert("the certificate is expired".into()));
        }
        let sealed = self.secrets.seal(&key_aad(&host), key_pem.as_bytes()).to_bytes();
        self.meta
            .tls_cert_put(TlsCertRow {
                host: host.clone(),
                tenant_id: tenant,
                chain_pem: Some(chain_pem.to_string()),
                key_sealed: Some(sealed),
                not_before: Some(parsed.not_before),
                not_after: Some(parsed.not_after),
                status: CUSTOM_STATUS.into(),
                last_error: None,
                updated_at: now,
            })
            .await?;
        self.resolver.set(&host, parsed.key);
        self.backoff.lock().remove(&host);
        self.set_state(&host, CUSTOM_STATUS, Some(parsed.not_after), None);
        Ok(self.state(&host).unwrap_or(CertState {
            status: CUSTOM_STATUS.into(),
            not_after: Some(parsed.not_after),
            last_error: None,
        }))
    }

    /// Drop an uploaded certificate (the host falls back to an on-demand order). `false` when the
    /// host has no uploaded certificate.
    pub async fn remove_custom(&self, host: &str) -> Result<bool, TlsError> {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let is_custom = self
            .meta
            .tls_cert_get(&host)
            .await?
            .is_some_and(|r| r.status == CUSTOM_STATUS);
        if !is_custom {
            return Ok(false);
        }
        self.meta.tls_cert_delete(&host).await?;
        self.resolver.remove(&host);
        self.states.remove(&host);
        Ok(true)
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
        // Hosts the policy still allows (service slugs ordered on demand) keep their certificate
        // and are renewed; the rest go away. An unloaded policy prunes nothing it owns.
        let mut desired = desired;
        let policy = self.policy.get();
        let policy_ready = policy.is_some_and(|p| p.ready());
        for host in rows.keys() {
            if desired.contains_key(host) {
                continue;
            }
            match policy.and_then(|p| p.allow(host)) {
                Some(tenant) => {
                    desired.insert(host.clone(), tenant);
                }
                None if policy.is_some() && !policy_ready => {}
                None => {
                    self.meta.tls_cert_delete(host).await?;
                    self.resolver.remove(host);
                    self.states.remove(host);
                    self.backoff.lock().remove(host);
                }
            }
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
        let acme = AcmeConfig {
            enabled: true,
            directory_url: url.into(),
            accept_terms: true,
            max_orders_per_hour: max_orders,
            ..AcmeConfig::default()
        };
        manager_with(dir, acme, base, 10, None)
    }

    fn manager_with(
        dir: &std::path::Path,
        acme: AcmeConfig,
        base: &str,
        max_certs: u32,
        dns: Option<Arc<dyn ChallengeSink>>,
    ) -> (Arc<AcmeManager>, Arc<SqliteMetaStore>) {
        let meta = SqliteMetaStore::open(&dir.join("meta.db")).unwrap();
        let challenges = Challenges::new();
        let m = AcmeManager::new(
            AcmeSettings {
                acme,
                base_domain: base.into(),
            },
            meta.clone(),
            Arc::new(LocalSecrets::new(&MasterKey::generate())),
            Arc::new(Plans(max_certs)),
            CertResolver::new(challenges.clone()),
            challenges,
            dns,
        );
        (m, meta)
    }

    /// Records TXT records; serves every name.
    #[derive(Default)]
    struct Dns {
        puts: Mutex<Vec<(String, String)>>,
        removed: Mutex<Vec<(String, String)>>,
        deny: bool,
    }
    impl ChallengeSink for Dns {
        fn serves(&self, _: &str) -> bool {
            true
        }
        fn put_txt(&self, name: &str, value: &str) -> Result<(), &'static str> {
            if self.deny {
                return Err("zone_not_allowed");
            }
            self.puts.lock().push((name.into(), value.into()));
            Ok(())
        }
        fn remove_txt(&self, name: &str, value: &str) {
            self.removed.lock().push((name.into(), value.into()));
        }
    }

    /// A CA that accepts the account and order, offers `offered` challenges for one authorization in
    /// state `authz_status`, and ends the order as `invalid`.
    async fn fake_ca(server: &MockServer, authz_status: &str, offered: &[&str]) {
        let base = server.base_url();
        let nonce = "nonce-1";
        server
            .mock_async(|when, then| {
                when.method(GET).path("/directory");
                then.status(200).json_body(serde_json::json!({
                    "newNonce": format!("{base}/nonce"),
                    "newAccount": format!("{base}/acct"),
                    "newOrder": format!("{base}/order"),
                }));
            })
            .await;
        server
            .mock_async(|when, then| {
                when.method(httpmock::Method::HEAD).path("/nonce");
                then.status(200).header("replay-nonce", nonce);
            })
            .await;
        server
            .mock_async(|when, then| {
                when.method(POST).path("/acct");
                then.status(201)
                    .header("replay-nonce", nonce)
                    .header("location", format!("{base}/acct/1"))
                    .json_body(serde_json::json!({"status": "valid"}));
            })
            .await;
        let order = |status: &str| {
            serde_json::json!({
                "status": status,
                "authorizations": [format!("{base}/authz/1")],
                "finalize": format!("{base}/fin"),
                "identifiers": [{"type": "dns", "value": "x"}],
            })
        };
        let created = order("pending");
        server
            .mock_async(|when, then| {
                when.method(POST).path("/order");
                then.status(201)
                    .header("replay-nonce", nonce)
                    .header("location", format!("{base}/order/1"))
                    .json_body(created.clone());
            })
            .await;
        let ended = order("invalid");
        server
            .mock_async(|when, then| {
                when.method(POST).path("/order/1");
                then.status(200).header("replay-nonce", nonce).json_body(ended.clone());
            })
            .await;
        let challenges: Vec<_> = offered
            .iter()
            .map(|t| {
                serde_json::json!({
                    "type": t,
                    "url": format!("{base}/chal/{t}"),
                    "token": "tok",
                    "status": "pending",
                })
            })
            .collect();
        let authz = serde_json::json!({
            "identifier": {"type": "dns", "value": "x"},
            "status": authz_status,
            "challenges": challenges,
        });
        server
            .mock_async(|when, then| {
                when.method(POST).path("/authz/1");
                then.status(200).header("replay-nonce", nonce).json_body(authz.clone());
            })
            .await;
        for t in offered {
            server
                .mock_async(|when, then| {
                    when.method(POST).path(format!("/chal/{t}"));
                    then.status(200)
                        .header("replay-nonce", nonce)
                        .json_body(serde_json::json!({
                            "type": t,
                            "url": format!("{base}/chal/{t}"),
                            "token": "tok",
                            "status": "processing",
                        }));
                })
                .await;
        }
    }

    fn acme_with(url: &str, challenges: Vec<AcmeChallenge>) -> AcmeConfig {
        AcmeConfig {
            enabled: true,
            directory_url: url.into(),
            accept_terms: true,
            challenges,
            ..AcmeConfig::default()
        }
    }

    async fn failed_reason(meta: &SqliteMetaStore, host: &str) -> String {
        let r = meta.tls_cert_get(host).await.unwrap().unwrap();
        assert_eq!(r.status, "failed");
        r.last_error.unwrap()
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

    #[tokio::test]
    async fn http01_order_ending_invalid_fails_cleans_up_and_stores_the_account() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["http-01", "dns-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Http01]);
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("order ended"));
        assert_eq!(m.challenges().http_response("tok"), None);
        assert!(meta.node_secret_get(ACCOUNT_SECRET).await.unwrap().is_some());
        // The account is cached, and reloaded from its sealed copy once the cache is gone.
        m.account().await.unwrap();
        *m.account.lock().await = None;
        m.account().await.unwrap();
    }

    #[tokio::test]
    async fn alpn01_challenge_is_published_and_removed() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["tls-alpn-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::TlsAlpn01]);
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("order ended"));
        assert!(m.challenges().alpn_cert("base.test").is_none());
    }

    #[tokio::test]
    async fn dns01_records_txt_for_apex_and_wildcard_and_removes_them() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["dns-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let mut acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Dns01]);
        acme.base_domain_wildcard = true;
        let dns = Arc::new(Dns::default());
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, Some(dns.clone()));
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("order ended"));
        assert!(failed_reason(&meta, "*.base.test").await.contains("order ended"));
        let puts = dns.puts.lock().clone();
        assert_eq!(puts.len(), 2);
        assert!(puts.iter().all(|(n, _)| n == "_acme-challenge.base.test"));
        assert_eq!(*dns.removed.lock(), puts);
    }

    #[tokio::test]
    async fn dns01_refused_by_the_zone_fails_the_order() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["dns-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Dns01]);
        let dns = Arc::new(Dns {
            deny: true,
            ..Dns::default()
        });
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, Some(dns));
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("zone_not_allowed"));
    }

    #[tokio::test]
    async fn no_answerable_challenge_fails_the_order() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["dns-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        // dns-01 is the only offer but this node has no DNS server.
        let acme = acme_with(
            &server.url("/directory"),
            vec![AcmeChallenge::Http01, AcmeChallenge::Dns01],
        );
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("no usable challenge"));
    }

    #[tokio::test]
    async fn invalid_authorization_fails_and_valid_one_is_skipped() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "invalid", &["http-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Http01]);
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        assert!(failed_reason(&meta, "base.test").await.contains("authorization is"));

        let server = MockServer::start_async().await;
        fake_ca(&server, "valid", &["http-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Http01]);
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        // The authorization needed no challenge; the order still ends invalid.
        assert!(failed_reason(&meta, "base.test").await.contains("order ended"));
    }

    #[tokio::test]
    async fn order_cap_stops_the_pass() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["http-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let mut acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Http01]);
        acme.base_domain_wildcard = true;
        acme.max_orders_per_hour = 1;
        let (m, meta) = manager_with(dir.path(), acme, "base.test", 10, None);
        m.tick().await;
        // `*.base.test` is dns-only, so it fails without a DNS server; the cap leaves one host unordered.
        let rows = meta.tls_certs_list(None).await.unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn pick_takes_the_first_preferred_offer_the_node_can_answer() {
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(
            "http://127.0.0.1:1/dir",
            vec![AcmeChallenge::Dns01, AcmeChallenge::TlsAlpn01, AcmeChallenge::Http01],
        );
        let (m, _) = manager_with(dir.path(), acme.clone(), "", 10, None);
        let offers = [ChallengeType::Http01, ChallengeType::TlsAlpn01, ChallengeType::Dns01];
        // Without DNS, dns-01 is skipped.
        assert_eq!(
            m.pick(&offers, false, "_acme-challenge.a"),
            Some(ChallengeType::TlsAlpn01)
        );
        // Wildcards can only use dns-01.
        assert_eq!(m.pick(&offers, true, "_acme-challenge.a"), None);
        assert_eq!(
            m.pick(&[ChallengeType::Http01], false, "n"),
            Some(ChallengeType::Http01)
        );
        assert_eq!(m.pick(&[], false, "n"), None);
        let (m, _) = manager_with(dir.path(), acme, "", 10, Some(Arc::new(Dns::default())));
        assert_eq!(m.pick(&offers, true, "n"), Some(ChallengeType::Dns01));
        assert_eq!(m.pick(&offers, false, "n"), Some(ChallengeType::Dns01));
    }

    #[tokio::test]
    async fn plan_limit_counts_issued_certs_and_exempts_the_system_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager_with(dir.path(), AcmeConfig::default(), "", 1, None);
        let tenant = TenantId::from_u128(7);
        assert!(!m.over_plan(tenant).await.unwrap());
        let mut r = row("issued", true, Some(1));
        r.host = "held.test".into();
        r.tenant_id = tenant;
        meta.tls_cert_put(r).await.unwrap();
        assert!(m.over_plan(tenant).await.unwrap());
        assert!(!m.over_plan(TenantId::from_u128(8)).await.unwrap());
        assert!(!m.over_plan(system_tenant()).await.unwrap());
    }

    #[tokio::test]
    async fn fail_creates_the_row_then_updates_it_and_backs_off_longer() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager_with(dir.path(), AcmeConfig::default(), "", 10, None);
        let t = TenantId::from_u128(1);
        m.fail("h.test", t, "first", 1_000).await.unwrap();
        assert_eq!(failed_reason(&meta, "h.test").await, "first");
        assert_eq!(m.backoff.lock()["h.test"].next_at, 1_000 + 3_600_000);
        m.fail("h.test", t, "second", 2_000).await.unwrap();
        assert_eq!(failed_reason(&meta, "h.test").await, "second");
        assert_eq!(m.backoff.lock()["h.test"].next_at, 2_000 + 7_200_000);
        let s = m.state("H.Test").unwrap();
        assert_eq!((s.status.as_str(), s.last_error.as_deref()), ("failed", Some("second")));
    }

    #[tokio::test]
    async fn load_restores_failed_backoff_and_skips_expired_and_unusable_rows() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 20);
        let t = TenantId::from_u128(1);
        let put = |host: &str, status: &str, chain: Option<&str>, sealed: Option<Vec<u8>>, na: Option<i64>| {
            let r = TlsCertRow {
                host: host.into(),
                tenant_id: t,
                chain_pem: chain.map(str::to_string),
                key_sealed: sealed,
                not_before: None,
                not_after: na,
                status: status.into(),
                last_error: None,
                updated_at: 5_000,
            };
            let meta = meta.clone();
            async move { meta.tls_cert_put(r).await.unwrap() }
        };
        put("failed.test", "failed", None, None, None).await;
        put("expired.test", "issued", Some("x"), Some(vec![1]), Some(1)).await;
        put("badseal.test", "issued", Some("x"), Some(vec![1, 2, 3]), None).await;
        let sealed = m.secrets.seal(&key_aad("badpem.test"), b"not a key").to_bytes();
        put("badpem.test", "issued", Some("x"), Some(sealed), None).await;
        m.load().await.unwrap();
        assert_eq!(m.backoff.lock()["failed.test"].next_at, 5_000 + 3_600_000);
        for h in ["failed.test", "expired.test", "badseal.test", "badpem.test"] {
            assert!(!m.resolver().has(h), "{h}");
        }
        assert_eq!(m.state("expired.test").unwrap().status, "issued");
    }

    #[test]
    fn open_key_rejects_garbage_wrong_aad_and_non_utf8() {
        let dir = tempfile::tempdir().unwrap();
        let (m, _) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 20);
        assert!(matches!(m.open_key("h", &[0]), Err(TlsError::Seal(_))));
        let sealed = m.secrets.seal(&key_aad("a"), b"k").to_bytes();
        assert!(matches!(m.open_key("b", &sealed), Err(TlsError::Seal(_))));
        assert_eq!(m.open_key("a", &sealed).unwrap(), "k");
        let sealed = m.secrets.seal(&key_aad("a"), &[0xff, 0xfe]).to_bytes();
        assert!(matches!(m.open_key("a", &sealed), Err(TlsError::Seal(_))));
    }

    #[tokio::test]
    async fn https_directory_builds_a_client_and_unreachable_ca_is_an_error() {
        // Workspace-wide feature unification can enable both rustls providers; pick one explicitly.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir().unwrap();
        let (m, _) = manager(dir.path(), "https://127.0.0.1:1/dir", "", 20);
        let _builder = m.builder();
        // Nothing listens there: account creation fails with an error, not a panic.
        assert!(m.account().await.is_err());
    }

    struct Allow(&'static str, std::sync::atomic::AtomicBool);
    impl Allow {
        fn new(host: &'static str, ready: bool) -> Arc<Self> {
            Arc::new(Self(host, ready.into()))
        }
    }
    impl HostPolicy for Allow {
        fn allow(&self, host: &str) -> Option<TenantId> {
            (host == self.0).then(|| TenantId::from_u128(3))
        }
        fn ready(&self) -> bool {
            self.1.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn ensure_orders_only_allowed_hosts_once_per_backoff() {
        let server = MockServer::start_async().await;
        fake_ca(&server, "pending", &["http-01"]).await;
        let dir = tempfile::tempdir().unwrap();
        let acme = acme_with(&server.url("/directory"), vec![AcmeChallenge::Http01]);
        let (m, meta) = manager_with(dir.path(), acme, "", 10, None);
        // No policy: nothing is ever ordered.
        assert!(!m.ensure("app.base.test").await);
        assert!(meta.tls_cert_get("app.base.test").await.unwrap().is_none());
        m.set_policy(Allow::new("app.base.test", true));
        // A random SNI is refused without touching the CA or the store.
        assert!(!m.ensure("random.base.test").await);
        assert!(meta.tls_cert_get("random.base.test").await.unwrap().is_none());
        // An allowed host is ordered (the fake CA fails it), then backs off.
        assert!(!m.ensure("APP.base.test.").await);
        assert!(failed_reason(&meta, "app.base.test").await.contains("order ended"));
        let before = m.orders.lock().len();
        assert!(!m.ensure("app.base.test").await);
        assert_eq!(m.orders.lock().len(), before);
        assert_eq!(before, 1);
    }

    #[tokio::test]
    async fn ensure_respects_the_hourly_order_cap() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 0);
        m.set_policy(Allow::new("a.base.test", true));
        assert!(!m.ensure("a.base.test").await);
        assert!(meta.tls_cert_get("a.base.test").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn custom_certificate_is_validated_served_never_ordered_and_removable() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 20);
        let t = TenantId::from_u128(4);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["shop.example.com".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let (pem, key_pem) = (cert.pem(), key.serialize_pem());
        let wrong = m.put_custom("other.example.com", t, &pem, &key_pem).await;
        assert!(wrong.unwrap_err().to_string().contains("does not name"));
        let other_key = rcgen::KeyPair::generate().unwrap().serialize_pem();
        assert!(m.put_custom("shop.example.com", t, &pem, &other_key).await.is_err());
        let st = m.put_custom("Shop.example.com", t, &pem, &key_pem).await.unwrap();
        assert_eq!(st.status, CUSTOM_STATUS);
        assert!(st.not_after.is_some());
        assert!(m.resolver().has("shop.example.com"));
        let row = meta.tls_cert_get("shop.example.com").await.unwrap().unwrap();
        assert_eq!(row.status, CUSTOM_STATUS);
        // The key is stored sealed, never as PEM.
        assert!(!String::from_utf8_lossy(row.key_sealed.as_deref().unwrap()).contains("PRIVATE"));
        assert_eq!(
            m.open_key("shop.example.com", row.key_sealed.as_deref().unwrap())
                .unwrap(),
            key_pem
        );
        // Restart: it is served again and the renewal pass leaves it alone.
        m.resolver().remove("shop.example.com");
        m.load().await.unwrap();
        assert!(m.resolver().has("shop.example.com"));
        assert!(!due(Some(&row), now_ms(), i64::MAX / 4));
        assert!(m.remove_custom("shop.example.com").await.unwrap());
        assert!(!m.resolver().has("shop.example.com"));
        assert!(!m.remove_custom("shop.example.com").await.unwrap());
    }

    #[tokio::test]
    async fn expired_custom_certificate_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let (m, _) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 20);
        let key = rcgen::KeyPair::generate().unwrap();
        let mut p = rcgen::CertificateParams::new(vec!["old.example.com".into()]).unwrap();
        p.not_before = rcgen::date_time_ymd(2020, 1, 1);
        p.not_after = rcgen::date_time_ymd(2021, 1, 1);
        let cert = p.self_signed(&key).unwrap();
        let e = m
            .put_custom(
                "old.example.com",
                TenantId::from_u128(1),
                &cert.pem(),
                &key.serialize_pem(),
            )
            .await
            .unwrap_err();
        assert!(e.to_string().contains("expired"));
    }

    #[tokio::test]
    async fn tick_keeps_policy_hosts_and_prunes_the_rest_only_when_ready() {
        let dir = tempfile::tempdir().unwrap();
        let (m, meta) = manager(dir.path(), "http://127.0.0.1:1/dir", "", 0);
        let t = TenantId::from_u128(3);
        for h in ["keep.base.test", "gone.base.test"] {
            let mut r = row("issued", true, Some(i64::MAX / 2));
            r.host = h.into();
            r.tenant_id = t;
            meta.tls_cert_put(r).await.unwrap();
        }
        let policy = Allow::new("keep.base.test", false);
        m.set_policy(policy.clone());
        m.tick().await;
        assert_eq!(
            meta.tls_certs_list(None).await.unwrap().len(),
            2,
            "unready policy prunes nothing"
        );
        policy.1.store(true, std::sync::atomic::Ordering::SeqCst);
        m.tick().await;
        let hosts: Vec<_> = meta
            .tls_certs_list(None)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.host)
            .collect();
        assert_eq!(hosts, vec!["keep.base.test".to_string()]);
    }

    #[test]
    fn tls_error_wraps_acme_errors() {
        let e: TlsError = instant_acme::Error::Other("boom".into()).into();
        assert!(e.to_string().starts_with("acme: "));
    }
}
