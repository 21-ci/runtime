//! Operator-only, allowlisted HAProxy DPA v3 reconciliation.
//! Only journal-owned server entries are changed; backend/frontend configuration is never replaced.
use anyhow::{anyhow, bail, Result};
use reqwest::{Client, Method, StatusCode};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::net::IpAddr;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use url::Url;

const LIMIT: u64 = 4 * 1024 * 1024;
const ROOT: &str = "v3/services/haproxy";
static SERIAL: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

struct Config {
    state: PathBuf,
    instances: Vec<Value>,
    targets: Vec<Target>,
}
struct Target {
    name: String,
    url: Url,
    client: Client,
}
struct Reply {
    status: StatusCode,
    body: Value,
    reload: Option<String>,
}

fn disabled() -> anyhow::Error {
    anyhow!("disabled")
}
fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value.get(key).and_then(Value::as_str).ok_or_else(disabled)
}
fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn target_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| disabled())?;
    let ip: IpAddr = url
        .host_str()
        .ok_or_else(disabled)?
        .trim_matches(['[', ']'])
        .parse()
        .map_err(|_| disabled())?;
    let private = match ip {
        IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_unique_local() || ip.is_loopback(),
    };
    if !private
        || url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("disabled");
    }
    Ok(url)
}
fn file_bytes(path: &Path, private: bool) -> Result<Vec<u8>> {
    if !path.is_absolute() {
        bail!("disabled");
    }
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| disabled())?;
    let meta = file.metadata().map_err(|_| disabled())?;
    // SAFETY: geteuid takes no arguments and has no caller-side preconditions.
    let effective_uid = unsafe { libc::geteuid() };
    if !meta.is_file() || meta.len() > LIMIT || (private && (meta.mode() & 0o077 != 0 || meta.uid() != effective_uid)) {
        bail!("disabled");
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    Read::by_ref(&mut file)
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| disabled())?;
    if bytes.len() as u64 > LIMIT {
        bail!("disabled");
    }
    Ok(bytes)
}
fn read_json(path: &Path, private: bool) -> Result<Value> {
    serde_json::from_slice(&file_bytes(path, private)?).map_err(|_| disabled())
}
fn config() -> Result<Config> {
    let path = PathBuf::from(std::env::var_os("RT_INGRESS_CONFIG").ok_or_else(disabled)?);
    let data = read_json(&path, true)?;
    let instances = data["instances"]
        .as_array()
        .filter(|v| v.len() <= 128)
        .ok_or_else(disabled)?
        .clone();
    let mut ids = HashSet::new();
    for instance in &instances {
        let id = text(instance, "node_id")?;
        let ip: IpAddr = text(instance, "address")?.parse().map_err(|_| disabled())?;
        if !valid_id(id)
            || !ids.insert(id.to_owned())
            || instance["enabled"].as_bool().is_none()
            || ip.is_unspecified()
            || ip.is_multicast()
            || matches!(ip, IpAddr::V4(ip) if ip.is_broadcast() || ip.is_link_local())
            || matches!(ip, IpAddr::V6(ip) if ip.is_unicast_link_local())
        {
            bail!("disabled");
        }
    }
    let mut targets = Vec::new();
    let mut names = HashSet::new();
    for target in data["targets"]
        .as_array()
        .filter(|v| !v.is_empty() && v.len() <= 16)
        .ok_or_else(disabled)?
    {
        let name = text(target, "name")?;
        if !valid_id(name) || !names.insert(name.to_owned()) {
            bail!("disabled");
        }
        let url = target_url(text(target, "url")?)?;
        let ca = file_bytes(Path::new(text(target, "ca")?), false)?;
        let mut identity = zeroize::Zeroizing::new(file_bytes(Path::new(text(target, "cert")?), false)?);
        identity.push(b'\n');
        identity.extend_from_slice(&zeroize::Zeroizing::new(file_bytes(
            Path::new(text(target, "key")?),
            true,
        )?));
        let client = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&ca).map_err(|_| disabled())?)
            .identity(reqwest::Identity::from_pem(&identity).map_err(|_| disabled())?)
            .build()
            .map_err(|_| disabled())?;
        targets.push(Target {
            name: name.to_owned(),
            url,
            client,
        });
    }
    let mut state = path.into_os_string();
    state.push(".state.json");
    Ok(Config {
        state: PathBuf::from(state),
        instances,
        targets,
    })
}
fn initial_state(instances: &[Value]) -> Value {
    json!({"schema":1,"generation":0,"instances":instances,"targets":{},"history":[]})
}
fn durable(path: &Path, value: &Value) -> Result<()> {
    let parent = path.parent().ok_or_else(disabled)?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".ingress-")
        .tempfile_in(parent)
        .map_err(|_| disabled())?;
    tmp.write_all(&serde_json::to_vec(value).map_err(|_| disabled())?)
        .map_err(|_| disabled())?;
    tmp.as_file().sync_all().map_err(|_| disabled())?;
    tmp.persist(path).map_err(|_| disabled())?;
    File::open(parent).and_then(|f| f.sync_all()).map_err(|_| disabled())
}
fn history(state: &mut Value, reason: &str) -> Result<()> {
    let at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    let events = state["history"].as_array_mut().ok_or_else(disabled)?;
    events.push(json!({"at_ms":at,"reason":reason}));
    if events.len() > 64 {
        events.remove(0);
    }
    Ok(())
}
fn update_state(state: &mut Value, allowlist: &[Value], update: &Value) -> Result<()> {
    let object = update.as_object().ok_or_else(|| anyhow!("invalid_instance"))?;
    if object.len() != 3 {
        bail!("invalid_instance");
    }
    let generation = update["generation"]
        .as_u64()
        .ok_or_else(|| anyhow!("invalid_instance"))?;
    if generation != state["generation"].as_u64().ok_or_else(disabled)? {
        bail!("stale_generation");
    }
    let node = update["node_id"].as_str().ok_or_else(|| anyhow!("invalid_instance"))?;
    let enabled = update["enabled"].as_bool().ok_or_else(|| anyhow!("invalid_instance"))?;
    if !allowlist.iter().any(|i| i["node_id"].as_str() == Some(node)) {
        bail!("invalid_instance");
    }
    let instance = state["instances"]
        .as_array_mut()
        .ok_or_else(disabled)?
        .iter_mut()
        .find(|i| i["node_id"].as_str() == Some(node))
        .ok_or_else(|| anyhow!("invalid_instance"))?;
    instance["enabled"] = json!(enabled);
    state["generation"] = json!(generation.checked_add(1).ok_or_else(disabled)?);
    history(state, "desired_updated")?;
    Ok(())
}
fn server_name(node: &str) -> String {
    format!("rt_managed_{}", hex::encode(node.as_bytes()))
}
fn server_path(backend: &str, name: &str) -> String {
    format!("{ROOT}/configuration/backends/{backend}/servers/{name}")
}
fn matches_server(current: &Value, expected: &Value) -> bool {
    expected.as_object().is_some_and(|fields| {
        fields.iter().all(|(key, value)| {
            if key == "disabled" && value == &json!(false) {
                !current[key].as_bool().unwrap_or(false)
            } else {
                current.get(key) == Some(value)
            }
        })
    })
}
impl Target {
    async fn request(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Reply> {
        let url = self.url.join(path).map_err(|_| disabled())?;
        let mut request = self.client.request(method, url).timeout(Duration::from_secs(5));
        if let Some(body) = body {
            request = request.json(body);
        }
        let mut response = request.send().await.map_err(|_| disabled())?;
        let status = response.status();
        let reload = response
            .headers()
            .get("Reload-ID")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| disabled())? {
            if bytes.len().saturating_add(chunk.len()) > LIMIT as usize {
                bail!("disabled");
            }
            bytes.extend_from_slice(&chunk);
        }
        let body = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).map_err(|_| disabled())?
        };
        Ok(Reply { status, body, reload })
    }
    async fn get_server(&self, backend: &str, name: &str, transaction: Option<&str>) -> Result<Option<Value>> {
        let mut path = server_path(backend, name);
        if let Some(id) = transaction {
            path.push_str(&format!("?transaction_id={id}"));
        }
        let reply = self.request(Method::GET, &path, None).await?;
        match reply.status {
            StatusCode::OK => Ok(Some(reply.body)),
            StatusCode::NOT_FOUND => Ok(None),
            _ => Err(disabled()),
        }
    }
    async fn transaction(&self) -> Result<String> {
        let version = self
            .request(Method::GET, &format!("{ROOT}/configuration/version"), None)
            .await?;
        if version.status != StatusCode::OK {
            bail!("disabled");
        }
        let version = version.body.as_u64().ok_or_else(disabled)?;
        let reply = self
            .request(Method::POST, &format!("{ROOT}/transactions?version={version}"), None)
            .await?;
        if reply.status == StatusCode::CONFLICT {
            bail!("conflict");
        }
        if reply.status != StatusCode::CREATED {
            bail!("disabled");
        }
        let id = text(&reply.body, "id")?;
        if !valid_id(id) {
            bail!("disabled");
        }
        Ok(id.to_owned())
    }
    async fn reload(&self, id: &str) -> Result<()> {
        if !valid_id(id) {
            bail!("disabled");
        }
        // Bounded delayed status reads are required by the DPA asynchronous reload protocol.
        for attempt in 0..8 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            let reply = self.request(Method::GET, &format!("{ROOT}/reloads/{id}"), None).await?;
            if reply.status != StatusCode::OK {
                bail!("disabled");
            }
            match reply.body["status"].as_str() {
                Some("succeeded") => return Ok(()),
                Some("failed") => bail!("reload_failed"),
                _ => {}
            }
        }
        bail!("reload_pending")
    }
    async fn commit(&self, id: &str, state: &mut Value, path: &Path) -> Result<()> {
        // Persist uncertainty before the request: a disconnect may happen after DPA commits.
        state["targets"][&self.name]["phase"] = json!("reloading");
        durable(path, state)?;
        let reply = self
            .request(Method::PUT, &format!("{ROOT}/transactions/{id}"), None)
            .await?;
        if reply.status == StatusCode::CONFLICT {
            bail!("conflict");
        }
        if !reply.status.is_success() {
            bail!("disabled");
        }
        if reply.status == StatusCode::ACCEPTED {
            let reload = reply.reload.ok_or_else(disabled)?;
            state["targets"][&self.name]["pending"]["reload"] = json!(reload);
            durable(path, state)?;
            self.reload(&reload).await?;
        }
        Ok(())
    }
    async fn verify(&self, changes: &[Value], side: &str) -> Result<bool> {
        for change in changes {
            let current = self
                .get_server(text(change, "backend")?, text(change, "name")?, None)
                .await?;
            let expected = &change[side];
            if expected.is_null() {
                if current.is_some() {
                    return Ok(false);
                }
            } else if !current.as_ref().is_some_and(|v| matches_server(v, expected)) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    async fn rollback(&self, changes: &[Value]) -> Result<()> {
        let transaction = self.transaction().await?;
        let outcome = async {
            for change in changes {
                let backend = text(change, "backend")?;
                let name = text(change, "name")?;
                let current = self.get_server(backend, name, Some(&transaction)).await?;
                // Concurrent operator changes win; never restore an entire old configuration.
                if !current.as_ref().is_some_and(|v| matches_server(v, &change["after"])) {
                    bail!("rollback_conflict");
                }
                let path = format!("{}?transaction_id={transaction}", server_path(backend, name));
                let reply = if change["before"].is_null() {
                    self.request(Method::DELETE, &path, None).await?
                } else {
                    self.request(Method::PUT, &path, Some(&change["before"])).await?
                };
                if !reply.status.is_success() {
                    bail!("disabled");
                }
            }
            let reply = self
                .request(
                    Method::PUT,
                    &format!("{ROOT}/transactions/{transaction}?force_reload=true"),
                    None,
                )
                .await?;
            if reply.status == StatusCode::ACCEPTED {
                self.reload(reply.reload.as_deref().ok_or_else(disabled)?).await?;
            } else if !reply.status.is_success() {
                bail!("disabled");
            }
            if !self.verify(changes, "before").await? {
                bail!("rollback_conflict");
            }
            Ok(())
        }
        .await;
        if outcome.is_err() {
            let _ = self
                .request(Method::DELETE, &format!("{ROOT}/transactions/{transaction}"), None)
                .await;
        }
        outcome
    }
    async fn apply(&self, cfg: &Config, state: &mut Value) -> Result<()> {
        if state["targets"][&self.name].is_null() {
            state["targets"][&self.name] =
                json!({"applied_generation":0,"phase":"pending","error":null,"owned":{},"pending":null});
        }
        if let Some(pending) = state["targets"][&self.name]["pending"].as_object() {
            let changes = pending["changes"].as_array().ok_or_else(disabled)?.clone();
            if pending.get("reload").is_none()
                && state["targets"][&self.name]["phase"].as_str() != Some("applying")
                && self.verify(&changes, "after").await?
            {
                // A crash after commit but before persisting Reload-ID is ambiguous.
                // Compensate through a synchronous verified reload instead of claiming success.
                self.rollback(&changes).await?;
                state["targets"][&self.name]["pending"] = Value::Null;
                history(state, "rolled_back")?;
                durable(&cfg.state, state)?;
                return Err(anyhow!("reload_pending"));
            }
            if let Some(reload) = pending.get("reload").and_then(Value::as_str) {
                match self.reload(reload).await {
                    Ok(()) => {}
                    Err(error) if error.to_string() == "reload_failed" => {
                        self.rollback(&changes).await?;
                        state["targets"][&self.name]["pending"] = Value::Null;
                        history(state, "rolled_back")?;
                        durable(&cfg.state, state)?;
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            }
            if self.verify(&changes, "after").await? {
                for change in &changes {
                    state["targets"][&self.name]["owned"][text(change, "name")?] = json!(true);
                }
                state["targets"][&self.name]["applied_generation"] =
                    state["targets"][&self.name]["pending"]["generation"].clone();
                state["targets"][&self.name]["pending"] = Value::Null;
                durable(&cfg.state, state)?;
            } else {
                if let Some(transaction) = pending.get("transaction").and_then(Value::as_str) {
                    let _ = self
                        .request(Method::DELETE, &format!("{ROOT}/transactions/{transaction}"), None)
                        .await;
                }
                // If no committed entry changed, abort alone suffices. Otherwise compensate
                // only entries still equal to this journal's writes.
                if !self.verify(&changes, "before").await? {
                    self.rollback(&changes).await?;
                }
                state["targets"][&self.name]["pending"] = Value::Null;
                history(state, "rolled_back")?;
                durable(&cfg.state, state)?;
            }
        }
        for attempt in 0..3 {
            let transaction = match self.transaction().await {
                Ok(id) => id,
                Err(error) if error.to_string() == "conflict" && attempt < 2 => continue,
                Err(error) => return Err(error),
            };
            let result = self.stage(cfg, state, &transaction).await;
            if result.is_err() {
                let _ = self
                    .request(Method::DELETE, &format!("{ROOT}/transactions/{transaction}"), None)
                    .await;
            }
            match result {
                Err(error) if error.to_string() == "conflict" && attempt < 2 => continue,
                other => return other,
            }
        }
        Err(disabled())
    }
    async fn stage(&self, cfg: &Config, state: &mut Value, transaction: &str) -> Result<()> {
        let mut changes = Vec::new();
        for instance in state["instances"].as_array().ok_or_else(disabled)? {
            let name = server_name(text(instance, "node_id")?);
            for (backend, port) in [("rt_nodes", 443), ("rt_http", 80)] {
                let before = self.get_server(backend, &name, Some(transaction)).await?;
                if before.is_some() && state["targets"][&self.name]["owned"][&name] != json!(true) {
                    bail!("ownership_conflict");
                }
                let mut after = before.clone().unwrap_or_else(|| json!({"name":name}));
                after["address"] = instance["address"].clone();
                after["port"] = json!(port);
                after["disabled"] = json!(!instance["enabled"].as_bool().ok_or_else(disabled)?);
                after["check"] = json!("enabled");
                if before.as_ref().is_some_and(|v| matches_server(v, &after)) {
                    continue;
                }
                changes.push(json!({"backend":backend,"name":name,"before":before,"after":after}));
            }
        }
        if state["targets"][&self.name]["pending"].is_object() {
            bail!("disabled");
        }
        if changes.is_empty() {
            let reply = self
                .request(Method::DELETE, &format!("{ROOT}/transactions/{transaction}"), None)
                .await?;
            if !reply.status.is_success() {
                bail!("disabled");
            }
            state["targets"][&self.name]["applied_generation"] = state["generation"].clone();
            state["targets"][&self.name]["phase"] = json!("applied");
            state["targets"][&self.name]["error"] = Value::Null;
            return durable(&cfg.state, state);
        }
        state["targets"][&self.name]["pending"] =
            json!({"generation":state["generation"],"transaction":transaction,"changes":changes});
        state["targets"][&self.name]["phase"] = json!("applying");
        durable(&cfg.state, state)?;
        for change in &changes {
            let backend = text(change, "backend")?;
            let name = text(change, "name")?;
            let (method, path) = if change["before"].is_null() {
                (
                    Method::POST,
                    format!("{ROOT}/configuration/backends/{backend}/servers?transaction_id={transaction}"),
                )
            } else {
                (
                    Method::PUT,
                    format!("{}?transaction_id={transaction}", server_path(backend, name)),
                )
            };
            let reply = self.request(method, &path, Some(&change["after"])).await?;
            if reply.status == StatusCode::CONFLICT {
                bail!("conflict");
            }
            if !reply.status.is_success() {
                bail!("disabled");
            }
        }
        self.commit(transaction, state, &cfg.state).await?;
        if !self.verify(&changes, "after").await? {
            bail!("readback_failed");
        }
        for change in &changes {
            state["targets"][&self.name]["owned"][text(change, "name")?] = json!(true);
        }
        state["targets"][&self.name]["pending"] = Value::Null;
        state["targets"][&self.name]["applied_generation"] = state["generation"].clone();
        state["targets"][&self.name]["phase"] = json!("applied");
        state["targets"][&self.name]["error"] = Value::Null;
        durable(&cfg.state, state)
    }
}

fn response(cfg: &Config, state: &Value) -> Value {
    let targets: Vec<Value> = cfg
        .targets
        .iter()
        .map(|target| {
            let status = &state["targets"][&target.name];
            json!({"name":target.name,"applied_generation":status["applied_generation"].as_u64().unwrap_or(0),
            "phase":status["phase"].as_str().unwrap_or("pending"),"error":status["error"]})
        })
        .collect();
    json!({"generation":state["generation"],"targets":targets,"instances":state["instances"],"history":state["history"]})
}

pub(crate) async fn ingress(update: Option<Value>) -> Result<Value> {
    let _serial = SERIAL.lock().await;
    let cfg = config()?;
    let mut lock_path = cfg.state.as_os_str().to_os_string();
    lock_path.push(".lock");
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(PathBuf::from(lock_path))
        .map_err(|_| disabled())?;
    // A private durable state has one writer across processes as well as async callers.
    lock.try_lock().map_err(|_| disabled())?;
    let mut state = if cfg.state.try_exists().map_err(|_| disabled())? {
        read_json(&cfg.state, true)?
    } else {
        initial_state(&cfg.instances)
    };
    if state["schema"] != 1
        || state["generation"].as_u64().is_none()
        || !state["targets"].is_object()
        || !state["history"].is_array()
        || !state["instances"].is_array()
    {
        bail!("disabled");
    }
    // Preserve durable desired enablement, but never accept an address from durable/client input.
    let previous: BTreeMap<String, bool> = state["instances"]
        .as_array()
        .ok_or_else(disabled)?
        .iter()
        .filter_map(|i| Some((i["node_id"].as_str()?.to_owned(), i["enabled"].as_bool()?)))
        .collect();
    let instances: Vec<Value> = cfg
        .instances
        .iter()
        .map(|i| {
            let mut i = i.clone();
            if let Some(enabled) = i["node_id"].as_str().and_then(|id| previous.get(id)) {
                i["enabled"] = json!(enabled);
            }
            i
        })
        .collect();
    state["instances"] = json!(instances);
    if let Some(update) = update {
        update_state(&mut state, &cfg.instances, &update)?;
    }
    durable(&cfg.state, &state)?;
    for target in &cfg.targets {
        if let Err(error) = target.apply(&cfg, &mut state).await {
            let reason = match error.to_string().as_str() {
                "conflict" => "conflict",
                "ownership_conflict" => "ownership_conflict",
                "reload_pending" => "reload_pending",
                "reload_failed" => "reload_failed",
                "rollback_conflict" => "rollback_conflict",
                "readback_failed" => "readback_failed",
                _ => "unavailable",
            };
            state["targets"][&target.name]["phase"] = json!("degraded");
            state["targets"][&target.name]["error"] = json!(reason);
            history(&mut state, reason)?;
            durable(&cfg.state, &state)?;
        }
    }
    Ok(response(&cfg, &state))
}

pub(crate) async fn reconcile() -> Result<()> {
    ingress(None).await.map(|_| ())
}

#[cfg(test)]
mod protocol_tests;
#[cfg(test)]
mod reconcile_tests;
#[cfg(test)]
mod tests;
