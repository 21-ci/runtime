//! Static assets, control side: upload sessions (`/v1/services/{s}/asset-uploads…`), the version
//! manifest listing, the parsed `_headers` / `_redirects` rules and the per-version site cache the
//! serving path ([`crate::assets_serve`]) reads.
//!
//! Blobs are content-addressed per tenant (`rt_store::AssetStore`); a version's manifest is keyed
//! by `(service, version)`, so rollback and switch carry it without any copying.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use dashmap::DashMap;
use rt_store::{AssetEntry, AssetStore, AssetUploadRow, PageReq, SqliteMetaStore};
use rt_types::{ServiceId, VersionNo};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use utoipa::IntoParams;

use crate::auth::Auth;
use crate::control::{load_service, read_upload};
use crate::dto::{AssetConfigBody, AssetItemView, AssetPage, AssetUploadBody, AssetUploadCreated};
use crate::error::{ApiError, ErrorEnvelope};
use crate::extract::{ApiJson, ApiQuery};
use crate::state::ApiState;

/// `_headers` rules at most.
const MAX_HEADER_RULES: usize = 100;
/// Static and dynamic `_redirects` rules at most.
const MAX_STATIC_REDIRECTS: usize = 2000;
const MAX_DYNAMIC_REDIRECTS: usize = 100;
/// Longest asset path in bytes.
const MAX_PATH_BYTES: usize = 512;
/// Cached sites before the cache is cleared (it refills from `meta.db`).
const SITE_CACHE_MAX: usize = 2048;
/// How long a host's `redirect_to` is trusted without asking `meta.db`.
const HOST_CACHE_TTL: Duration = Duration::from_secs(10);

// ---- parsed rules ----------------------------------------------------------------------------

/// A `_headers` block: the headers a matching path gets or loses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderRule {
    pub pattern: String,
    pub set: Vec<(String, String)>,
    pub unset: Vec<String>,
}

/// A `_redirects` line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedirectRule {
    pub from: String,
    pub to: String,
    pub status: u16,
}

/// Parsed `_headers` and `_redirects` (the `rules_json` of a manifest).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rules {
    #[serde(default)]
    pub headers: Vec<HeaderRule>,
    #[serde(default)]
    pub redirects: Vec<RedirectRule>,
}

fn rules_invalid(file: &str, line: usize, message: impl Into<String>) -> ApiError {
    let message = message.into();
    ApiError::new("assets_rules_invalid", format!("{file}:{line}: {message}"))
        .with_details(json!({"file": file, "line": line, "message": message}))
}

/// Parse a `_headers` file (Cloudflare Pages syntax).
pub fn parse_headers(text: &str) -> Result<Vec<HeaderRule>, ApiError> {
    const FILE: &str = "_headers";
    let mut rules: Vec<HeaderRule> = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        let line = i + 1;
        if raw.trim().is_empty() || raw.trim_start().starts_with('#') {
            continue;
        }
        if raw.starts_with(char::is_whitespace) {
            let Some(rule) = rules.last_mut() else {
                return Err(rules_invalid(FILE, line, "a header line needs a path pattern above it"));
            };
            let body = raw.trim();
            if let Some(name) = body.strip_prefix('!') {
                let name = name.trim();
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| rules_invalid(FILE, line, format!("`{name}` is not a header name")))?;
                rule.unset.push(name.to_ascii_lowercase());
                continue;
            }
            let Some((name, value)) = body.split_once(':') else {
                return Err(rules_invalid(FILE, line, "expected `Name: value` or `! Name`"));
            };
            let (name, value) = (name.trim(), value.trim());
            HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| rules_invalid(FILE, line, format!("`{name}` is not a header name")))?;
            HeaderValue::from_str(value)
                .map_err(|_| rules_invalid(FILE, line, format!("the value of `{name}` is not a valid header value")))?;
            rule.set.push((name.to_ascii_lowercase(), value.to_string()));
        } else {
            let pattern = raw.trim();
            let pattern = pattern
                .strip_prefix("https://")
                .or_else(|| pattern.strip_prefix("http://"))
                .map_or(pattern, |rest| rest.find('/').map_or("/", |i| &rest[i..]));
            if !pattern.starts_with('/') && !pattern.starts_with('*') {
                return Err(rules_invalid(FILE, line, "a path pattern starts with `/`"));
            }
            if rules.len() >= MAX_HEADER_RULES {
                return Err(rules_invalid(FILE, line, format!("at most {MAX_HEADER_RULES} rules")));
            }
            rules.push(HeaderRule {
                pattern: pattern.to_string(),
                ..HeaderRule::default()
            });
        }
    }
    Ok(rules)
}

/// Parse a `_redirects` file (`from to [status]`).
pub fn parse_redirects(text: &str) -> Result<Vec<RedirectRule>, ApiError> {
    const FILE: &str = "_redirects";
    let mut out = Vec::new();
    let (mut statics, mut dynamics) = (0usize, 0usize);
    for (i, raw) in text.lines().enumerate() {
        let line = i + 1;
        let body = raw.trim();
        if body.is_empty() || body.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = body.split_whitespace().collect();
        if !(2..=3).contains(&parts.len()) {
            return Err(rules_invalid(FILE, line, "expected `from to [status]`"));
        }
        let status = match parts.get(2) {
            None => 302,
            Some(s) => match s.parse::<u16>() {
                Ok(n @ (200 | 301 | 302 | 303 | 307 | 308)) => n,
                _ => return Err(rules_invalid(FILE, line, "status is 200, 301, 302, 303, 307 or 308")),
            },
        };
        let (from, to) = (parts[0], parts[1]);
        if !from.starts_with('/') {
            return Err(rules_invalid(FILE, line, "`from` is a path starting with `/`"));
        }
        let absolute = to.starts_with("https://") || to.starts_with("http://");
        if !absolute && !to.starts_with('/') {
            return Err(rules_invalid(
                FILE,
                line,
                "`to` is a path starting with `/` or an http(s) URL",
            ));
        }
        if status == 200 && absolute {
            return Err(rules_invalid(
                FILE,
                line,
                "a rewrite (200) points at an asset path, not a URL",
            ));
        }
        if from.contains('*') || from.contains(':') {
            dynamics += 1;
            if dynamics > MAX_DYNAMIC_REDIRECTS {
                return Err(rules_invalid(
                    FILE,
                    line,
                    format!("at most {MAX_DYNAMIC_REDIRECTS} dynamic rules"),
                ));
            }
        } else {
            statics += 1;
            if statics > MAX_STATIC_REDIRECTS {
                return Err(rules_invalid(
                    FILE,
                    line,
                    format!("at most {MAX_STATIC_REDIRECTS} static rules"),
                ));
            }
        }
        out.push(RedirectRule {
            from: from.to_string(),
            to: to.to_string(),
            status,
        });
    }
    Ok(out)
}

// ---- patterns --------------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Tok {
    Lit(String),
    /// `*`: any run of characters, captured as `splat`.
    Star,
    /// `:name`: one non-empty path segment (or part of it).
    Ph(String),
}

/// A path pattern with `*` and `:name` placeholders.
#[derive(Debug, Clone)]
pub struct Pattern {
    toks: Vec<Tok>,
}

impl Pattern {
    pub fn new(pat: &str) -> Self {
        let mut toks = Vec::new();
        let mut lit = String::new();
        let chars: Vec<char> = pat.chars().collect();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            let after_slash = i == 0 || chars[i - 1] == '/';
            if c == '*' {
                if !lit.is_empty() {
                    toks.push(Tok::Lit(std::mem::take(&mut lit)));
                }
                toks.push(Tok::Star);
                i += 1;
            } else if c == ':' && after_slash && chars.get(i + 1).is_some_and(|c| c.is_ascii_alphabetic() || *c == '_')
            {
                if !lit.is_empty() {
                    toks.push(Tok::Lit(std::mem::take(&mut lit)));
                }
                let mut j = i + 1;
                let mut name = String::new();
                while j < chars.len() && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                    name.push(chars[j]);
                    j += 1;
                }
                toks.push(Tok::Ph(name));
                i = j;
            } else {
                lit.push(c);
                i += 1;
            }
        }
        if !lit.is_empty() {
            toks.push(Tok::Lit(lit));
        }
        Self { toks }
    }

    /// The captures (`splat` and placeholder names) when `path` matches.
    pub fn matches(&self, path: &str) -> Option<Vec<(String, String)>> {
        let mut caps = Vec::new();
        match_toks(&self.toks, path, &mut caps).then_some(caps)
    }
}

fn match_toks(toks: &[Tok], t: &str, caps: &mut Vec<(String, String)>) -> bool {
    let Some((first, rest)) = toks.split_first() else {
        return t.is_empty();
    };
    match first {
        Tok::Lit(l) => t.strip_prefix(l.as_str()).is_some_and(|r| match_toks(rest, r, caps)),
        Tok::Star => {
            for i in (0..=t.len()).rev().filter(|i| t.is_char_boundary(*i)) {
                let n = caps.len();
                caps.push(("splat".into(), t[..i].to_string()));
                if match_toks(rest, &t[i..], caps) {
                    return true;
                }
                caps.truncate(n);
            }
            false
        }
        Tok::Ph(name) => {
            let end = t.find('/').unwrap_or(t.len());
            for i in (1..=end).rev().filter(|i| t.is_char_boundary(*i)) {
                let n = caps.len();
                caps.push((name.clone(), t[..i].to_string()));
                if match_toks(rest, &t[i..], caps) {
                    return true;
                }
                caps.truncate(n);
            }
            false
        }
    }
}

/// `to` with `:splat` and `:name` replaced by the captures.
pub fn substitute(to: &str, caps: &[(String, String)]) -> String {
    let mut caps: Vec<&(String, String)> = caps.iter().collect();
    caps.sort_by_key(|(k, _)| std::cmp::Reverse(k.len()));
    let mut out = to.to_string();
    for (k, v) in caps {
        out = out.replace(&format!(":{k}"), v);
    }
    out
}

// ---- parsed site -----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotFound {
    None,
    Page404,
    Spa,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HtmlHandling {
    Auto,
    Force,
    Drop,
    None,
}

#[derive(Debug, Clone)]
pub enum WorkerFirst {
    Never,
    Always,
    Globs(Vec<Pattern>),
}

/// A version's asset configuration and rules, ready to match requests.
#[derive(Debug, Clone)]
pub struct AssetSite {
    pub not_found: NotFound,
    pub html: HtmlHandling,
    pub worker_first: WorkerFirst,
    pub binding: Option<String>,
    pub headers: Vec<(Pattern, HeaderRule)>,
    pub redirects: Vec<(Pattern, RedirectRule)>,
}

impl AssetSite {
    /// From the stored `config_json` and `rules_json` (validated at upload).
    pub fn from_json(config: &Value, rules: &Value) -> Self {
        let not_found = match config.get("not_found_handling").and_then(Value::as_str) {
            Some("404-page") => NotFound::Page404,
            Some("single-page-application") => NotFound::Spa,
            _ => NotFound::None,
        };
        let html = match config.get("html_handling").and_then(Value::as_str) {
            Some("force-trailing-slash") => HtmlHandling::Force,
            Some("drop-trailing-slash") => HtmlHandling::Drop,
            Some("none") => HtmlHandling::None,
            _ => HtmlHandling::Auto,
        };
        let worker_first = match config.get("run_worker_first") {
            Some(Value::Bool(true)) => WorkerFirst::Always,
            Some(Value::Array(a)) => WorkerFirst::Globs(a.iter().filter_map(Value::as_str).map(Pattern::new).collect()),
            _ => WorkerFirst::Never,
        };
        let rules: Rules = serde_json::from_value(rules.clone()).unwrap_or_default();
        Self {
            not_found,
            html,
            worker_first,
            binding: config.get("binding").and_then(Value::as_str).map(str::to_string),
            headers: rules
                .headers
                .into_iter()
                .map(|r| (Pattern::new(&r.pattern), r))
                .collect(),
            redirects: rules
                .redirects
                .into_iter()
                .map(|r| (Pattern::new(&r.from), r))
                .collect(),
        }
    }
}

// ---- shared state ----------------------------------------------------------------------------

/// Blob store, concrete meta store and the per-version site cache.
pub struct Assets {
    pub store: Arc<AssetStore>,
    pub meta: Arc<SqliteMetaStore>,
    sites: DashMap<(ServiceId, u32), Option<Arc<AssetSite>>>,
    hosts: DashMap<String, (Instant, Option<String>)>,
}

impl Assets {
    pub fn new(store: Arc<AssetStore>, meta: Arc<SqliteMetaStore>) -> Self {
        Self {
            store,
            meta,
            sites: DashMap::new(),
            hosts: DashMap::new(),
        }
    }

    /// The assets of a version; `None` when it has none. Cached until the manifest changes.
    pub async fn site(&self, service: ServiceId, version: VersionNo) -> Result<Option<Arc<AssetSite>>, ApiError> {
        let key = (service, version.0);
        if let Some(v) = self.sites.get(&key) {
            return Ok(v.clone());
        }
        let site = self
            .meta
            .asset_config_get(service, version)
            .await?
            .map(|(c, r)| Arc::new(AssetSite::from_json(&c, &r)));
        if self.sites.len() >= SITE_CACHE_MAX {
            self.sites.clear();
        }
        self.sites.insert(key, site.clone());
        Ok(site)
    }

    /// Forget a version's cached site (its manifest was set).
    pub fn evict(&self, service: ServiceId, version: VersionNo) {
        self.sites.remove(&(service, version.0));
    }

    /// The `redirect_to` of a custom host (cached briefly).
    pub async fn host_redirect(&self, host: &str) -> Option<String> {
        if let Some(e) = self.hosts.get(host) {
            if e.0.elapsed() < HOST_CACHE_TTL {
                return e.1.clone();
            }
        }
        let to = match self.meta.host_project_fields(host).await {
            Ok(f) => f.and_then(|(_, to)| to),
            Err(_) => return None,
        };
        if self.hosts.len() >= SITE_CACHE_MAX {
            self.hosts.clear();
        }
        self.hosts.insert(host.to_string(), (Instant::now(), to.clone()));
        to
    }

    /// Forget a host's cached `redirect_to` (it changed).
    pub fn forget_host(&self, host: &str) {
        self.hosts.remove(host);
    }
}

// ---- validation ------------------------------------------------------------------------------

fn valid_asset_path(p: &str) -> bool {
    p.starts_with('/')
        && p.len() <= MAX_PATH_BYTES
        && !p.chars().any(char::is_control)
        && !p.split('/').any(|seg| seg == "..")
}

/// Normalized config JSON (defaults filled in) after checking each value.
fn config_json(c: &AssetConfigBody) -> Result<Value, ApiError> {
    let nf = c.not_found_handling.as_deref().unwrap_or("none");
    if !["none", "404-page", "single-page-application"].contains(&nf) {
        return Err(ApiError::invalid(
            "`config.not_found_handling` is none, 404-page or single-page-application",
        ));
    }
    let html = c.html_handling.as_deref().unwrap_or("auto-trailing-slash");
    if ![
        "auto-trailing-slash",
        "force-trailing-slash",
        "drop-trailing-slash",
        "none",
    ]
    .contains(&html)
    {
        return Err(ApiError::invalid("`config.html_handling` is not a known mode"));
    }
    let wf = match &c.run_worker_first {
        None | Some(Value::Null) => Value::Bool(false),
        Some(Value::Bool(b)) => Value::Bool(*b),
        Some(Value::Array(a)) if a.iter().all(|v| v.as_str().is_some_and(|s| s.starts_with('/'))) => {
            Value::Array(a.clone())
        }
        Some(_) => {
            return Err(ApiError::invalid(
                "`config.run_worker_first` is true, false or a list of path globs starting with `/`",
            ))
        }
    };
    if let Some(b) = &c.binding {
        let ok = !b.is_empty()
            && b.len() <= 64
            && b.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && b.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !ok {
            return Err(ApiError::invalid(
                "`config.binding` is an identifier of at most 64 characters",
            ));
        }
    }
    Ok(json!({
        "not_found_handling": nf,
        "html_handling": html,
        "run_worker_first": wf,
        "binding": c.binding,
    }))
}

/// A key may upload assets with either scope (`services:write` or the deploy key's `deploy`).
fn require_assets_scope(a: &Auth) -> Result<(), ApiError> {
    if a.principal.has_scope(rt_types::Scope::ServicesWrite) || a.principal.has_scope(rt_types::Scope::Deploy) {
        Ok(())
    } else {
        Err(ApiError::new("insufficient_scope", "missing scope `services:write`"))
    }
}

// ---- routes ----------------------------------------------------------------------------------

/// Routes of this module (merged into the control router).
pub fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/services/{s}/asset-uploads", post(asset_uploads_create))
        .route("/v1/services/{s}/asset-uploads/{id}/blobs/{sha}", put(asset_blob_put))
        .route("/v1/services/{s}/versions/{v}/assets", get(version_assets))
}

/// Announce the files of a deploy; the answer lists the blobs the server still needs.
#[utoipa::path(post, path = "/v1/services/{s}/asset-uploads", tag = "assets",
    params(("s" = String, Path, description = "service id")),
    request_body = AssetUploadBody,
    responses((status = 201, body = AssetUploadCreated), (status = 413, body = ErrorEnvelope),
        (status = 422, body = ErrorEnvelope), (status = 403, body = ErrorEnvelope)))]
pub(crate) async fn asset_uploads_create(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<AssetUploadBody>,
) -> Result<(StatusCode, Json<AssetUploadCreated>), ApiError> {
    require_assets_scope(&a)?;
    let svc = load_service(&s, &a, &id).await?;
    let cfg = s.config.load();
    let limits = &cfg.assets;
    if b.files.len() > limits.max_files as usize {
        return Err(ApiError::new("assets_too_many", "too many asset files")
            .with_details(json!({"limit": limits.max_files, "count": b.files.len()})));
    }
    let mut manifest = serde_json::Map::new();
    for (path, f) in &b.files {
        if !valid_asset_path(path) {
            return Err(ApiError::invalid(format!(
                "asset path `{path}`: must start with `/`, have no `..` and be at most {MAX_PATH_BYTES} bytes"
            )));
        }
        if !rt_store::sha_ok(&f.sha256) {
            return Err(ApiError::invalid(format!(
                "asset `{path}`: `sha256` must be 64 lowercase hex characters"
            )));
        }
        if f.size > limits.max_file_bytes {
            return Err(
                ApiError::new("assets_too_large", format!("`{path}` is over the file size limit"))
                    .with_details(json!({"limit": limits.max_file_bytes, "path": path, "size": f.size})),
            );
        }
        manifest.insert(path.clone(), json!({"sha256": f.sha256, "size": f.size}));
    }
    let config = config_json(&b.config)?;
    let rules = Rules {
        headers: b
            .headers_file
            .as_deref()
            .map(parse_headers)
            .transpose()?
            .unwrap_or_default(),
        redirects: b
            .redirects_file
            .as_deref()
            .map(parse_redirects)
            .transpose()?
            .unwrap_or_default(),
    };
    // Blobs the tenant already holds cost nothing; the rest must fit the plan.
    let mut shas: Vec<String> = b.files.values().map(|f| f.sha256.clone()).collect();
    shas.sort_unstable();
    shas.dedup();
    let missing = s.assets.meta.asset_blobs_missing(svc.tenant_id, shas).await?;
    let missing_bytes: u64 = {
        let mut seen = std::collections::HashSet::new();
        b.files
            .values()
            .filter(|f| missing.contains(&f.sha256) && seen.insert(f.sha256.clone()))
            .map(|f| f.size)
            .sum()
    };
    let plan = s.plans.plan_for(svc.tenant_id);
    let used = s.assets.meta.asset_tenant_bytes(svc.tenant_id).await?;
    if used.saturating_add(missing_bytes) > plan.assets_max_bytes {
        return Err(
            ApiError::new("quota_exceeded", "the plan's asset storage is full").with_details(
                json!({"quota": "assets_bytes", "limit": plan.assets_max_bytes, "used": used, "needed": missing_bytes}),
            ),
        );
    }
    let upload_id = format!("aup_{}", ulid::Ulid::new().to_string().to_lowercase());
    let expires_at = s.clock.unix_ms() + limits.upload_ttl.as_millis() as i64;
    s.assets
        .meta
        .asset_upload_create(AssetUploadRow {
            id: upload_id.clone(),
            service_id: svc.id,
            tenant_id: svc.tenant_id,
            manifest: Value::Object(manifest),
            config,
            rules: serde_json::to_value(&rules).unwrap_or(Value::Null),
            expires_at,
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(AssetUploadCreated {
            upload_id,
            missing,
            expires_at,
        }),
    ))
}

/// One blob of an upload session; idempotent.
#[utoipa::path(put, path = "/v1/services/{s}/asset-uploads/{id}/blobs/{sha}", tag = "assets",
    params(("s" = String, Path, description = "service id"), ("id" = String, Path, description = "upload id"),
        ("sha" = String, Path, description = "sha256 hex")),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses((status = 204), (status = 410, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn asset_blob_put(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, upload, sha)): Path<(String, String, String)>,
    h: HeaderMap,
    body: Body,
) -> Result<StatusCode, ApiError> {
    require_assets_scope(&a)?;
    let svc = load_service(&s, &a, &id).await?;
    let up = s
        .assets
        .meta
        .asset_upload_get(&upload)
        .await?
        .filter(|u| u.service_id == svc.id)
        .ok_or_else(ApiError::not_found)?;
    if up.expires_at <= s.clock.unix_ms() {
        return Err(ApiError::new("upload_expired", "this upload session expired"));
    }
    let size = up
        .manifest
        .as_object()
        .into_iter()
        .flatten()
        .find(|(_, v)| v.get("sha256").and_then(Value::as_str) == Some(sha.as_str()))
        .and_then(|(_, v)| v.get("size").and_then(Value::as_u64))
        .ok_or_else(|| ApiError::invalid("this blob is not part of the upload"))?;
    let max = s.config.load().assets.max_file_bytes;
    if size > max {
        return Err(ApiError::new("assets_too_large", "the file is over the size limit")
            .with_details(json!({"limit": max, "size": size})));
    }
    let (bytes, _slot) = read_upload(&s, svc.tenant_id, &h, body).await?;
    s.assets.store.put(svc.tenant_id, &sha, Some(size), bytes).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AssetsQuery {
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

/// The files of a version, by path.
#[utoipa::path(get, path = "/v1/services/{s}/versions/{v}/assets", tag = "assets",
    params(("s" = String, Path, description = "service id"), ("v" = u32, Path, description = "version number"),
        AssetsQuery),
    responses((status = 200, body = AssetPage), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn version_assets(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, v)): Path<(String, String)>,
    ApiQuery(q): ApiQuery<AssetsQuery>,
) -> Result<Json<AssetPage>, ApiError> {
    a.require_scope(rt_types::Scope::ServicesRead)?;
    let svc = load_service(&s, &a, &id).await?;
    let v = crate::control::vno(&v)?;
    s.meta.get_version(svc.id, v).await?.ok_or_else(ApiError::not_found)?;
    let mut req = PageReq::default();
    if let Some(l) = q.limit {
        req.limit = l;
    }
    req.cursor = q.cursor;
    let page = s.assets.meta.asset_manifest_page(svc.id, v, req).await?;
    Ok(Json(AssetPage {
        items: page
            .items
            .into_iter()
            .map(|e| AssetItemView {
                path: e.path,
                sha256: e.sha256,
                size: e.size,
                content_type: e.content_type,
            })
            .collect(),
        next: page.next_cursor,
    }))
}

// ---- version attach --------------------------------------------------------------------------

/// A taken upload session, checked against the service. Single use: it is gone afterwards.
pub(crate) struct TakenUpload {
    row: AssetUploadRow,
}

/// Take `aup_…` for `svc` (before the version is added, so a bad id fails the request early).
pub(crate) async fn take_upload(s: &ApiState, svc: &rt_types::Service, id: &str) -> Result<TakenUpload, ApiError> {
    let row = s
        .assets
        .meta
        .asset_upload_take(id)
        .await?
        .filter(|u| u.service_id == svc.id)
        .ok_or_else(ApiError::not_found)?;
    if row.expires_at <= s.clock.unix_ms() {
        return Err(ApiError::new("upload_expired", "this upload session expired"));
    }
    Ok(TakenUpload { row })
}

/// Give version `v` the files, config and rules of a taken upload. Blobs the session announced
/// but never received fail with `assets_incomplete` and `details.missing`.
pub(crate) async fn attach_upload(
    s: &ApiState,
    svc: &rt_types::Service,
    v: VersionNo,
    up: TakenUpload,
) -> Result<(), ApiError> {
    let row = up.row;
    let mut entries = Vec::new();
    for (path, f) in row.manifest.as_object().into_iter().flatten() {
        entries.push(AssetEntry {
            path: path.clone(),
            sha256: f.get("sha256").and_then(Value::as_str).unwrap_or_default().to_string(),
            size: f.get("size").and_then(Value::as_u64).unwrap_or_default(),
            content_type: rt_types::content_type_for(path).to_string(),
        });
    }
    let announced: Vec<String> = entries.iter().map(|e| e.sha256.clone()).collect();
    match s
        .assets
        .meta
        .asset_manifest_set(svc.id, v, svc.tenant_id, entries, row.config, row.rules)
        .await
    {
        Ok(()) => {
            s.assets.evict(svc.id, v);
            Ok(())
        }
        Err(rt_store::StoreError::Conflict("assets_incomplete")) => {
            let mut shas = announced;
            shas.sort_unstable();
            shas.dedup();
            let missing = s
                .assets
                .meta
                .asset_blobs_missing(svc.tenant_id, shas)
                .await
                .unwrap_or_default();
            Err(ApiError::new("assets_incomplete", "some blobs were never uploaded")
                .with_details(json!({"missing": missing})))
        }
        Err(e) => Err(e.into()),
    }
}

/// OpenAPI fragment of this module (merged into `ApiDoc`).
#[derive(utoipa::OpenApi)]
#[openapi(
    paths(asset_uploads_create, asset_blob_put, version_assets),
    components(schemas(AssetConfigBody, AssetItemView, AssetPage, AssetUploadBody, AssetUploadCreated))
)]
pub struct Doc;
