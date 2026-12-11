//! Public-ingress block and the dependency list of a version (docs/api.md):
//!
//! - `PUT /v1/services/{s}/public-block` / `DELETE …` — refuse (or resume) public ingress with
//!   `503 service_blocked` (`services:write`, audited);
//! - `GET /v1/services/{s}/versions/{v}/dependencies` — the modules a build fetched, grouped by
//!   package (`services:read`), read from the stored bundle module graph.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Json;
use rt_types::{BlockLevel, PublicBlock, Scope};
use serde::{Deserialize, Serialize};
use serde_json::json;
use utoipa::ToSchema;

use crate::auth::Auth;
use crate::control::{audit, find_version, json_resp, load_service, refresh_routes, service_view};
use crate::error::{ApiError, ErrorEnvelope};
use crate::extract::ApiJson;
use crate::state::ApiState;

type R<T> = Result<Json<T>, ApiError>;

const MAX_REASON: usize = 1000;

/// Body and view of a public block.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PublicBlockDto {
    /// Why ingress is refused (at most 1000 bytes).
    pub reason: String,
    /// `low`, `medium` or `high`.
    pub level: String,
    /// Unix ms the block was set; the server fills it in when the request leaves it out.
    #[serde(default)]
    pub since: i64,
}

pub(crate) fn block_dto(b: &PublicBlock) -> PublicBlockDto {
    PublicBlockDto {
        reason: b.reason.clone(),
        level: match b.level {
            BlockLevel::Low => "low",
            BlockLevel::Medium => "medium",
            BlockLevel::High => "high",
        }
        .to_string(),
        since: b.since,
    }
}

fn parse_level(l: &str) -> Result<BlockLevel, ApiError> {
    match l {
        "low" => Ok(BlockLevel::Low),
        "medium" => Ok(BlockLevel::Medium),
        "high" => Ok(BlockLevel::High),
        _ => Err(ApiError::invalid("level must be low, medium or high")),
    }
}

/// Refuse public ingress of the service (503 `service_blocked`) until the block is removed.
#[utoipa::path(put, path = "/v1/services/{s}/public-block", tag = "services", request_body = PublicBlockDto,
    params(("s" = String, Path, description = "service id")),
    responses((status = 200, body = crate::dto::ServiceView), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn public_block_put(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
    ApiJson(b): ApiJson<PublicBlockDto>,
) -> Result<Response, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    let svc = load_service(&s, &a, &id).await?;
    if b.reason.trim().is_empty() || b.reason.len() > MAX_REASON {
        return Err(ApiError::invalid("reason must be 1-1000 bytes"));
    }
    let block = PublicBlock {
        reason: b.reason,
        level: parse_level(&b.level)?,
        since: if b.since > 0 { b.since } else { s.clock.unix_ms() },
    };
    s.meta.set_service_public_block(svc.id, Some(block.clone())).await?;
    refresh_routes(&s).await?;
    audit(
        &s,
        &a,
        "service.public_blocked",
        Some(svc.tenant_id),
        Some(svc.id),
        json!({"level": block_dto(&block).level, "reason": block.reason}),
    );
    let svc = load_service(&s, &a, &id).await?;
    Ok(json_resp(StatusCode::OK, &service_view(&s, &svc).await?))
}

/// Resume public ingress (idempotent).
#[utoipa::path(delete, path = "/v1/services/{s}/public-block", tag = "services",
    params(("s" = String, Path, description = "service id")),
    responses((status = 204), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn public_block_delete(
    State(s): State<ApiState>,
    a: Auth,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    let svc = load_service(&s, &a, &id).await?;
    if svc.public_block.is_some() {
        s.meta.set_service_public_block(svc.id, None).await?;
        refresh_routes(&s).await?;
        audit(
            &s,
            &a,
            "service.public_unblocked",
            Some(svc.tenant_id),
            Some(svc.id),
            json!({}),
        );
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Clone, Serialize, ToSchema, PartialEq, Eq)]
pub struct DependencyView {
    /// Package name (`zod`, `@std/path`), or `host/path` for a plain URL module.
    pub name: String,
    /// Resolved version as written in the module URL; empty when unknown.
    pub version: String,
    /// `npm`, `jsr` or `url`.
    pub ecosystem: String,
    /// Imported by the service's own code (not only by other packages).
    pub direct: bool,
    /// `name@version` of the packages that import it.
    pub parents: Vec<String>,
    /// Digest of the fetched module as locked at build time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub integrity: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct DependencyList {
    pub items: Vec<DependencyView>,
}

#[derive(Deserialize)]
struct BundleGraph {
    modules: Vec<GraphModule>,
}

#[derive(Deserialize)]
struct GraphModule {
    specifier: String,
    source: String,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Pkg {
    ecosystem: &'static str,
    name: String,
    version: String,
}

impl Pkg {
    fn label(&self) -> String {
        format!("{}@{}", self.name, self.version)
    }
}

/// `name@version` of a path segment run: `@scope/pkg@1.2.3` or `pkg@1`.
fn name_version(segs: &[&str]) -> Option<(String, String)> {
    let (first, rest) = segs.split_first()?;
    let head = if first.starts_with('@') {
        format!("{first}/{}", rest.first()?)
    } else {
        (*first).to_string()
    };
    match head[1..].rfind('@') {
        Some(i) => Some((head[..i + 1].to_string(), head[i + 2..].to_string())),
        None => Some((head, String::new())),
    }
}

/// The package a bundle module belongs to; `None` for the service's own files and generated shims.
fn classify(spec: &str, cdn_host: Option<&str>) -> Option<Pkg> {
    let url = url::Url::parse(spec).ok()?;
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    let host = url.host_str()?;
    let mut segs: Vec<&str> = url.path_segments()?.filter(|s| !s.is_empty()).collect();
    if cdn_host == Some(host) {
        // CDN build prefixes: `/v135/…`, `/stable/…`, `/*pkg`.
        while segs.first().is_some_and(|s| {
            *s == "stable" || (s.len() > 1 && s.starts_with('v') && s[1..].bytes().all(|b| b.is_ascii_digit()))
        }) {
            segs.remove(0);
        }
        let jsr = segs.first() == Some(&"jsr");
        if jsr || segs.first().is_some_and(|s| *s == "node") {
            segs.remove(0);
        }
        let stripped: Vec<&str> = segs.iter().map(|s| s.trim_start_matches('*')).collect();
        let (name, version) = name_version(&stripped)?;
        return Some(Pkg {
            ecosystem: if jsr { "jsr" } else { "npm" },
            name,
            version,
        });
    }
    // A plain URL module: the path up to (and without) a `@version` segment.
    let mut name = host.to_string();
    let mut version = String::new();
    for seg in segs.iter().take(4) {
        match seg.rfind('@').filter(|i| *i > 0) {
            Some(i) => {
                name.push('/');
                name.push_str(&seg[..i]);
                version = seg[i + 1..].to_string();
                break;
            }
            None => {
                name.push('/');
                name.push_str(seg);
            }
        }
    }
    Some(Pkg {
        ecosystem: "url",
        name,
        version,
    })
}

/// Double- or single-quoted string literals of `src`, without escapes handling beyond a skip:
/// specifiers are plain URLs.
fn quoted_strings(src: &str) -> impl Iterator<Item = &str> {
    let b = src.as_bytes();
    let mut i = 0;
    std::iter::from_fn(move || {
        while i < b.len() {
            let q = b[i];
            i += 1;
            if q != b'"' && q != b'\'' {
                continue;
            }
            let start = i;
            while i < b.len() && b[i] != q && b[i] != b'\n' {
                if b[i] == b'\\' {
                    i += 1;
                }
                i += 1;
            }
            if i < b.len() && b[i] == q {
                let s = &src[start..i];
                i += 1;
                return Some(s);
            }
            i = start;
        }
        None
    })
}

/// Group the bundle's remote modules into packages and link them through the import edges.
/// `locked` maps a module URL to its lock digest.
pub(crate) fn dependency_items(
    bundle: &[u8],
    cdn_host: Option<&str>,
    locked: &HashMap<String, String>,
) -> Result<Vec<DependencyView>, serde_json::Error> {
    let graph: BundleGraph = serde_json::from_slice(bundle)?;
    let index: HashMap<&str, usize> = graph
        .modules
        .iter()
        .enumerate()
        .map(|(i, m)| (m.specifier.as_str(), i))
        .collect();
    let pkgs: Vec<Option<Pkg>> = graph.modules.iter().map(|m| classify(&m.specifier, cdn_host)).collect();

    #[derive(Default)]
    struct Node {
        direct: bool,
        parents: BTreeSet<String>,
        integrity: Option<String>,
    }
    let mut nodes: BTreeMap<Pkg, Node> = BTreeMap::new();
    for (i, p) in pkgs.iter().enumerate() {
        if let Some(p) = p {
            let n = nodes.entry(p.clone()).or_default();
            if n.integrity.is_none() {
                n.integrity = locked.get(&graph.modules[i].specifier).cloned();
            }
        }
    }
    for (i, m) in graph.modules.iter().enumerate() {
        let from = pkgs[i].as_ref();
        // The service's own code: a `file:` module. Generated shims and builtins are neither.
        let own = from.is_none() && m.specifier.starts_with("file:");
        if from.is_none() && !own {
            continue;
        }
        let mut seen = BTreeSet::new();
        for lit in quoted_strings(&m.source) {
            let Some(&j) = index.get(lit) else { continue };
            if j == i || !seen.insert(j) {
                continue;
            }
            let Some(to) = pkgs[j].as_ref() else { continue };
            if from == Some(to) {
                continue;
            }
            let n = nodes.entry(to.clone()).or_default();
            match from {
                Some(f) => {
                    n.parents.insert(f.label());
                }
                None => n.direct = true,
            }
        }
    }
    Ok(nodes
        .into_iter()
        .map(|(p, n)| DependencyView {
            name: p.name,
            version: p.version,
            ecosystem: p.ecosystem.to_string(),
            direct: n.direct,
            parents: n.parents.into_iter().collect(),
            integrity: n.integrity,
        })
        .collect())
}

/// Packages the build of a version fetched, with who imports whom. Empty for a WASM version or one
/// whose build has not produced a bundle.
#[utoipa::path(get, path = "/v1/services/{s}/versions/{v}/dependencies", tag = "versions",
    params(("s" = String, Path, description = "service id"), ("v" = u32, Path, description = "version number")),
    responses((status = 200, body = DependencyList), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn version_dependencies(
    State(s): State<ApiState>,
    a: Auth,
    Path((id, v)): Path<(String, String)>,
) -> R<DependencyList> {
    a.require_scope(Scope::ServicesRead)?;
    let (_, v) = find_version(&s, &a, &id, &v).await?;
    let Some(digest) = v.bundle_digest else {
        return Ok(Json(DependencyList { items: Vec::new() }));
    };
    let bytes = s.artifacts.get(&digest).await?;
    let mut locked = HashMap::new();
    if let Some(ld) = v.lock_digest {
        // Integrity is best effort: a missing or unreadable lock only drops the field.
        if let Ok(lock) = s.artifacts.get(&ld).await {
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&lock) {
                for (url, e) in val.get("entries").and_then(|e| e.as_object()).into_iter().flatten() {
                    if let Some(d) = e.get("digest").and_then(|d| d.as_str()) {
                        locked.insert(url.clone(), d.to_string());
                    }
                }
            }
        }
    }
    let cdn = url::Url::parse(&s.config.load().build.npm_cdn)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string));
    let items = tokio::task::spawn_blocking(move || dependency_items(&bytes, cdn.as_deref(), &locked))
        .await
        .map_err(|e| ApiError::new("internal", e.to_string()))?
        .map_err(|e| ApiError::new("internal", format!("stored bundle unreadable: {e}")))?;
    Ok(Json(DependencyList { items }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle(mods: &[(&str, &str)]) -> Vec<u8> {
        let m: Vec<_> = mods
            .iter()
            .map(|(s, src)| json!({"specifier": s, "kind": "js", "source": src, "source_map": null}))
            .collect();
        serde_json::to_vec(&json!({"modules": m})).unwrap()
    }

    #[test]
    fn groups_packages_and_links_parents() {
        let b = bundle(&[
            (
                "file:///main.js",
                r#"import z from "https://esm.sh/zod@3.22.4/es2022/zod.mjs"; import x from 'https://esm.sh/jsr/@std/path@1.0.0';"#,
            ),
            (
                "https://esm.sh/zod@3.22.4/es2022/zod.mjs",
                r#"export * from "https://esm.sh/v135/tslib@2.6.2/es2022/tslib.mjs"; import "https://esm.sh/zod@3.22.4/es2022/other.mjs";"#,
            ),
            ("https://esm.sh/zod@3.22.4/es2022/other.mjs", "export {}"),
            ("https://esm.sh/v135/tslib@2.6.2/es2022/tslib.mjs", "export {}"),
            ("https://esm.sh/jsr/@std/path@1.0.0", "export {}"),
            ("https://example.org/lib@1.2/a.js", "export {}"),
        ]);
        let mut lock = HashMap::new();
        lock.insert(
            "https://esm.sh/zod@3.22.4/es2022/zod.mjs".to_string(),
            "sha256:ab".to_string(),
        );
        let items = dependency_items(&b, Some("esm.sh"), &lock).unwrap();
        let get = |n: &str| items.iter().find(|i| i.name == n).unwrap();
        assert_eq!(items.len(), 4);
        let z = get("zod");
        assert_eq!(
            (z.ecosystem.as_str(), z.version.as_str(), z.direct),
            ("npm", "3.22.4", true)
        );
        assert_eq!(z.integrity.as_deref(), Some("sha256:ab"));
        let t = get("tslib");
        assert!(!t.direct);
        assert_eq!(t.parents, vec!["zod@3.22.4"]);
        let p = get("@std/path");
        assert_eq!(
            (p.ecosystem.as_str(), p.version.as_str(), p.direct),
            ("jsr", "1.0.0", true)
        );
        let u = get("example.org/lib");
        assert_eq!(
            (u.ecosystem.as_str(), u.version.as_str(), u.direct),
            ("url", "1.2", false)
        );
    }

    use axum::body::Body as AxBody;
    use http::{Method, Request};
    use rt_types::{Access, Digest, Listener, RouteEntry, RouteSnapshot, RuntimeKind, TriggerSwitches, VersionNo};
    use tower::ServiceExt;

    use crate::test_support::{node, service, tenant, TestNode};

    fn route(n: &TestNode, t: rt_types::TenantId, svc: rt_types::ServiceId, access: Access) {
        n.state.routes.swap(&RouteSnapshot {
            generation: 1,
            entries: vec![RouteEntry {
                tenant: t,
                service: svc,
                slug: "app".into(),
                runtime: RuntimeKind::Deno,
                version: VersionNo::default(),
                digest: Digest::of(b"x"),
                access,
                triggers: TriggerSwitches::default(),
                ingress: Default::default(),
                profile: None,
                hosts: vec![],
                project: rt_types::ProjectId::new(),
                environment: rt_types::DEFAULT_ENVIRONMENT.into(),
                call: Default::default(),
                isolated: false,
            }],
            sdk: Default::default(),
        });
    }

    async fn hit(n: &TestNode, listener: Listener) -> http::Response<AxBody> {
        let req = Request::builder().uri("/s/app/x").body(AxBody::empty()).unwrap();
        crate::invoke_router(n.state.clone(), listener)
            .oneshot(req)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_blocked_service_refuses_public_ingress_only_until_unblocked() {
        let n = node().await;
        let t = tenant(&n, "acme").await;
        let svc = service(&n, t, "app", json!({})).await;
        let url = format!("/v1/services/{svc}/public-block");

        let (st, _, _) = n
            .call(
                Method::PUT,
                &url,
                Some(t),
                Some(json!({"reason": "x", "level": "bogus"})),
            )
            .await;
        assert!(st.is_client_error(), "{st}");

        let (st, _, view) = n
            .call(
                Method::PUT,
                &url,
                Some(t),
                Some(json!({"reason": "CVE-1 in zod", "level": "high"})),
            )
            .await;
        assert_eq!(st, StatusCode::OK, "{view}");
        assert_eq!(view["public_block"]["level"], "high");
        assert!(view["public_block"]["since"].as_i64().unwrap() > 0);
        let (_, _, got) = n.call(Method::GET, &format!("/v1/services/{svc}"), Some(t), None).await;
        assert_eq!(got["public_block"]["reason"], "CVE-1 in zod");
        assert!(n.audit.0.lock().iter().any(|e| e.action == "service.public_blocked"));

        route(&n, t, svc, Access::Public);
        let r = hit(&n, Listener::Public).await;
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers()["retry-after"], "300");
        assert_eq!(r.headers()["x-rt-reason"], "service_blocked");
        let internal = hit(&n, Listener::Internal).await;
        assert_ne!(
            internal.headers().get("x-rt-reason").map(|v| v.as_bytes()),
            Some(&b"service_blocked"[..])
        );

        let (st, _, _) = n.call(Method::DELETE, &url, Some(t), None).await;
        assert_eq!(st, StatusCode::NO_CONTENT);
        route(&n, t, svc, Access::Public);
        let r = hit(&n, Listener::Public).await;
        assert_ne!(
            r.headers().get("x-rt-reason").map(|v| v.as_bytes()),
            Some(&b"service_blocked"[..])
        );
        let (_, _, got) = n.call(Method::GET, &format!("/v1/services/{svc}"), Some(t), None).await;
        assert!(got.get("public_block").is_none());
    }

    struct OneKey(rt_types::ApiKey);
    impl rt_sec::KeyLookup for OneKey {
        fn find(&self, id: rt_types::KeyId) -> Option<rt_types::ApiKey> {
            (id == self.0.id).then(|| self.0.clone())
        }
    }

    /// Send one control request as the tenant key `secret` (the test node's own authenticator knows only the root token).
    async fn as_key(
        n: &TestNode,
        t: rt_types::TenantId,
        secret: &str,
        method: Method,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> StatusCode {
        let t = n.state.meta.list_keys(t).await.unwrap();
        let key = t.into_iter().next().expect("key");
        let mut state = n.state.clone();
        state.auth = std::sync::Arc::new(rt_sec::DefaultAuthenticator::new(
            None,
            state.hasher.clone(),
            std::sync::Arc::new(OneKey(key)),
            std::sync::Arc::new(rt_sec::SystemClock),
        ));
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {secret}"));
        let body = match body {
            Some(v) => {
                req = req.header("content-type", "application/json");
                AxBody::from(v.to_string())
            }
            None => AxBody::empty(),
        };
        crate::control_router(state)
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn a_key_access_service_is_blocked_publicly_but_not_on_the_internal_listener() {
        let n = node().await;
        let t = tenant(&n, "acme").await;
        let svc = service(&n, t, "app", json!({})).await;
        let url = format!("/v1/services/{svc}/public-block");
        let (st, _, v) = n
            .call(Method::PUT, &url, Some(t), Some(json!({"reason": "r", "level": "low"})))
            .await;
        assert_eq!(st, StatusCode::OK, "{v}");
        route(&n, t, svc, Access::Key);
        let r = hit(&n, Listener::Public).await;
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers()["x-rt-reason"], "service_blocked");
        let internal = hit(&n, Listener::Internal).await;
        assert_ne!(
            internal.headers().get("x-rt-reason").map(|v| v.as_bytes()),
            Some(&b"service_blocked"[..])
        );
    }

    #[tokio::test]
    async fn every_level_is_accepted_and_an_unknown_one_is_a_400() {
        let n = node().await;
        let t = tenant(&n, "acme").await;
        let svc = service(&n, t, "app", json!({})).await;
        let url = format!("/v1/services/{svc}/public-block");
        for l in ["low", "medium", "high"] {
            let (st, _, v) = n
                .call(Method::PUT, &url, Some(t), Some(json!({"reason": "r", "level": l})))
                .await;
            assert_eq!(st, StatusCode::OK, "{v}");
            assert_eq!(v["public_block"]["level"], l);
        }
        let (st, _, v) = n
            .call(
                Method::PUT,
                &url,
                Some(t),
                Some(json!({"reason": "r", "level": "critical"})),
            )
            .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
        let (_, _, got) = n.call(Method::GET, &format!("/v1/services/{svc}"), Some(t), None).await;
        assert_eq!(got["public_block"]["level"], "high", "a refused level changes nothing");
    }

    #[tokio::test]
    async fn setting_a_block_needs_services_write_and_stays_inside_the_tenant() {
        let n = node().await;
        let t = tenant(&n, "acme").await;
        let other = tenant(&n, "beta").await;
        let svc = service(&n, t, "app", json!({})).await;
        let url = format!("/v1/services/{svc}/public-block");
        let body = json!({"reason": "r", "level": "low"});

        let (st, _, k) = n
            .call(
                Method::POST,
                "/v1/keys",
                Some(t),
                Some(json!({"scopes": ["services:read"]})),
            )
            .await;
        assert_eq!(st, StatusCode::CREATED, "{k}");
        let secret = k["secret"].as_str().expect("secret").to_string();
        assert_eq!(
            as_key(&n, t, &secret, Method::PUT, &url, Some(body.clone())).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            as_key(&n, t, &secret, Method::DELETE, &url, None).await,
            StatusCode::FORBIDDEN
        );

        let (st, _, v) = n.call(Method::PUT, &url, Some(other), Some(body)).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{v}");
        let (st, _, v) = n.call(Method::DELETE, &url, Some(other), None).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{v}");
        let (_, _, got) = n.call(Method::GET, &format!("/v1/services/{svc}"), Some(t), None).await;
        assert!(got.get("public_block").is_none());
    }

    #[tokio::test]
    async fn dependencies_of_another_tenant_or_an_unknown_version_are_404() {
        let n = node().await;
        let t = tenant(&n, "acme").await;
        let other = tenant(&n, "beta").await;
        let svc = service(&n, t, "app", json!({})).await;
        let (st, _, v) = n
            .call(
                Method::GET,
                &format!("/v1/services/{svc}/versions/1/dependencies"),
                Some(other),
                None,
            )
            .await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{v}");
        let (st, _, v) = n
            .call(
                Method::GET,
                &format!("/v1/services/{svc}/versions/999/dependencies"),
                Some(t),
                None,
            )
            .await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{v}");
    }
}
