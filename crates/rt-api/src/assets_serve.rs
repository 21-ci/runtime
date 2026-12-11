//! Serving static assets from the invoke router (docs/design/project-config.md §4.3).
//!
//! Order for a `GET`/`HEAD` routed to a service version with assets: `_redirects`, worker-first
//! globs, asset lookup with `html_handling`, then `not_found_handling`. Anything else goes to the
//! handler ([`Served::Handler`]). Bodies stream from the blob store via `file_response`.

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use rt_types::RouteEntry;

use crate::assets::{substitute, AssetSite, Assets, HtmlHandling, NotFound, WorkerFirst};
use crate::error::ApiError;
use crate::file_response::{file_response, parse_range};

/// What the asset layer decided.
pub enum Served {
    /// Answer with this response.
    Response(Response),
    /// Not an asset request: run the handler (or 404 when the service has none).
    Handler,
}

/// One asset path to try and, when it hits, the canonical URL to redirect to instead of serving.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Cand {
    pub asset: String,
    pub redirect: Option<String>,
}

fn cand(asset: impl Into<String>, redirect: Option<String>) -> Cand {
    Cand {
        asset: asset.into(),
        redirect,
    }
}

/// The ordered asset paths for `path` under `mode`.
pub(crate) fn plan_html(mode: HtmlHandling, path: &str) -> Vec<Cand> {
    let dir_slash = path.ends_with('/');
    let trimmed = path.trim_end_matches('/');
    let html_form = |p: &str| -> Option<String> {
        // `/x/index.html` -> `/x/`, `/x.html` -> `/x`
        p.strip_suffix(".html").map(|b| match b.strip_suffix("/index") {
            Some(d) => format!("{d}/"),
            None if b == "/index" => "/".to_string(),
            None => b.to_string(),
        })
    };
    match mode {
        HtmlHandling::None => vec![cand(path, None)],
        HtmlHandling::Auto => {
            if dir_slash {
                let mut v = vec![cand(format!("{path}index.html"), None)];
                if !trimmed.is_empty() {
                    v.push(cand(format!("{trimmed}.html"), Some(trimmed.to_string())));
                }
                v
            } else if let Some(t) = html_form(path) {
                vec![cand(path, Some(t))]
            } else {
                vec![
                    cand(path, None),
                    cand(format!("{path}.html"), None),
                    cand(format!("{path}/index.html"), Some(format!("{path}/"))),
                ]
            }
        }
        HtmlHandling::Force => {
            if dir_slash {
                vec![cand(format!("{path}index.html"), None)]
            } else if let Some(t) = html_form(path) {
                let t = if t.ends_with('/') { t } else { format!("{t}/") };
                vec![cand(path, Some(t))]
            } else {
                let to = format!("{path}/");
                vec![
                    cand(path, None),
                    cand(format!("{path}.html"), Some(to.clone())),
                    cand(format!("{path}/index.html"), Some(to)),
                ]
            }
        }
        HtmlHandling::Drop => {
            if path == "/" {
                vec![cand("/index.html", None)]
            } else if dir_slash {
                let to = Some(trimmed.to_string());
                vec![
                    cand(format!("{trimmed}.html"), to.clone()),
                    cand(format!("{path}index.html"), to),
                ]
            } else if let Some(t) = html_form(path) {
                let t = if t == "/" {
                    t
                } else {
                    t.trim_end_matches('/').to_string()
                };
                vec![cand(path, Some(t))]
            } else {
                vec![
                    cand(path, None),
                    cand(format!("{path}.html"), None),
                    cand(format!("{path}/index.html"), None),
                ]
            }
        }
    }
}

/// The `404.html` nearest to `path`, walking up to the root.
pub(crate) fn not_found_candidates(path: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut dir = path.rsplit_once('/').map_or("", |(d, _)| d).to_string();
    loop {
        out.push(format!("{dir}/404.html"));
        match dir.rsplit_once('/') {
            Some((up, _)) => dir = up.to_string(),
            None => break,
        }
    }
    out
}

/// `Cache-Control` for an asset path.
pub(crate) fn cache_control(path: &str, content_type: &str) -> &'static str {
    const IMMUTABLE: &str = "public, max-age=31536000, immutable";
    if content_type.starts_with("text/html") {
        return "public, max-age=0, must-revalidate";
    }
    if path.starts_with("/_astro/") || path.starts_with("/assets/") || hashed_name(path) {
        return IMMUTABLE;
    }
    "public, max-age=3600"
}

/// `name.<hex8+>.ext` or `name-<[A-Za-z0-9_-]{8+}>.ext`.
fn hashed_name(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let Some((stem, _ext)) = name.rsplit_once('.') else {
        return false;
    };
    if let Some((_, parts)) = stem.split_once('.') {
        if parts
            .split('.')
            .any(|p| p.len() >= 8 && p.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return true;
        }
    }
    stem.split_once('-').is_some_and(|(_, rest)| {
        rest.len() >= 8
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    })
}

fn accepts(h: &HeaderMap, coding: &str) -> bool {
    h.get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',').any(|t| {
                let mut it = t.split(';');
                let name = it.next().unwrap_or("").trim();
                let q0 = it.any(|p| {
                    matches!(
                        p.trim().replace(' ', "").as_str(),
                        "q=0" | "q=0.0" | "q=0.00" | "q=0.000"
                    )
                });
                name.eq_ignore_ascii_case(coding) && !q0
            })
        })
}

fn etag_matches(h: &HeaderMap, etag: &str) -> bool {
    let Some(v) = h.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    v.split(',').any(|t| {
        let t = t.trim();
        t == "*" || t.trim_start_matches("W/").trim_matches('"') == etag
    })
}

fn redirect(status: u16, location: &str) -> Response {
    let mut r = Response::new(Body::empty());
    *r.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::PERMANENT_REDIRECT);
    if let Ok(v) = HeaderValue::from_str(location) {
        r.headers_mut().insert(header::LOCATION, v);
    }
    r
}

/// The `Location` for a redirect target: path targets keep the route's base path and the query.
fn location(base_path: &str, to: &str, query: Option<&str>) -> String {
    let mut out = if to.starts_with('/') {
        format!("{base_path}{to}")
    } else {
        to.to_string()
    };
    if let Some(q) = query.filter(|q| !q.is_empty() && !to.contains('?')) {
        out.push('?');
        out.push_str(q);
    }
    out
}

/// A `308` to `host`'s `redirect_to` (a redirect-only or `redirect_from` host), keeping path and query.
pub fn host_redirect_response(to: &str, scheme: &str, path: &str, query: Option<&str>) -> Response {
    let mut loc = format!("{scheme}://{to}{path}");
    if let Some(q) = query.filter(|q| !q.is_empty()) {
        loc.push('?');
        loc.push_str(q);
    }
    redirect(308, &loc)
}

fn apply_headers(resp: &mut Response, site: &AssetSite, path: &str) {
    let h = resp.headers_mut();
    let mut touched: Vec<HeaderName> = Vec::new();
    for (pat, rule) in &site.headers {
        if pat.matches(path).is_none() {
            continue;
        }
        for name in &rule.unset {
            if let Ok(n) = HeaderName::from_bytes(name.as_bytes()) {
                h.remove(&n);
            }
        }
        for (k, v) in &rule.set {
            let (Ok(n), Ok(v)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(v)) else {
                continue;
            };
            if touched.contains(&n) {
                h.append(n, v);
            } else {
                touched.push(n.clone());
                h.insert(n, v);
            }
        }
    }
}

/// Serve `entry`'s assets for a request, or hand it to the handler.
pub async fn serve(
    assets: &Assets,
    entry: &RouteEntry,
    path: &str,
    base_path: &str,
    query: Option<&str>,
    method: &Method,
    headers: &HeaderMap,
) -> Served {
    let site = match assets.site(entry.service, entry.version).await {
        Ok(Some(s)) => s,
        Ok(None) => return Served::Handler,
        Err(e) => return Served::Response(e.into_response()),
    };
    if method != Method::GET && method != Method::HEAD {
        return Served::Handler;
    }
    match run(assets, &site, entry, path, base_path, query, method, headers).await {
        Ok(s) => s,
        Err(e) => Served::Response(e.into_response()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    assets: &Assets,
    site: &AssetSite,
    entry: &RouteEntry,
    path: &str,
    base_path: &str,
    query: Option<&str>,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Served, ApiError> {
    let mut path = path.to_string();
    // 2. `_redirects`
    for (pat, rule) in &site.redirects {
        if let Some(caps) = pat.matches(&path) {
            let to = substitute(&rule.to, &caps);
            if rule.status == 200 {
                path = to;
            } else {
                return Ok(Served::Response(redirect(
                    rule.status,
                    &location(base_path, &to, query),
                )));
            }
            break;
        }
    }
    // 3. worker first
    let worker_first = match &site.worker_first {
        WorkerFirst::Never => false,
        WorkerFirst::Always => true,
        WorkerFirst::Globs(g) => g.iter().any(|p| p.matches(&path).is_some()),
    };
    if worker_first {
        return Ok(Served::Handler);
    }
    // 4. lookup
    for c in plan_html(site.html, &path) {
        if let Some(e) = assets.meta.asset_get(entry.service, entry.version, &c.asset).await? {
            if let Some(to) = c.redirect {
                return Ok(Served::Response(redirect(308, &location(base_path, &to, query))));
            }
            return respond(assets, site, entry, &path, e, StatusCode::OK, method, headers)
                .await
                .map(Served::Response);
        }
    }
    // 5. miss
    let fallback = match site.not_found {
        NotFound::None => return Ok(Served::Handler),
        NotFound::Spa => vec!["/index.html".to_string()],
        NotFound::Page404 => not_found_candidates(&path),
    };
    let status = if site.not_found == NotFound::Spa {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for p in fallback {
        if let Some(e) = assets.meta.asset_get(entry.service, entry.version, &p).await? {
            return respond(assets, site, entry, &path, e, status, method, headers)
                .await
                .map(Served::Response);
        }
    }
    Ok(Served::Handler)
}

#[allow(clippy::too_many_arguments)]
async fn respond(
    assets: &Assets,
    site: &AssetSite,
    entry: &RouteEntry,
    req_path: &str,
    e: rt_store::AssetEntry,
    status: StatusCode,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    // Precompressed sibling, when the client takes it.
    let mut encoding = None;
    let (mut sha, mut size) = (e.sha256.clone(), e.size);
    for (ext, coding) in [(".br", "br"), (".gz", "gzip")] {
        if !accepts(headers, coding) {
            continue;
        }
        if let Some(v) = assets
            .meta
            .asset_get(entry.service, entry.version, &format!("{}{ext}", e.path))
            .await?
        {
            sha = v.sha256;
            size = v.size;
            encoding = Some(coding);
            break;
        }
    }
    let etag = sha[..32.min(sha.len())].to_string();
    let cache = cache_control(&e.path, &e.content_type);
    let mut resp = if status == StatusCode::OK && etag_matches(headers, &etag) {
        let mut r = Response::new(Body::empty());
        *r.status_mut() = StatusCode::NOT_MODIFIED;
        if let Ok(v) = HeaderValue::from_str(&format!("\"{etag}\"")) {
            r.headers_mut().insert(header::ETAG, v);
        }
        r
    } else {
        let range = match parse_range(headers) {
            Ok(r) if status == StatusCode::OK => r,
            Ok(_) => None,
            Err(resp) => return Ok(resp),
        };
        let blob = assets.store.blob_path(entry.tenant, &sha)?;
        let mut r = file_response(&blob, size, "application/octet-stream", Some(&etag), range, ()).await?;
        if let Ok(v) = HeaderValue::from_str(&e.content_type) {
            r.headers_mut().insert(header::CONTENT_TYPE, v);
        }
        if status != StatusCode::OK {
            *r.status_mut() = status;
        }
        r
    };
    let h = resp.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    if let Some(c) = encoding {
        h.insert(header::CONTENT_ENCODING, HeaderValue::from_static(c));
    }
    h.append(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    apply_headers(&mut resp, site, req_path);
    if method == Method::HEAD {
        *resp.body_mut() = Body::empty();
    }
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths(mode: HtmlHandling, p: &str) -> Vec<(String, Option<String>)> {
        plan_html(mode, p).into_iter().map(|c| (c.asset, c.redirect)).collect()
    }
    fn s(x: &str) -> String {
        x.to_string()
    }

    #[test]
    fn auto_serves_clean_urls_and_redirects_html_forms() {
        let v = paths(HtmlHandling::Auto, "/about");
        assert_eq!(v[0], (s("/about"), None));
        assert_eq!(v[1], (s("/about.html"), None));
        assert_eq!(v[2], (s("/about/index.html"), Some(s("/about/"))));
        assert_eq!(
            paths(HtmlHandling::Auto, "/about.html"),
            vec![(s("/about.html"), Some(s("/about")))]
        );
        assert_eq!(
            paths(HtmlHandling::Auto, "/a/index.html"),
            vec![(s("/a/index.html"), Some(s("/a/")))]
        );
        assert_eq!(
            paths(HtmlHandling::Auto, "/index.html"),
            vec![(s("/index.html"), Some(s("/")))]
        );
        assert_eq!(paths(HtmlHandling::Auto, "/")[0], (s("/index.html"), None));
        assert_eq!(paths(HtmlHandling::Auto, "/a/")[1], (s("/a.html"), Some(s("/a"))));
    }

    #[test]
    fn force_and_drop_pick_the_canonical_slash() {
        assert_eq!(paths(HtmlHandling::Force, "/a")[1], (s("/a.html"), Some(s("/a/"))));
        assert_eq!(paths(HtmlHandling::Force, "/a/"), vec![(s("/a/index.html"), None)]);
        assert_eq!(paths(HtmlHandling::Drop, "/a/")[0], (s("/a.html"), Some(s("/a"))));
        assert_eq!(paths(HtmlHandling::Drop, "/a")[1], (s("/a.html"), None));
        assert_eq!(paths(HtmlHandling::Drop, "/"), vec![(s("/index.html"), None)]);
        assert_eq!(paths(HtmlHandling::None, "/a"), vec![(s("/a"), None)]);
    }

    #[test]
    fn not_found_walks_up_to_the_root() {
        assert_eq!(
            not_found_candidates("/a/b/c.txt"),
            vec!["/a/b/404.html", "/a/404.html", "/404.html"]
        );
        assert_eq!(not_found_candidates("/x"), vec!["/404.html"]);
    }

    #[test]
    fn cache_control_tiers() {
        let imm = "public, max-age=31536000, immutable";
        assert_eq!(
            cache_control("/a.html", "text/html; charset=utf-8"),
            "public, max-age=0, must-revalidate"
        );
        assert_eq!(cache_control("/_astro/x.js", "text/javascript"), imm);
        assert_eq!(cache_control("/assets/x.png", "image/png"), imm);
        assert_eq!(cache_control("/app.1a2b3c4d5e.js", "text/javascript"), imm);
        assert_eq!(cache_control("/app-Ab12_cD34.js", "text/javascript"), imm);
        assert_eq!(cache_control("/logo.png", "image/png"), "public, max-age=3600");
    }

    #[test]
    fn etag_and_encoding_headers() {
        let mut h = HeaderMap::new();
        h.insert(header::IF_NONE_MATCH, HeaderValue::from_static("W/\"abc\", \"def\""));
        assert!(etag_matches(&h, "def"));
        assert!(etag_matches(&h, "abc"));
        assert!(!etag_matches(&h, "zzz"));
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip, br;q=0"));
        assert!(accepts(&h, "gzip"));
        assert!(!accepts(&h, "br"));
    }

    #[test]
    fn locations_keep_base_path_and_query() {
        assert_eq!(location("/s/a", "/x", Some("q=1")), "/s/a/x?q=1");
        assert_eq!(location("/s/a", "https://e.com/x", None), "https://e.com/x");
        assert_eq!(location("", "/x?y=1", Some("q=1")), "/x?y=1");
    }

    #[test]
    fn header_rules_replace_defaults_and_join_repeats() {
        use crate::assets::{HeaderRule, Pattern};
        let rule = |set: Vec<(&str, &str)>, unset: Vec<&str>| HeaderRule {
            pattern: s("/*"),
            set: set.into_iter().map(|(a, b)| (s(a), s(b))).collect(),
            unset: unset.into_iter().map(s).collect(),
        };
        let site = AssetSite {
            not_found: NotFound::None,
            html: HtmlHandling::Auto,
            worker_first: WorkerFirst::Never,
            binding: None,
            headers: vec![
                (
                    Pattern::new("/*"),
                    rule(vec![("cache-control", "no-store"), ("x-a", "1")], vec![]),
                ),
                (Pattern::new("/p/*"), rule(vec![("x-a", "2")], vec!["x-gone"])),
            ],
            redirects: vec![],
        };
        let mut r = Response::new(Body::empty());
        r.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("public"));
        r.headers_mut().insert("x-gone", HeaderValue::from_static("y"));
        apply_headers(&mut r, &site, "/p/z");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
        assert!(r.headers().get("x-gone").is_none());
        let a: Vec<_> = r.headers().get_all("x-a").iter().collect();
        assert_eq!(a, ["1", "2"]);
    }
}
