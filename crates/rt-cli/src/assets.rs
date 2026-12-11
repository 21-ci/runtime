//! Static assets of a project: walking `assets.directory`, ignore globs, content hashes and the
//! body of `POST /v1/services/{id}/asset-uploads` (docs/design/project-config.md §4.1).

use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::error::{CliError, Result};
use crate::project::Assets;

pub const DEFAULT_IGNORE: &[&str] = &[".*", "node_modules"];

#[derive(Debug, Clone)]
pub struct AssetFile {
    /// `/rel/path` as served.
    pub path: String,
    pub abs: PathBuf,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Default)]
pub struct Scan {
    pub files: Vec<AssetFile>,
    pub headers_file: Option<String>,
    pub redirects_file: Option<String>,
}

/// `*` (no `/`), `**` (anything), `?` (one character, not `/`).
pub fn glob_match(pat: &str, text: &str) -> bool {
    fn go(p: &[u8], t: &[u8]) -> bool {
        match p.first() {
            None => t.is_empty(),
            Some(b'*') => {
                let double = p.get(1) == Some(&b'*');
                let rest = &p[if double { 2 } else { 1 }..];
                if double && rest.first() == Some(&b'/') && go(&rest[1..], t) {
                    return true;
                }
                for i in 0..=t.len() {
                    if go(rest, &t[i..]) {
                        return true;
                    }
                    if !double && t.get(i) == Some(&b'/') {
                        break;
                    }
                }
                false
            }
            Some(b'?') => !t.is_empty() && t[0] != b'/' && go(&p[1..], &t[1..]),
            Some(c) => t.first() == Some(c) && go(&p[1..], &t[1..]),
        }
    }
    go(pat.as_bytes(), text.as_bytes())
}

/// A pattern without `/` matches any path component; one with `/` matches the path from the
/// root or any directory prefix of it.
pub fn ignored(rel: &str, patterns: &[String]) -> bool {
    let comps: Vec<&str> = rel.split('/').collect();
    patterns.iter().any(|pat| {
        let pat = pat.trim_start_matches('/').trim_end_matches('/');
        if pat.contains('/') {
            (1..=comps.len()).any(|n| glob_match(pat, &comps[..n].join("/")))
        } else {
            comps.iter().any(|c| glob_match(pat, c))
        }
    })
}

fn walk(dir: &Path, rel: &str, patterns: &[String], out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    let bad = |e: std::io::Error| CliError::usage(format!("{}: {e}", dir.display()));
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .map_err(bad)?
        .collect::<std::io::Result<_>>()
        .map_err(bad)?;
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let name = e.file_name().to_string_lossy().into_owned();
        let r = if rel.is_empty() {
            name.clone()
        } else {
            format!("{rel}/{name}")
        };
        if ignored(&r, patterns) {
            continue;
        }
        let ft = e.file_type().map_err(bad)?;
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            walk(&e.path(), &r, patterns, out)?;
        } else if ft.is_file() {
            out.push((r, e.path()));
        }
    }
    Ok(())
}

/// Hash every servable file under `root/assets.directory`. `_headers` and `_redirects` at its
/// top are read as text and never served.
pub fn scan(root: &Path, a: &Assets) -> Result<Scan> {
    let dir = root.join(&a.directory);
    if !dir.is_dir() {
        return Err(CliError::usage(format!(
            "assets.directory {} does not exist (does the build command create it?)",
            dir.display()
        )));
    }
    let patterns: Vec<String> = a
        .ignore
        .clone()
        .unwrap_or_else(|| DEFAULT_IGNORE.iter().map(|s| s.to_string()).collect());
    let mut found = Vec::new();
    walk(&dir, "", &patterns, &mut found)?;
    let mut s = Scan::default();
    for (rel, abs) in found {
        let read = |p: &Path| std::fs::read(p).map_err(|e| CliError::usage(format!("{}: {e}", p.display())));
        match rel.as_str() {
            "_headers" => s.headers_file = Some(String::from_utf8_lossy(&read(&abs)?).into_owned()),
            "_redirects" => s.redirects_file = Some(String::from_utf8_lossy(&read(&abs)?).into_owned()),
            _ => {
                let bytes = read(&abs)?;
                s.files.push(AssetFile {
                    path: format!("/{rel}"),
                    abs,
                    sha256: hex::encode(Sha256::digest(&bytes)),
                    size: bytes.len() as u64,
                });
            }
        }
    }
    Ok(s)
}

/// Body of `POST /v1/services/{id}/asset-uploads`.
pub fn upload_body(s: &Scan, a: &Assets) -> Value {
    let files: Map<String, Value> = s
        .files
        .iter()
        .map(|f| (f.path.clone(), json!({"sha256": f.sha256, "size": f.size})))
        .collect();
    let mut config = Map::new();
    config.insert(
        "not_found_handling".into(),
        json!(a.not_found_handling.as_deref().unwrap_or("none")),
    );
    config.insert(
        "html_handling".into(),
        json!(a.html_handling.as_deref().unwrap_or("auto-trailing-slash")),
    );
    config.insert(
        "run_worker_first".into(),
        a.run_worker_first.clone().unwrap_or(json!(false)),
    );
    if let Some(b) = &a.binding {
        config.insert("binding".into(), json!(b));
    }
    let mut body = Map::new();
    body.insert("files".into(), Value::Object(files));
    body.insert("config".into(), Value::Object(config));
    if let Some(h) = &s.headers_file {
        body.insert("headers_file".into(), json!(h));
    }
    if let Some(r) = &s.redirects_file {
        body.insert("redirects_file".into(), json!(r));
    }
    Value::Object(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pats(p: &[&str]) -> Vec<String> {
        p.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn glob_basics() {
        assert!(glob_match("*.map", "a.map"));
        assert!(!glob_match("*.map", "d/a.map"));
        assert!(glob_match("**/*.map", "d/e/a.map"));
        assert!(glob_match("**/*.map", "a.map"));
        assert!(glob_match("a?c", "abc"));
        assert!(!glob_match("a?c", "a/c"));
        assert!(glob_match("img/**", "img/x/y.png"));
    }

    #[test]
    fn ignore_matches_components_and_prefixes() {
        let p = pats(&[".*", "node_modules", "private/**", "tmp/cache"]);
        assert!(ignored(".git/config", &p));
        assert!(ignored("a/.env", &p));
        assert!(ignored("a/node_modules/x.js", &p));
        assert!(ignored("private/k.txt", &p));
        assert!(ignored("tmp/cache/z", &p));
        assert!(!ignored("tmp/other", &p));
        assert!(!ignored("index.html", &p));
    }

    #[test]
    fn scan_hashes_files_and_splits_control_files() {
        let d = tempfile::tempdir().unwrap();
        let dist = d.path().join("dist");
        std::fs::create_dir_all(dist.join("img")).unwrap();
        std::fs::create_dir_all(dist.join("node_modules")).unwrap();
        std::fs::write(dist.join("index.html"), "hi").unwrap();
        std::fs::write(dist.join("img/a.png"), "png").unwrap();
        std::fs::write(dist.join(".hidden"), "x").unwrap();
        std::fs::write(dist.join("node_modules/x.js"), "x").unwrap();
        std::fs::write(dist.join("_headers"), "/*\n  X-A: 1\n").unwrap();
        std::fs::write(dist.join("_redirects"), "/a /b 301\n").unwrap();
        let a = Assets {
            directory: "dist".into(),
            not_found_handling: Some("single-page-application".into()),
            html_handling: None,
            run_worker_first: None,
            binding: Some("ASSETS".into()),
            ignore: None,
        };
        let s = scan(d.path(), &a).unwrap();
        let paths: Vec<_> = s.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["/img/a.png", "/index.html"]);
        assert_eq!(
            s.files[1].sha256,
            "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4"
        );
        assert!(s.headers_file.unwrap().contains("X-A"));
        assert_eq!(s.redirects_file.as_deref(), Some("/a /b 301\n"));
        let body = upload_body(&scan(d.path(), &a).unwrap(), &a);
        assert_eq!(body["files"]["/index.html"]["size"], 2);
        assert_eq!(body["config"]["not_found_handling"], "single-page-application");
        assert_eq!(body["config"]["binding"], "ASSETS");
        assert_eq!(body["config"]["run_worker_first"], false);
    }

    #[test]
    fn missing_directory_is_a_usage_error() {
        let d = tempfile::tempdir().unwrap();
        let a = Assets {
            directory: "nope".into(),
            not_found_handling: None,
            html_handling: None,
            run_worker_first: None,
            binding: None,
            ignore: None,
        };
        assert_eq!(scan(d.path(), &a).unwrap_err().exit_code(), 2);
    }
}
