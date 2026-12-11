//! `21ci deploy`: build -> asset upload -> apply dry-run diff -> version -> apply
//! (docs/design/project-config.md §3.1). `pub(super)` pieces are shared by `dev`.

use std::io::{BufRead, IsTerminal, Write};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use reqwest::header::CONTENT_TYPE;
use reqwest::Method;
use serde_json::{json, Value};

use super::push::{step, str_of, wait_for_build};
use super::{lookup_slug, App};
use crate::cli::DeployArgs;
use crate::client::Client;
use crate::error::{CliError, Result};
use crate::fmt;
use crate::project::{self, Effective};

pub struct Opts {
    pub create: bool,
    pub create_project: bool,
    pub yes: bool,
    pub dry_run: bool,
    pub build: bool,
    pub wait: bool,
    pub wait_timeout: std::time::Duration,
    pub wait_interval: std::time::Duration,
    pub domains: bool,
}

pub fn run(app: &App, a: &DeployArgs) -> Result<()> {
    let eff = project::load(a.project.file.as_deref(), a.project.env.as_deref())?;
    let o = Opts {
        create: a.create,
        create_project: a.create_project,
        yes: a.yes,
        dry_run: a.dry_run,
        build: !a.no_build,
        wait: a.wait,
        wait_timeout: a.wait_timeout,
        wait_interval: a.wait_interval,
        domains: true,
    };
    pipeline(app, &app.client()?, &eff, &o)
}

fn confirm(question: &str) -> Result<bool> {
    if !std::io::stdin().is_terminal() {
        return Err(CliError::usage(
            "refusing to continue without --yes (stdin is not a terminal)",
        ));
    }
    eprint!("{question} [y/N] ");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    Ok(matches!(line.trim(), "y" | "Y" | "yes"))
}

/// The id of the project's service, or `not_found`.
pub fn service_id(c: &Client, e: &Effective) -> Result<String> {
    match lookup_slug(c, &e.slug)? {
        Some(v) => Ok(str_of(&v, "id").to_string()),
        None => Err(CliError::not_found(format!(
            "service \"{}\" not found (run `21ci deploy --create`)",
            e.slug
        ))),
    }
}

/// Find the service; create it (and the project) when allowed or confirmed.
pub fn ensure_service(app: &App, c: &Client, e: &Effective, o: &Opts) -> Result<Option<String>> {
    if let Some(v) = lookup_slug(c, &e.slug)? {
        return Ok(Some(str_of(&v, "id").to_string()));
    }
    if o.dry_run && !o.create {
        return Ok(None);
    }
    if !o.create && !o.yes && !confirm(&format!("Service {} does not exist. Create it?", e.slug))? {
        return Err(CliError::not_found(format!("service \"{}\" not found", e.slug)));
    }
    if !o.create && o.yes {
        return Err(CliError::not_found(format!(
            "service \"{}\" not found (use --create to create it)",
            e.slug
        )));
    }
    if o.create_project {
        match c.post(
            "/v1/projects",
            &json!({"slug": e.project, "environments": [e.environment]}),
        ) {
            Ok(_) => {}
            Err(CliError::Api { status: Some(409), .. }) => {}
            Err(er) => return Err(er),
        }
    }
    let body = json!({"slug": e.slug, "runtime": e.runtime(), "name": e.slug,
                      "project": e.project, "environment": e.environment});
    let v = c.post("/v1/services", &body)?;
    step(app, "Service", &format!("{} created", str_of(&v, "id")));
    Ok(Some(str_of(&v, "id").to_string()))
}

fn run_build(app: &App, e: &Effective) -> Result<()> {
    let Some(b) = &e.p.build else { return Ok(()) };
    let Some(cmd) = &b.command else { return Ok(()) };
    step(app, "Build", cmd);
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(cmd)
        .current_dir(e.root.join(b.cwd.as_deref().unwrap_or(".")))
        .env("RT_ENV", e.env.as_deref().unwrap_or(&e.environment))
        .envs(&b.env)
        .stdout(Stdio::from(std::io::stderr()))
        .status()
        .map_err(|er| CliError::failed(format!("cannot run the build command: {er}")))?;
    if !status.success() {
        return Err(CliError::failed(format!(
            "build command failed ({})",
            status
                .code()
                .map(|c| format!("exit {c}"))
                .unwrap_or_else(|| "signal".into())
        )));
    }
    Ok(())
}

fn build_artifact(e: &Effective) -> Result<crate::artifact::Artifact> {
    let main = e
        .main_path()
        .ok_or_else(|| CliError::usage("config_invalid: set `main` (no main.ts next to 21ci.toml)"))?;
    if e.is_wasm() || main.extension().is_some_and(|x| x == "wasm") {
        return crate::artifact::build(&main);
    }
    let dir = main
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| e.root.clone());
    let entry = main
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut skip = Vec::new();
    if let Some(a) = &e.p.assets {
        if let Ok(rel) = e.root.join(&a.directory).strip_prefix(&dir) {
            skip.push(rel.display().to_string());
        }
    }
    crate::artifact::bundle(&dir, &entry, &e.p.imports, &skip)
}

fn upload_assets(app: &App, c: &Client, id: &str, e: &Effective, dry: bool) -> Result<Option<(String, usize, usize)>> {
    let Some(a) = &e.p.assets else { return Ok(None) };
    let scan = crate::assets::scan(&e.root, a)?;
    if dry {
        step(
            app,
            "Assets",
            &format!("{} files (not uploaded: dry run)", scan.files.len()),
        );
        return Ok(None);
    }
    let r = c.post(
        &format!("/v1/services/{id}/asset-uploads"),
        &crate::assets::upload_body(&scan, a),
    )?;
    let upload_id = str_of(&r, "upload_id").to_string();
    let missing: Vec<String> = r
        .get("missing")
        .and_then(Value::as_array)
        .map(|m| m.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let todo: Vec<&crate::assets::AssetFile> = scan.files.iter().filter(|f| missing.contains(&f.sha256)).collect();
    let mut seen = std::collections::BTreeSet::new();
    let todo: Vec<_> = todo.into_iter().filter(|f| seen.insert(f.sha256.clone())).collect();
    let next = AtomicUsize::new(0);
    let err: Mutex<Option<CliError>> = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..4.min(todo.len()) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                let Some(f) = todo.get(i) else { break };
                let res = std::fs::read(&f.abs)
                    .map_err(|er| CliError::usage(format!("{}: {er}", f.abs.display())))
                    .and_then(|bytes| {
                        let path = format!("/v1/services/{id}/asset-uploads/{upload_id}/blobs/{}", f.sha256);
                        c.send(
                            c.req(Method::PUT, &path)
                                .header(CONTENT_TYPE, "application/octet-stream")
                                .body(bytes),
                        )
                        .map(drop)
                    });
                if let Err(er) = res {
                    *err.lock().unwrap() = Some(er);
                    break;
                }
            });
        }
    });
    if let Some(er) = err.into_inner().unwrap() {
        return Err(er);
    }
    step(
        app,
        "Assets",
        &format!(
            "{} files, {} uploaded, {} reused",
            scan.files.len(),
            todo.len(),
            scan.files.len() - todo.len()
        ),
    );
    Ok(Some((upload_id, todo.len(), scan.files.len() - todo.len())))
}

fn secret_hint(er: CliError, e: &Effective) -> CliError {
    if let CliError::Api { code, details, .. } = &er {
        if code == "secrets_missing" {
            let names: Vec<String> = details
                .get("missing")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
                .unwrap_or_default();
            let env = e.env.as_ref().map(|x| format!(" --env {x}")).unwrap_or_default();
            for n in names {
                fmt::note(&format!("set it with: 21ci secret put {n}{env}"));
            }
        }
    }
    er
}

fn print_changes(changes: &[Value]) {
    if changes.is_empty() {
        fmt::note("No configuration changes.");
        return;
    }
    for ch in changes {
        let sym = match str_of(ch, "op") {
            "add" | "create" => "+",
            "remove" | "delete" => "-",
            _ => "~",
        };
        let mut line = format!("  {sym} {} {}", str_of(ch, "kind"), str_of(ch, "key"));
        if let (Some(f), Some(t)) = (ch.get("from"), ch.get("to")) {
            line.push_str(&format!(": {} -> {}", fmt::compact(f), fmt::compact(t)));
        } else if let Some(t) = ch.get("to") {
            line.push_str(&format!(": {}", fmt::compact(t)));
        }
        fmt::note(&line);
    }
}

pub fn print_domains(domains: &[Value]) {
    for d in domains {
        let tls = d
            .get("tls")
            .map(|t| str_of(t, "status").to_string())
            .unwrap_or_else(|| "-".into());
        fmt::emitln(&format!(
            "Domain:   {} (status: {}, tls: {tls})",
            str_of(d, "host"),
            str_of(d, "status")
        ));
        for r in d
            .get("dns_records")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
        {
            fmt::emitln(&format!(
                "  {} {} {}",
                str_of(r, "name"),
                str_of(r, "type"),
                str_of(r, "value")
            ));
        }
    }
}

pub fn pipeline(app: &App, c: &Client, e: &Effective, o: &Opts) -> Result<()> {
    step(app, "Config", &format!("{} (service {})", e.file.display(), e.slug));
    let manifest = e.apply_manifest(o.domains);
    let Some(id) = ensure_service(app, c, e, o)? else {
        fmt::note(&format!(
            "Service {} does not exist yet; --create would create it.",
            e.slug
        ));
        return Ok(());
    };
    if o.build {
        run_build(app, e)?;
    }
    let art = build_artifact(e)?;
    let assets = upload_assets(app, c, &id, e, o.dry_run)?;

    let dry = c.send_json(
        c.req(Method::POST, &format!("/v1/services/{id}/apply"))
            .query(&[("dry_run", "1")])
            .json(&json!({"manifest": manifest, "prune": true})),
    );
    let dry = dry.map_err(|er| secret_hint(er, e))?.body;
    let changes = dry
        .get("changes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !app.json {
        print_changes(&changes);
    }
    if o.dry_run {
        if app.json {
            fmt::print_json(&json!({"service": e.slug, "dry_run": true, "apply": dry}));
        }
        return Ok(());
    }
    if !changes.is_empty() && !o.yes {
        if app.json {
            return Err(CliError::usage("--json needs --yes"));
        }
        if !confirm("Apply these changes?")? {
            return Err(CliError::failed("aborted"));
        }
    }

    step(app, "Upload", &format!("{} bytes", art.bytes.len()));
    let mut q: Vec<(&str, String)> = vec![("activate", "0".into())];
    if let Some((uid, _, _)) = &assets {
        q.push(("assets", uid.clone()));
    }
    if o.wait {
        q.push(("compile", "eager".into()));
    }
    let version = c
        .send_json(
            c.req(Method::POST, &format!("/v1/services/{id}/versions"))
                .query(&q)
                .header(CONTENT_TYPE, art.content_type)
                .body(art.bytes),
        )?
        .body;
    let n = version.get("version").and_then(Value::as_u64).unwrap_or(0);
    step(app, "Version", &n.to_string());
    if !e.p.migrations.is_empty() {
        let mut files = Vec::new();
        for m in &e.p.migrations {
            let b = super::migrations::read_dir(&e.root.join(&m.dir))?;
            files.extend(b["files"].as_array().cloned().unwrap_or_default());
        }
        c.post(
            &format!("/v1/services/{id}/versions/{n}/migrations"),
            &json!({"files": files}),
        )?;
    }
    if o.wait && str_of(&version, "build_state") != "ready" {
        let v = wait_for_build(c, &id, n, o.wait_timeout, o.wait_interval)?;
        if str_of(&v, "build_state") == "failed" {
            return Err(CliError::failed(format!(
                "version {n} failed to build: {}",
                v.get("failure").map(fmt::compact).unwrap_or_default()
            )));
        }
    }
    let applied = c
        .send_json(
            c.req(Method::POST, &format!("/v1/services/{id}/apply"))
                .json(&json!({"manifest": e.apply_manifest(o.domains), "activate_version": n, "prune": true})),
        )
        .map_err(|er| secret_hint(er, e))?
        .body;

    let url = format!("{}/s/{}/", app.settings.invoke, e.slug);
    let domains = applied
        .get("domains")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if app.json {
        let (up, re) = assets.as_ref().map(|(_, u, r)| (*u, *r)).unwrap_or((0, 0));
        fmt::print_json(
            &json!({"service": e.slug, "version": n, "assets": {"uploaded": up, "reused": re},
            "apply": applied, "urls": [url], "domains": domains}),
        );
    } else {
        fmt::emitln(&format!("Live:     version {n}"));
        fmt::emitln(&format!("URL:      {url}"));
        print_domains(&domains);
    }
    Ok(())
}
