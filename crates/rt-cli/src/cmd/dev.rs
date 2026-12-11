//! `21ci dev`: a local node (or `--remote-node`), `.dev.vars` as secrets, deploy, then redeploy
//! when the watched files change (mtime polling).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime};

use serde_json::json;

use super::deploy::{self, Opts};
use super::App;
use crate::cli::DevArgs;
use crate::error::{CliError, Result};
use crate::fmt;
use crate::project::{self, Effective};

const DEV_TOKEN: &str = "dev-root-token";

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Newest mtime and file count under `paths` (files or directories, symlinks skipped).
pub fn snapshot(paths: &[PathBuf]) -> (SystemTime, usize) {
    fn go(p: &Path, acc: &mut (SystemTime, usize)) {
        let Ok(md) = std::fs::symlink_metadata(p) else { return };
        if md.file_type().is_symlink() {
            return;
        }
        if md.is_dir() {
            if let Ok(rd) = std::fs::read_dir(p) {
                for e in rd.flatten() {
                    if e.file_name() != "node_modules" {
                        go(&e.path(), acc);
                    }
                }
            }
        } else {
            acc.1 += 1;
            if let Ok(m) = md.modified() {
                acc.0 = acc.0.max(m);
            }
        }
    }
    let mut acc = (SystemTime::UNIX_EPOCH, 0);
    for p in paths {
        go(p, &mut acc);
    }
    acc
}

fn watch_paths(e: &Effective) -> Vec<PathBuf> {
    let mut v = vec![e.file.clone()];
    let dirs =
        e.p.build
            .as_ref()
            .and_then(|b| b.watch_dir.clone())
            .unwrap_or_else(|| vec!["src".into()]);
    v.extend(dirs.iter().map(|d| e.root.join(d)));
    if let Some(m) = e.main_path() {
        v.push(m);
    }
    if let Some(a) = &e.p.assets {
        v.push(e.root.join(&a.directory));
    }
    v
}

/// The node's command line: `rt --dev`, or `docker run … <image> --dev`.
pub fn node_command(e: &Effective, port: u16, control: u16) -> Command {
    let dev = e.p.dev.clone().unwrap_or_default();
    let which = dev.rt.unwrap_or_else(|| "rt".into());
    let data = e.root.join(".21ci").join("dev");
    let _ = std::fs::create_dir_all(&data);
    if which == "docker" {
        let image = dev
            .image
            .unwrap_or_else(|| format!("ghcr.io/21-ci/runtime:{}", env!("CARGO_PKG_VERSION")));
        let mut c = Command::new("docker");
        c.args([
            "run",
            "--rm",
            "-p",
            &format!("127.0.0.1:{port}:8080"),
            "-p",
            &format!("127.0.0.1:{control}:8081"),
        ])
        .args(["-e", &format!("RT_ROOT_TOKEN={DEV_TOKEN}")])
        .args([
            "-e",
            "RT__LISTENERS__PUBLIC=0.0.0.0:8080",
            "-e",
            "RT__LISTENERS__CONTROL=0.0.0.0:8081",
        ])
        .arg(image)
        .arg("--dev");
        c
    } else {
        let mut c = Command::new(which);
        c.arg("--dev")
            .env("RT_ROOT_TOKEN", DEV_TOKEN)
            .env("RT_DATA", &data)
            .env("RT__LISTENERS__PUBLIC", format!("127.0.0.1:{port}"))
            .env("RT__LISTENERS__CONTROL", format!("127.0.0.1:{control}"));
        c
    }
}

fn wait_ready(control: u16) -> Result<()> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], control));
    for _ in 0..120 {
        if std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    Err(CliError::failed(format!(
        "the dev node did not listen on 127.0.0.1:{control} in 30s"
    )))
}

fn put_secrets(app: &App, e: &Effective) -> Result<()> {
    let vars = project::dev_vars(e)?;
    if vars.is_empty() {
        return Ok(());
    }
    let c = app.client()?;
    let id = deploy::ensure_service(app, &c, e, &opts())?.ok_or_else(|| CliError::failed("service was not created"))?;
    for (k, v) in vars {
        c.put(
            &format!("/v1/services/{id}/secrets/{}", fmt::enc(&k)),
            &json!({"value": v}),
        )?;
    }
    Ok(())
}

fn opts() -> Opts {
    Opts {
        create: true,
        create_project: true,
        yes: true,
        dry_run: false,
        build: true,
        wait: true,
        wait_timeout: Duration::from_secs(120),
        wait_interval: Duration::from_millis(300),
        domains: false,
    }
}

fn cycle(app: &App, file: Option<&Path>, env: Option<&str>) -> Option<Effective> {
    let r = project::load(file, env).and_then(|e| {
        put_secrets(app, &e)?;
        deploy::pipeline(app, &app.client()?, &e, &opts())?;
        Ok(e)
    });
    match r {
        Ok(e) => Some(e),
        Err(er) => {
            if let Some(t) = er.render_text() {
                eprintln!("{t}");
            }
            None
        }
    }
}

pub fn run(app: &App, a: &DevArgs) -> Result<()> {
    let eff = project::load(a.project.file.as_deref(), a.project.env.as_deref())?;
    let dev = eff.p.dev.clone().unwrap_or_default();
    let port = a.port.or(dev.port).unwrap_or(8787);
    let control = dev.control_port.unwrap_or(8788);
    let mut settings = app.settings.clone();
    let _node = match &a.remote_node {
        Some(url) => {
            settings.api = url.trim_end_matches('/').to_string();
            None
        }
        None => {
            let mut cmd = node_command(&eff, port, control);
            let child = cmd
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .map_err(|er| {
                    CliError::failed(format!(
                        "cannot start the dev node ({er}); install `rt` or set dev.rt = \"docker\""
                    ))
                })?;
            let node = Node(child);
            wait_ready(control)?;
            settings.api = format!("http://127.0.0.1:{control}");
            settings.invoke = format!("http://127.0.0.1:{port}");
            settings.token = Some(DEV_TOKEN.into());
            settings.tenant = None;
            Some(node)
        }
    };
    let dev_app = App {
        settings,
        json: app.json,
        retry: app.retry,
    };
    let file = a.project.file.as_deref();
    let env = a.project.env.as_deref();
    let first = cycle(&dev_app, file, env);
    if a.once {
        return first.map(|_| ()).ok_or_else(|| CliError::failed("deploy failed"));
    }
    let slug = eff.slug.clone();
    fmt::note(&format!(
        "Local: http://127.0.0.1:{port}/s/{slug}/  (watching; Ctrl-C to stop)"
    ));
    let mut cur = first.unwrap_or(eff);
    let mut seen = snapshot(&watch_paths(&cur));
    loop {
        std::thread::sleep(Duration::from_millis(500));
        let now = snapshot(&watch_paths(&cur));
        if now != seen {
            std::thread::sleep(Duration::from_millis(300));
            fmt::note("Change detected, redeploying...");
            if let Some(e) = cycle(&dev_app, file, env) {
                cur = e;
            }
            seen = snapshot(&watch_paths(&cur));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_changes_when_a_file_is_added() {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("a.ts"), "1").unwrap();
        let before = snapshot(&[d.path().to_path_buf()]);
        std::fs::write(d.path().join("b.ts"), "2").unwrap();
        assert_ne!(before, snapshot(&[d.path().to_path_buf()]));
        assert_eq!(snapshot(&[d.path().join("missing")]).1, 0);
    }
}
