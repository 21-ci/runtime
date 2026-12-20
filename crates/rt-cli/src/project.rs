//! `21ci.toml`: the project file (docs/design/project-config.md §2). Parsing with unknown keys
//! rejected, `[env.<name>]` merging, `.dev.vars`, and the apply manifest (§5) it renders to.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::error::{CliError, Result};

/// The JSON Schema of `21ci.toml` (`21ci config schema`).
pub const SCHEMA: &str = include_str!("../schema/21ci.schema.json");

pub const FILE_NAME: &str = "21ci.toml";

/// Keys an `[env.<name>]` table may override.
const ENV_KEYS: &[&str] = &[
    "name",
    "environment",
    "vars",
    "secrets",
    "limits",
    "egress",
    "assets",
    "schedules",
    "queues",
    "domains",
    "build",
    "compatibility_flags",
    "access",
];

/// A `[vars]` value: a string, number or boolean, all sent as strings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl Scalar {
    pub fn render(&self) -> String {
        match self {
            Scalar::Bool(b) => b.to_string(),
            Scalar::Int(i) => i.to_string(),
            Scalar::Float(f) => f.to_string(),
            Scalar::Str(s) => s.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Secrets {
    #[serde(default)]
    pub required: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub command: Option<String>,
    pub cwd: Option<String>,
    pub watch_dir: Option<Vec<String>>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assets {
    pub directory: String,
    pub not_found_handling: Option<String>,
    pub html_handling: Option<String>,
    pub run_worker_first: Option<Value>,
    pub binding: Option<String>,
    pub ignore: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Egress {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub denied_hosts: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tcp_ports: Option<Vec<u16>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub id: String,
    pub cron: Option<String>,
    pub every: Option<String>,
    pub timezone: Option<String>,
    pub payload: Option<Value>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Topic {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consumer {
    pub topic: String,
    pub group: String,
    pub max_batch: Option<u32>,
    pub max_retries: Option<u32>,
    pub dlq: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Queues {
    #[serde(default)]
    pub topics: Vec<Topic>,
    #[serde(default)]
    pub consumers: Vec<Consumer>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Migration {
    pub dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Domain {
    pub host: String,
    pub tls: Option<String>,
    pub dns: Option<String>,
    pub redirect_from: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dev {
    pub port: Option<u16>,
    pub control_port: Option<u16>,
    pub rt: Option<String>,
    pub image: Option<String>,
    pub vars_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    pub name: String,
    pub main: Option<String>,
    pub runtime: Option<String>,
    pub project: Option<String>,
    pub environment: Option<String>,
    pub compatibility_date: Option<String>,
    #[serde(default)]
    pub compatibility_flags: Vec<String>,
    pub profile: Option<String>,
    pub access: Option<String>,
    #[serde(default)]
    pub imports: BTreeMap<String, String>,
    #[serde(default)]
    pub vars: BTreeMap<String, Scalar>,
    pub secrets: Option<Secrets>,
    pub build: Option<Build>,
    pub assets: Option<Assets>,
    pub limits: Option<Map<String, Value>>,
    pub egress: Option<Egress>,
    pub ws: Option<Map<String, Value>>,
    pub durable: Option<bool>,
    pub triggers: Option<Map<String, Value>>,
    #[serde(default)]
    pub routes: Vec<String>,
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    pub queues: Option<Queues>,
    #[serde(default)]
    pub migrations: Vec<Migration>,
    #[serde(default)]
    pub domains: Vec<Domain>,
    pub dev: Option<Dev>,
    /// Raw `[env.<name>]` tables; consumed by [`parse`].
    #[serde(default, skip_serializing)]
    pub env: BTreeMap<String, toml::Table>,
}

/// A project file with one environment selected and merged.
#[derive(Debug, Clone)]
pub struct Effective {
    /// Absolute path of the file; relative paths in it resolve against its directory.
    pub file: PathBuf,
    pub root: PathBuf,
    pub env: Option<String>,
    /// Service slug.
    pub slug: String,
    /// Environment label of the service.
    pub environment: String,
    /// Project slug the service belongs to.
    pub project: String,
    pub p: Project,
}

fn invalid(file: &str, msg: impl std::fmt::Display) -> CliError {
    CliError::usage(format!("config_invalid: {file}: {msg}"))
}

/// `^[a-z][a-z0-9-]{0,62}$`.
pub fn valid_name(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

/// `--file`, else the nearest `21ci.toml` in `start` or above.
pub fn find(explicit: Option<&Path>, start: &Path) -> Result<PathBuf> {
    if let Some(p) = explicit {
        return Ok(if p.is_absolute() {
            p.to_path_buf()
        } else {
            start.join(p)
        });
    }
    let mut dir = Some(start);
    while let Some(d) = dir {
        let candidate = d.join(FILE_NAME);
        let json = d.join("21ci.json");
        if candidate.is_file() && json.is_file() {
            return Err(CliError::usage(
                "21ci.toml and 21ci.json are mutually exclusive in one directory",
            ));
        }
        if candidate.is_file() {
            return Ok(candidate);
        }
        if json.is_file() {
            return Ok(json);
        }
        dir = d.parent();
    }
    Err(CliError::usage(format!(
        "no {FILE_NAME} in {} or above (create one with `21ci init`, or pass --file)",
        start.display()
    )))
}

/// Find, read and parse the project file against the current directory.
pub fn load(explicit: Option<&Path>, env: Option<&str>) -> Result<Effective> {
    let cwd =
        std::env::current_dir().map_err(|e| CliError::usage(format!("cannot read the current directory: {e}")))?;
    let file = find(explicit, &cwd)?;
    let text = std::fs::read_to_string(&file).map_err(|e| CliError::usage(format!("{}: {e}", file.display())))?;
    let mut eff = parse(&text, env, &file.display().to_string())?;
    eff.root = file.parent().map(Path::to_path_buf).unwrap_or_default();
    eff.file = file;
    Ok(eff)
}

/// One level deep: tables merge key-wise, everything else (arrays, scalars) replaces.
fn overlay(base: &mut toml::Table, over: &toml::Table) {
    for (k, v) in over {
        match (base.get_mut(k), v) {
            (Some(toml::Value::Table(b)), toml::Value::Table(o)) => {
                for (k2, v2) in o {
                    b.insert(k2.clone(), v2.clone());
                }
            }
            _ => {
                base.insert(k.clone(), v.clone());
            }
        }
    }
}

/// Retain structural field names only, never offending values or source excerpts.
pub fn safe_field_diagnostic(message: &str) -> Option<String> {
    for prefix in ["unknown field `", "missing field `"] {
        if let Some(rest) = message.split_once(prefix).map(|(_, rest)| rest) {
            if let Some((key, _)) = rest.split_once('`') {
                return Some(format!("{prefix}{key}`"));
            }
        }
    }
    None
}

/// Parse `text`; with `env`, merge `[env.<env>]` over the top level.
pub fn parse(text: &str, env: Option<&str>, label: &str) -> Result<Effective> {
    // Convert JSON into the same TOML value model before applying typed validation and overlays.
    // Parser errors deliberately omit source excerpts: project files may contain secrets.
    let json_text;
    let text = if label.ends_with(".json") {
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|_| invalid(label, "invalid JSON project document"))?;
        let table = <toml::Table as serde::Deserialize>::deserialize(value).map_err(|_| {
            invalid(
                label,
                "JSON project must be an object with TOML-compatible values (no null)",
            )
        })?;
        json_text = toml::to_string(&table).map_err(|_| invalid(label, "cannot normalize JSON project"))?;
        json_text.as_str()
    } else {
        text
    };
    let raw: Project = toml::from_str(text).map_err(|error: toml::de::Error| {
        let detail = safe_field_diagnostic(error.message()).unwrap_or_else(|| "invalid project fields or types".into());
        invalid(label, detail)
    })?;
    for (name, table) in &raw.env {
        if !valid_name(name) {
            return Err(invalid(label, format!("[env.{name}]: invalid environment name")));
        }
        for k in table.keys() {
            if !ENV_KEYS.contains(&k.as_str()) {
                return Err(invalid(
                    label,
                    format!(
                        "[env.{name}]: key \"{k}\" cannot be overridden per environment (allowed: {})",
                        ENV_KEYS.join(", ")
                    ),
                ));
            }
        }
    }

    let mut slug = raw.name.clone();
    let mut environment = raw.environment.clone().unwrap_or_else(|| "production".into());
    let p = match env {
        None => raw,
        Some(e) => {
            let Some(over) = raw.env.get(e).cloned() else {
                let known: Vec<&str> = raw.env.keys().map(String::as_str).collect();
                return Err(invalid(
                    label,
                    format!(
                        "no [env.{e}] table (defined: {})",
                        if known.is_empty() {
                            "none".into()
                        } else {
                            known.join(", ")
                        }
                    ),
                ));
            };
            let mut base: toml::Table = toml::from_str(text).map_err(|er| invalid(label, er.to_string().trim_end()))?;
            base.remove("env");
            if !over.contains_key("domains") {
                base.remove("domains");
            }
            overlay(&mut base, &over);
            slug = match over.get("name") {
                Some(toml::Value::String(n)) => n.clone(),
                _ => format!("{}-{e}", raw.name),
            };
            environment = match over.get("environment") {
                Some(toml::Value::String(n)) => n.clone(),
                _ => e.to_string(),
            };
            base.insert("name".into(), toml::Value::String(raw.name.clone()));
            toml::Value::Table(base)
                .try_into::<Project>()
                .map_err(|er| invalid(label, format!("[env.{e}]: {}", er.to_string().trim_end())))?
        }
    };
    let project = p.project.clone().unwrap_or_else(|| "default".into());
    let eff = Effective {
        file: PathBuf::new(),
        root: PathBuf::new(),
        env: env.map(str::to_string),
        slug,
        environment,
        project,
        p,
    };
    validate(&eff, label)?;
    Ok(eff)
}

fn is_ident(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && (b[0].is_ascii_alphabetic() || b[0] == b'_')
        && b.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'_')
}

fn one_of(file: &str, what: &str, v: &Option<String>, allowed: &[&str]) -> Result<()> {
    match v {
        Some(s) if !allowed.contains(&s.as_str()) => Err(invalid(
            file,
            format!("{what} must be one of {} (got \"{s}\")", allowed.join(", ")),
        )),
        _ => Ok(()),
    }
}

/// Parse `15m`, `30s`, `1d`, `500ms` into whole seconds (at least 1).
pub fn every_seconds(every: &str) -> Option<u64> {
    let d: Duration = humantime::parse_duration(every).ok()?;
    Some(d.as_secs().max(1))
}

fn validate(e: &Effective, file: &str) -> Result<()> {
    let p = &e.p;
    if !valid_name(&p.name) {
        return Err(invalid(
            file,
            format!("name \"{}\" must match ^[a-z][a-z0-9-]{{0,62}}$", p.name),
        ));
    }
    if !valid_name(&e.slug) {
        return Err(invalid(
            file,
            format!("service name \"{}\" must match ^[a-z][a-z0-9-]{{0,62}}$", e.slug),
        ));
    }
    if !valid_name(&e.project) {
        return Err(invalid(
            file,
            format!("project \"{}\" must match ^[a-z][a-z0-9-]{{0,62}}$", e.project),
        ));
    }
    if !crate::cmd::project::valid_environment(&e.environment) {
        return Err(invalid(
            file,
            format!("environment \"{}\" must match ^[a-z][a-z0-9-]{{0,31}}$", e.environment),
        ));
    }
    one_of(file, "runtime", &p.runtime, &["deno", "wasm"])?;
    one_of(file, "access", &p.access, &["public", "key", "private"])?;
    if let Some(d) = &p.compatibility_date {
        let b = d.as_bytes();
        let ok = b.len() == 10
            && b.iter().enumerate().all(|(i, c)| {
                if i == 4 || i == 7 {
                    *c == b'-'
                } else {
                    c.is_ascii_digit()
                }
            });
        if !ok {
            return Err(invalid(
                file,
                format!("compatibility_date must be YYYY-MM-DD (got \"{d}\")"),
            ));
        }
    }
    for f in &p.compatibility_flags {
        if f != "nodejs_compat" {
            return Err(invalid(
                file,
                format!("unknown compatibility flag \"{f}\" (known: nodejs_compat)"),
            ));
        }
    }
    if !p.routes.is_empty() {
        return Err(invalid(file, "routes is reserved and must be empty"));
    }
    if let Some(a) = &p.assets {
        if a.directory.trim().is_empty() {
            return Err(invalid(file, "assets.directory must not be empty"));
        }
        one_of(
            file,
            "assets.not_found_handling",
            &a.not_found_handling,
            &["none", "404-page", "single-page-application"],
        )?;
        one_of(
            file,
            "assets.html_handling",
            &a.html_handling,
            &[
                "auto-trailing-slash",
                "force-trailing-slash",
                "drop-trailing-slash",
                "none",
            ],
        )?;
        if let Some(b) = &a.binding {
            if !is_ident(b) {
                return Err(invalid(file, format!("assets.binding \"{b}\" is not an identifier")));
            }
        }
        match &a.run_worker_first {
            None | Some(Value::Bool(_)) => {}
            Some(Value::Array(xs)) if xs.iter().all(Value::is_string) => {}
            Some(_) => {
                return Err(invalid(
                    file,
                    "assets.run_worker_first must be a boolean or an array of strings",
                ))
            }
        }
    }
    if let Some(s) = &p.secrets {
        for n in &s.required {
            if !is_ident(n) {
                return Err(invalid(file, format!("secrets.required: \"{n}\" is not an identifier")));
            }
        }
    }
    let mut ids = std::collections::BTreeSet::new();
    for s in &p.schedules {
        let ok = !s.id.is_empty()
            && s.id.len() <= 64
            && (s.id.as_bytes()[0].is_ascii_lowercase() || s.id.as_bytes()[0].is_ascii_digit())
            && s.id
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-');
        if !ok {
            return Err(invalid(
                file,
                format!("schedules: id \"{}\" must match ^[a-z0-9][a-z0-9_-]{{0,63}}$", s.id),
            ));
        }
        if !ids.insert(s.id.clone()) {
            return Err(invalid(file, format!("schedules: id \"{}\" appears twice", s.id)));
        }
        match (&s.cron, &s.every) {
            (Some(_), None) => {}
            (None, Some(ev)) => {
                if every_seconds(ev).is_none() {
                    return Err(invalid(
                        file,
                        format!("schedules \"{}\": every \"{ev}\" is not a duration like 15m", s.id),
                    ));
                }
            }
            _ => {
                return Err(invalid(
                    file,
                    format!("schedules \"{}\": set exactly one of cron or every", s.id),
                ))
            }
        }
    }
    for d in &p.domains {
        one_of(file, "domains.tls", &d.tls, &["acme", "external"])?;
        one_of(file, "domains.dns", &d.dns, &["external", "hosted"])?;
        let ok = !d.host.is_empty()
            && d.host
                .trim_start_matches("*.")
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'-');
        if !ok {
            return Err(invalid(file, format!("domains: invalid host \"{}\"", d.host)));
        }
    }
    for m in &p.migrations {
        if m.dir.trim().is_empty() {
            return Err(invalid(file, "migrations.dir must not be empty"));
        }
    }
    Ok(())
}

impl Effective {
    /// The `main` file, defaulting to `main.ts` when that exists.
    pub fn main_path(&self) -> Option<PathBuf> {
        match &self.p.main {
            Some(m) => Some(self.root.join(m)),
            None => {
                let d = self.root.join("main.ts");
                d.is_file().then_some(d)
            }
        }
    }

    pub fn is_wasm(&self) -> bool {
        match self.p.runtime.as_deref() {
            Some(r) => r == "wasm",
            None => self.p.main.as_deref().is_some_and(|m| m.ends_with(".wasm")),
        }
    }

    /// Runtime of the service to create.
    pub fn runtime(&self) -> &'static str {
        if self.is_wasm() {
            "wasm"
        } else {
            "deno"
        }
    }

    /// The names `secrets.required` lists.
    pub fn required_secrets(&self) -> &[String] {
        self.p
            .secrets
            .as_ref()
            .map(|s| s.required.as_slice())
            .unwrap_or_default()
    }

    /// The apply manifest of §5: only keys the file sets.
    pub fn apply_manifest(&self, with_domains: bool) -> Value {
        let p = &self.p;
        let mut m = Map::new();
        if let Some(d) = &p.compatibility_date {
            m.insert("compatibility_date".into(), json!(d));
        }
        if !p.compatibility_flags.is_empty() {
            m.insert("compatibility_flags".into(), json!(p.compatibility_flags));
        }
        if let Some(x) = &p.profile {
            m.insert("profile".into(), json!(x));
        }
        if let Some(x) = &p.access {
            m.insert("access".into(), json!(x));
        }
        if !p.vars.is_empty() {
            let v: BTreeMap<&String, String> = p.vars.iter().map(|(k, v)| (k, v.render())).collect();
            m.insert("vars".into(), json!(v));
        }
        if !self.required_secrets().is_empty() {
            m.insert("secrets_required".into(), json!(self.required_secrets()));
        }
        if let Some(l) = &p.limits {
            m.insert("limits".into(), Value::Object(l.clone()));
        }
        if let Some(e) = &p.egress {
            m.insert("egress".into(), serde_json::to_value(e).unwrap_or(Value::Null));
        }
        if let Some(w) = &p.ws {
            m.insert("ws".into(), Value::Object(w.clone()));
        }
        if let Some(d) = p.durable {
            m.insert("durable".into(), json!(d));
        }
        if let Some(t) = &p.triggers {
            m.insert("triggers".into(), Value::Object(t.clone()));
        }
        if !p.schedules.is_empty() {
            let items: Vec<Value> = p
                .schedules
                .iter()
                .map(|s| {
                    let mut o = Map::new();
                    o.insert("id".into(), json!(s.id));
                    if let Some(c) = &s.cron {
                        o.insert("kind".into(), json!("cron"));
                        o.insert("cron".into(), json!(c));
                    } else if let Some(ev) = &s.every {
                        o.insert("kind".into(), json!("interval"));
                        o.insert("every_seconds".into(), json!(every_seconds(ev).unwrap_or(1)));
                    }
                    o.insert("timezone".into(), json!(s.timezone.as_deref().unwrap_or("UTC")));
                    o.insert("payload".into(), s.payload.clone().unwrap_or_else(|| json!({})));
                    o.insert("enabled".into(), json!(s.enabled.unwrap_or(true)));
                    Value::Object(o)
                })
                .collect();
            m.insert("schedules".into(), Value::Array(items));
        }
        if let Some(q) = &p.queues {
            if !q.topics.is_empty() {
                m.insert("topics".into(), serde_json::to_value(&q.topics).unwrap_or(Value::Null));
            }
            if !q.consumers.is_empty() {
                let items: Vec<Value> = q
                    .consumers
                    .iter()
                    .map(|c| {
                        let mut o = Map::new();
                        o.insert("topic".into(), json!(c.topic));
                        o.insert("group".into(), json!(c.group));
                        if let Some(v) = c.max_batch {
                            o.insert("max_batch".into(), json!(v));
                        }
                        if let Some(v) = c.max_retries {
                            o.insert("max_retries".into(), json!(v));
                        }
                        o.insert("dlq".into(), json!(c.dlq.unwrap_or(false)));
                        Value::Object(o)
                    })
                    .collect();
                m.insert("consumers".into(), Value::Array(items));
            }
        }
        if with_domains && !p.domains.is_empty() {
            let items: Vec<Value> = p
                .domains
                .iter()
                .map(|d| {
                    let mut o = Map::new();
                    o.insert("host".into(), json!(d.host));
                    if let Some(t) = &d.tls {
                        o.insert("tls".into(), json!(t));
                    }
                    o.insert("dns".into(), json!(d.dns.as_deref().unwrap_or("external")));
                    if let Some(r) = &d.redirect_from {
                        o.insert("redirect_from".into(), json!(r));
                    }
                    Value::Object(o)
                })
                .collect();
            m.insert("domains".into(), Value::Array(items));
        }
        Value::Object(m)
    }
}

/// `.dev.vars` / dotenv: `KEY=value`, optional `export `, `#` comments, quoted values.
pub fn parse_dotenv(text: &str) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").map(str::trim_start).unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else {
            return Err(CliError::usage(format!("line {}: expected NAME=value", i + 1)));
        };
        let k = k.trim();
        if !is_ident(k) {
            return Err(CliError::usage(format!(
                "line {}: \"{k}\" is not a valid secret name",
                i + 1
            )));
        }
        let v = v.trim();
        let value = if let Some(inner) = v
            .strip_prefix('"')
            .and_then(|r| r.strip_suffix('"'))
            .filter(|_| v.len() >= 2)
        {
            inner.replace("\\n", "\n").replace("\\\"", "\"").replace("\\\\", "\\")
        } else if let Some(inner) = v
            .strip_prefix('\'')
            .and_then(|r| r.strip_suffix('\''))
            .filter(|_| v.len() >= 2)
        {
            inner.to_string()
        } else {
            match v.find(" #") {
                Some(p) => v[..p].trim_end().to_string(),
                None => v.to_string(),
            }
        };
        match out.iter_mut().find(|(n, _)| n == k) {
            Some(slot) => slot.1 = value,
            None => out.push((k.to_string(), value)),
        }
    }
    Ok(out)
}

/// `.dev.vars` (or `dev.vars_file`), overridden by `<file>.<env>` when an environment is selected.
pub fn dev_vars(e: &Effective) -> Result<Vec<(String, String)>> {
    let base =
        e.p.dev
            .as_ref()
            .and_then(|d| d.vars_file.clone())
            .unwrap_or_else(|| ".dev.vars".into());
    let mut files = vec![e.root.join(&base)];
    if let Some(env) = &e.env {
        files.push(e.root.join(format!("{base}.{env}")));
    }
    let mut out: Vec<(String, String)> = Vec::new();
    for f in files {
        if !f.is_file() {
            continue;
        }
        let text = std::fs::read_to_string(&f).map_err(|er| CliError::usage(format!("{}: {er}", f.display())))?;
        for (k, v) in parse_dotenv(&text).map_err(|er| CliError::usage(format!("{}: {er}", f.display())))? {
            match out.iter_mut().find(|(n, _)| *n == k) {
                Some(slot) => slot.1 = v,
                None => out.push((k, v)),
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod json_tests {
    use super::*;

    #[test]
    fn field_diagnostics_exclude_values_and_source_excerpts() {
        assert_eq!(
            safe_field_diagnostic("unknown field `bogus`, expected a field\nsecret = \"do-not-print\""),
            Some("unknown field `bogus`".into())
        );
        assert!(safe_field_diagnostic("invalid value: string \"do-not-print\"").is_none());
        let error = parse("name = \"a\"\nbogus = \"do-not-print\"\n", None, "f")
            .unwrap_err()
            .render_text()
            .unwrap();
        assert!(error.contains("bogus"));
        assert!(!error.contains("do-not-print"));
    }

    #[test]
    fn json_and_toml_share_environment_semantics() {
        let toml = "name = \"hello\"\n[vars]\nA = \"base\"\n[env.staging.vars]\nA = \"override\"\n";
        let json = r#"{"name":"hello","vars":{"A":"base"},"env":{"staging":{"vars":{"A":"override"}}}}"#;
        let a = parse(toml, Some("staging"), "21ci.toml").unwrap();
        let b = parse(json, Some("staging"), "21ci.json").unwrap();
        assert_eq!(a.apply_manifest(true), b.apply_manifest(true));
        assert_eq!(a.slug, b.slug);
        assert!(parse(r#"{"name":"hello","unknown":true}"#, None, "21ci.json").is_err());
        assert!(parse(r#"{"name":"hello","main":null}"#, None, "21ci.json").is_err());
    }

    #[test]
    fn discovery_rejects_ambiguous_project_directory() {
        let dir = tempfile::tempdir().unwrap();
        let json = dir.path().join("21ci.json");
        std::fs::write(&json, r#"{"name":"hello"}"#).unwrap();
        assert_eq!(find(None, dir.path()).unwrap(), json);
        std::fs::write(dir.path().join(FILE_NAME), "name = \"hello\"").unwrap();
        assert!(find(None, dir.path()).is_err());
        assert_eq!(find(Some(Path::new("21ci.json")), dir.path()).unwrap(), json);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
name = "shop"
main = "main.ts"
compatibility_date = "2026-01-01"
access = "public"

[vars]
MODE = "prod"
RETRIES = 3
DEBUG = false

[secrets]
required = ["API_KEY"]

[limits]
cpu_ms = 50
memory_mb = 128

[[domains]]
host = "shop.example.com"

[[schedules]]
id = "nightly"
cron = "0 3 * * *"

[[schedules]]
id = "poll"
every = "15m"

[env.staging]
access = "key"

[env.staging.vars]
MODE = "staging"

[env.staging.limits]
cpu_ms = 10
"#;

    #[test]
    fn unknown_keys_are_rejected_with_the_key_named() {
        let e = parse("name = \"a\"\nbogus = 1\n", None, "f").unwrap_err();
        assert_eq!(e.exit_code(), 2);
        let t = e.render_text().unwrap();
        assert!(t.contains("config_invalid") && t.contains("bogus"), "{t}");
        assert!(parse(
            "name = \"a\"\n[vars]\n[assets]\ndirectory = \"x\"\nwat = 1\n",
            None,
            "f"
        )
        .is_err());
    }

    #[test]
    fn env_overlay_merges_tables_and_derives_the_service() {
        let e = parse(BASE, Some("staging"), "f").unwrap();
        assert_eq!(e.slug, "shop-staging");
        assert_eq!(e.environment, "staging");
        assert_eq!(e.p.access.as_deref(), Some("key"));
        assert_eq!(e.p.vars["MODE"], Scalar::Str("staging".into()));
        assert_eq!(e.p.vars["RETRIES"], Scalar::Int(3));
        let l = e.p.limits.unwrap();
        assert_eq!(l["cpu_ms"], json!(10));
        assert_eq!(l["memory_mb"], json!(128));
        assert!(e.p.domains.is_empty(), "domains are not inherited");
    }

    #[test]
    fn base_without_env_keeps_everything_and_unknown_env_fails() {
        let e = parse(BASE, None, "f").unwrap();
        assert_eq!(e.slug, "shop");
        assert_eq!(e.environment, "production");
        assert_eq!(e.p.domains.len(), 1);
        let err = parse(BASE, Some("nope"), "f").unwrap_err();
        assert!(err.render_text().unwrap().contains("no [env.nope]"));
    }

    #[test]
    fn env_may_not_override_structural_keys() {
        let t = "name = \"a\"\n[env.x]\nmain = \"other.ts\"\n";
        assert!(parse(t, None, "f").unwrap_err().render_text().unwrap().contains("main"));
    }

    #[test]
    fn schedules_need_exactly_one_of_cron_and_every() {
        let both = "name = \"a\"\n[[schedules]]\nid = \"x\"\ncron = \"* * * * *\"\nevery = \"1m\"\n";
        assert!(parse(both, None, "f").is_err());
        let none = "name = \"a\"\n[[schedules]]\nid = \"x\"\n";
        assert!(parse(none, None, "f").is_err());
    }

    #[test]
    fn manifest_stringifies_vars_and_converts_schedules() {
        let m = parse(BASE, None, "f").unwrap().apply_manifest(true);
        assert_eq!(m["vars"], json!({"DEBUG": "false", "MODE": "prod", "RETRIES": "3"}));
        assert_eq!(m["secrets_required"], json!(["API_KEY"]));
        assert_eq!(m["schedules"][0]["kind"], "cron");
        assert_eq!(m["schedules"][0]["timezone"], "UTC");
        assert_eq!(m["schedules"][1]["kind"], "interval");
        assert_eq!(m["schedules"][1]["every_seconds"], 900);
        assert_eq!(m["domains"][0]["dns"], "external");
        assert!(parse(BASE, None, "f")
            .unwrap()
            .apply_manifest(false)
            .get("domains")
            .is_none());
        assert!(m.get("egress").is_none() && m.get("profile").is_none());
    }

    #[test]
    fn partial_egress_block_omits_unset_fields() {
        let src = format!("{BASE}\n[egress]\nallowed_hosts = [\"a.example\"]\ntcp_ports = [465]\n");
        let m = parse(&src, None, "f").unwrap().apply_manifest(true);
        assert_eq!(m["egress"], json!({"allowed_hosts": ["a.example"], "tcp_ports": [465]}));
    }

    #[test]
    fn dotenv_handles_quotes_comments_and_export() {
        let v = parse_dotenv("# c\nA=1\nexport B = \"x y\\nz\"\nC='q # r'\nD=plain # tail\nA=2\n").unwrap();
        assert_eq!(
            v,
            vec![
                ("A".into(), "2".into()),
                ("B".into(), "x y\nz".into()),
                ("C".into(), "q # r".into()),
                ("D".into(), "plain".into())
            ]
        );
        assert!(parse_dotenv("no equals\n").is_err());
        assert!(parse_dotenv("1BAD=x\n").is_err());
    }

    #[test]
    fn schema_is_embedded_json() {
        let v: Value = serde_json::from_str(SCHEMA).unwrap();
        assert_eq!(v["title"], "21ci.toml");
    }
}
