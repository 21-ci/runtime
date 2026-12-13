//! The component: wasi:http in and out, std:host sql / kv / blob / queue / secrets. Every request
//! gets a fresh instance, so nothing is cached between requests.

// `std` is also the Rust crate name, so the generated `std:host` module lives in its own scope.
mod bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "guest",
    });
}

use std::time::{SystemTime, UNIX_EPOCH};

use bindings::std::host::{blob, kv, log, queue, secrets, sql};
use serde_json::{json, Value};
use sql::SqlValue;
use wasip2::exports::http::incoming_handler::Guest;
use wasip2::http::outgoing_handler;
use wasip2::http::types::{
    Fields, IncomingRequest, Method, OutgoingBody, OutgoingRequest, OutgoingResponse, RequestOptions, ResponseOutparam, Scheme,
};
use wasip2::io::streams::StreamError;

use crate::bot::{self, Action, COMMANDS, HELP, LIBRARY_PAGE};
use crate::openrouter::{self, AiError, AiErrorKind, GenResult};
use crate::telegram::{self, escape_html, open_button, IncomingMessage};
use crate::widgets::{self, derived_id, extract_html, is_widget_id, sha256_hex, title_of, Extracted};

const DEFAULT_SLUG: &str = "widget-bot";
const MAX_UPDATE_BYTES: usize = 256 * 1024;
const DAY_MS: i64 = 86_400_000;
const BREAKER_KEY: &[u8] = b"or/credit_state";
const BREAKER_SECONDS: i64 = 15 * 60;
const PER_MINUTE: i64 = 5;
const MAX_AI_ATTEMPTS: i64 = 3;
const MAX_WIDGETS_PER_USER: i64 = 500;
const MIN_SECRET_LENGTH: usize = 16;
const KEPT: &str = "\n\nYour prompt is kept and will run when generation resumes.";

struct Component;
wasip2::http::proxy::export!(Component);

// ---------------------------------------------------------------------------------- errors

/// A failed step: a Telegram API refusal (its code and retry_after matter) or anything else.
enum Fail {
    Telegram { code: i64, description: String, retry_after: Option<u64> },
    Other(String),
}

impl Fail {
    fn text(&self) -> String {
        match self {
            Fail::Telegram { code, description, .. } => format!("telegram {code}: {description}"),
            Fail::Other(s) => s.clone(),
        }
    }
}

macro_rules! host_error {
    ($($m:ident),*) => {$(
        impl From<$m::Error> for Fail {
            fn from(e: $m::Error) -> Self {
                Fail::Other(format!("{} {}: {}", stringify!($m), e.code, e.message))
            }
        }
    )*};
}
host_error!(sql, kv, blob, queue, secrets);

impl From<String> for Fail {
    fn from(s: String) -> Self {
        Fail::Other(s)
    }
}

type R<T> = Result<T, Fail>;

fn warn(msg: &str) {
    log::log(log::Level::Warn, msg);
}

// ---------------------------------------------------------------------------------- config

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn secret(name: &str) -> Option<String> {
    secrets::get(name).ok().flatten().filter(|v| !v.is_empty())
}

struct Config {
    bot_token: Option<String>,
    webhook_secret: Option<String>,
    admin_token: Option<String>,
    openrouter_key: Option<String>,
    public_url: Option<String>,
    telegram_base: String,
    openrouter_base: String,
    model: String,
    bot_username: String,
    daily_limit: i64,
    admin_chat_id: Option<i64>,
}

fn config() -> Config {
    Config {
        bot_token: secret("TELEGRAM_BOT_TOKEN"),
        webhook_secret: secret("TELEGRAM_WEBHOOK_SECRET"),
        admin_token: secret("ADMIN_TOKEN"),
        openrouter_key: secret("OPENROUTER_API_KEY"),
        public_url: env("PUBLIC_URL").map(|u| u.trim_end_matches('/').to_string()),
        telegram_base: env("TELEGRAM_API_BASE").unwrap_or_else(|| "https://api.telegram.org".into()).trim_end_matches('/').to_string(),
        openrouter_base: env("OPENROUTER_BASE_URL").unwrap_or_else(|| openrouter::DEFAULT_BASE_URL.into()).trim_end_matches('/').to_string(),
        model: env("OPENROUTER_MODEL").unwrap_or_else(|| openrouter::DEFAULT_MODEL.into()),
        bot_username: env("BOT_USERNAME").unwrap_or_else(|| bot::BOT_USERNAME.into()),
        daily_limit: env("DAILY_GEN_LIMIT").and_then(|d| d.parse().ok()).filter(|d| *d > 0).unwrap_or(20),
        admin_chat_id: env("ADMIN_CHAT_ID").and_then(|d| d.parse().ok()).filter(|d| *d != 0),
    }
}

impl Config {
    fn widget_url(&self, id: &str) -> String {
        match &self.public_url {
            Some(u) => format!("{u}/w/{id}"),
            None => format!("/w/{id}"),
        }
    }
    fn webhook_secret_ok(&self) -> bool {
        self.webhook_secret.as_deref().is_some_and(telegram::is_valid_secret_token)
    }
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// YYYY-MM-DD (UTC) of a Unix time in ms.
fn utc_date(ms: i64) -> String {
    let z = ms.div_euclid(DAY_MS) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Constant time in the length of `given`.
fn safe_equal(given: &str, expected: &str) -> bool {
    let (a, b) = (given.as_bytes(), expected.as_bytes());
    let mut diff = a.len() ^ b.len();
    for (i, x) in a.iter().enumerate() {
        diff |= usize::from(x ^ b.get(i % b.len().max(1)).copied().unwrap_or(0));
    }
    diff == 0
}

// ---------------------------------------------------------------------------------- HTTP in/out

struct Reply {
    status: u16,
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
}

fn json_reply(status: u16, v: Value) -> Reply {
    Reply { status, headers: vec![("content-type".into(), b"application/json".to_vec())], body: v.to_string().into_bytes() }
}

fn error(status: u16, code: &str, message: &str) -> Reply {
    json_reply(status, json!({"error": {"code": code, "message": message}}))
}

struct Request {
    method: String,
    path: String,
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<String> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| String::from_utf8_lossy(v).into_owned())
    }
    fn self_slug(&self) -> String {
        self.header("x-rt-base-path")
            .and_then(|p| p.strip_prefix("/s/").map(|s| s.trim_end_matches('/').to_string()))
            .filter(|s| !s.is_empty())
            .or_else(|| env("SELF_SLUG"))
            .unwrap_or_else(|| DEFAULT_SLUG.into())
    }
}

/// Reads at most `max` bytes; None when the body is larger.
fn read_body(req: &IncomingRequest, max: usize) -> Option<Vec<u8>> {
    let Ok(incoming) = req.consume() else { return Some(Vec::new()) };
    let Ok(stream) = incoming.stream() else { return Some(Vec::new()) };
    let mut buf = Vec::new();
    loop {
        match stream.blocking_read(16 * 1024) {
            Ok(chunk) => {
                if buf.len() + chunk.len() > max {
                    return None;
                }
                buf.extend_from_slice(&chunk);
            }
            Err(StreamError::Closed) | Err(_) => break,
        }
    }
    Some(buf)
}

fn method_name(m: &Method) -> String {
    match m {
        Method::Get => "GET".into(),
        Method::Head => "HEAD".into(),
        Method::Post => "POST".into(),
        Method::Put => "PUT".into(),
        Method::Delete => "DELETE".into(),
        Method::Connect => "CONNECT".into(),
        Method::Options => "OPTIONS".into(),
        Method::Trace => "TRACE".into(),
        Method::Patch => "PATCH".into(),
        Method::Other(o) => o.clone(),
    }
}

fn send(out: ResponseOutparam, mut reply: Reply, head: bool) {
    reply.headers.push(("content-length".into(), reply.body.len().to_string().into_bytes()));
    let fields = Fields::from_list(&reply.headers).unwrap_or_else(|_| Fields::new());
    let response = OutgoingResponse::new(fields);
    let _ = response.set_status_code(reply.status);
    let Ok(body) = response.body() else { return };
    ResponseOutparam::set(out, Ok(response));
    if !head {
        if let Ok(stream) = body.write() {
            for chunk in reply.body.chunks(4096) {
                if stream.blocking_write_and_flush(chunk).is_err() {
                    break;
                }
            }
            drop(stream);
        }
    }
    let _ = OutgoingBody::finish(body, None);
}

struct HttpResponse {
    status: u16,
    retry_after: Option<String>,
    body: Vec<u8>,
}

/// One outbound POST (http or https). Err is a transport failure (no answer).
fn post(url: &str, headers: &[(&str, &str)], body: &[u8], timeout_s: u64) -> Result<HttpResponse, String> {
    let (scheme, rest) = if let Some(r) = url.strip_prefix("https://") {
        (Scheme::Https, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (Scheme::Http, r)
    } else {
        return Err("unsupported url scheme".into());
    };
    let (authority, path) = rest.find('/').map_or((rest, "/"), |i| (&rest[..i], &rest[i..]));
    let list: Vec<(String, Vec<u8>)> = headers.iter().map(|(k, v)| (k.to_string(), v.as_bytes().to_vec())).collect();
    let fields = Fields::from_list(&list).map_err(|e| format!("headers: {e:?}"))?;
    let request = OutgoingRequest::new(fields);
    let _ = request.set_method(&Method::Post);
    let _ = request.set_scheme(Some(&scheme));
    let _ = request.set_authority(Some(authority));
    let _ = request.set_path_with_query(Some(path));
    let out_body = request.body().map_err(|_| "request body".to_string())?;
    let options = RequestOptions::new();
    let _ = options.set_connect_timeout(Some(10_000_000_000));
    let _ = options.set_first_byte_timeout(Some(timeout_s * 1_000_000_000));
    let future = outgoing_handler::handle(request, Some(options)).map_err(|e| format!("denied: {e:?}"))?;
    {
        let stream = out_body.write().map_err(|_| "request stream".to_string())?;
        for chunk in body.chunks(4096) {
            stream.blocking_write_and_flush(chunk).map_err(|e| format!("write: {e:?}"))?;
        }
    }
    OutgoingBody::finish(out_body, None).map_err(|e| format!("finish: {e:?}"))?;
    future.subscribe().block();
    let response = match future.get() {
        Some(Ok(Ok(r))) => r,
        Some(Ok(Err(e))) => return Err(format!("{e:?}")),
        _ => return Err("no response".into()),
    };
    let retry_after = response
        .headers()
        .entries()
        .into_iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("retry-after"))
        .map(|(_, v)| String::from_utf8_lossy(&v).into_owned());
    let status = response.status();
    let mut buf = Vec::new();
    if let Ok(incoming) = response.consume() {
        if let Ok(stream) = incoming.stream() {
            loop {
                match stream.blocking_read(64 * 1024) {
                    Ok(chunk) => buf.extend_from_slice(&chunk),
                    Err(_) => break,
                }
            }
        }
    }
    Ok(HttpResponse { status, retry_after, body: buf })
}

// ---------------------------------------------------------------------------------- Telegram

fn tg(cfg: &Config, method: &str, params: &Value) -> R<Value> {
    // The token is part of the URL: never log the URL or the request.
    let url = format!("{}/bot{}/{method}", cfg.telegram_base, cfg.bot_token.as_deref().unwrap_or(""));
    let res = post(&url, &[("content-type", "application/json")], params.to_string().as_bytes(), 30)
        .map_err(|e| Fail::Other(format!("telegram {method} unreachable: {e}")))?;
    telegram::api_result(res.status, &res.body)
        .map_err(|(code, description, retry_after)| Fail::Telegram { code, description, retry_after })
}

/// A chat that cannot be reached (blocked bot, deleted chat) is not worth a retry.
fn reply(cfg: &Config, chat_id: i64, html: &str, buttons: Vec<Vec<Value>>) -> R<()> {
    match tg(cfg, "sendMessage", &telegram::send_message(chat_id, html, buttons)) {
        Err(Fail::Telegram { code, description, .. }) if telegram::permanent(code, &description) => {
            warn(&format!("chat {chat_id} unreachable: {description}"));
            Ok(())
        }
        other => other.map(|_| ()),
    }
}

// ---------------------------------------------------------------------------------- SQL

fn exec(text: &str, args: Vec<SqlValue>) -> R<sql::SqlResult> {
    Ok(sql::execute(&sql::Statement { sql: text.into(), args })?)
}

fn stmt(text: &str, args: Vec<SqlValue>) -> sql::Statement {
    sql::Statement { sql: text.into(), args }
}

fn int(v: Option<&SqlValue>) -> i64 {
    match v {
        Some(SqlValue::Integer(i)) => *i,
        Some(SqlValue::Real(f)) => *f as i64,
        Some(SqlValue::Text(t)) => t.parse().unwrap_or(0),
        _ => 0,
    }
}

fn text(v: Option<&SqlValue>) -> String {
    match v {
        Some(SqlValue::Text(t)) => t.clone(),
        Some(SqlValue::Integer(i)) => i.to_string(),
        _ => String::new(),
    }
}

fn t(s: &str) -> SqlValue {
    SqlValue::Text(s.into())
}

fn opt_t(s: Option<&str>) -> SqlValue {
    s.map_or(SqlValue::Null, t)
}

fn opt_i(i: Option<i64>) -> SqlValue {
    i.map_or(SqlValue::Null, SqlValue::Integer)
}

/// Read first; only a database without the schema pays for the write batch. The index created
/// last proves the whole batch committed.
fn ensure_schema() -> R<()> {
    let found = exec("SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'jobs_status'", vec![])?;
    if !found.rows.is_empty() {
        return Ok(());
    }
    let ddl = [
        "CREATE TABLE IF NOT EXISTS users (
           tg_id INTEGER PRIMARY KEY, username TEXT, created_at INTEGER NOT NULL, banned INTEGER NOT NULL DEFAULT 0)",
        "CREATE TABLE IF NOT EXISTS widgets (
           id TEXT PRIMARY KEY, owner_id INTEGER NOT NULL, name TEXT NOT NULL, prompt TEXT NOT NULL,
           cur_version INTEGER NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, deleted_at INTEGER)",
        "CREATE INDEX IF NOT EXISTS widgets_owner ON widgets (owner_id, deleted_at, updated_at DESC)",
        "CREATE TABLE IF NOT EXISTS widget_versions (
           widget_id TEXT NOT NULL, version INTEGER NOT NULL, blob_key TEXT NOT NULL, bytes INTEGER NOT NULL,
           sha256 TEXT NOT NULL, model TEXT, tokens_in INTEGER, tokens_out INTEGER, created_at INTEGER NOT NULL,
           PRIMARY KEY (widget_id, version))",
        "CREATE TABLE IF NOT EXISTS jobs (
           id TEXT PRIMARY KEY, owner_id INTEGER NOT NULL, chat_id INTEGER NOT NULL, private INTEGER NOT NULL,
           widget_id TEXT, kind TEXT NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, error_code TEXT,
           attempts INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, finished_at INTEGER)",
        "CREATE TABLE IF NOT EXISTS updates (update_id INTEGER PRIMARY KEY, received_at INTEGER NOT NULL)",
        "CREATE INDEX IF NOT EXISTS jobs_status ON jobs (status, created_at)",
    ];
    sql::batch(&ddl.iter().map(|s| stmt(s, vec![])).collect::<Vec<_>>(), true)?;
    Ok(())
}

// ---------------------------------------------------------------------------------- library

struct NewWidget<'a> {
    id: &'a str,
    owner_id: i64,
    name: &'a str,
    prompt: &'a str,
    html: &'a str,
    model: Option<&'a str>,
    tokens_in: Option<i64>,
    tokens_out: Option<i64>,
}

/// Writes the HTML to blob first, then the rows: a crash in between leaves an orphan blob, never a
/// row pointing at nothing. `id` is fixed by the caller so a retried job reuses it.
fn save_widget(w: &NewWidget) -> R<()> {
    let now = now_ms();
    let key = format!("w/{}/1.html", w.id);
    blob::put(&key, Some("text/html; charset=utf-8"), w.html.as_bytes())?;
    sql::batch(
        &[
            stmt("INSERT OR IGNORE INTO users (tg_id, created_at) VALUES (?, ?)", vec![SqlValue::Integer(w.owner_id), SqlValue::Integer(now)]),
            stmt(
                "INSERT OR IGNORE INTO widgets (id, owner_id, name, prompt, cur_version, created_at, updated_at)
                 VALUES (?, ?, ?, ?, 1, ?, ?)",
                vec![t(w.id), SqlValue::Integer(w.owner_id), t(w.name), t(w.prompt), SqlValue::Integer(now), SqlValue::Integer(now)],
            ),
            stmt(
                "INSERT OR IGNORE INTO widget_versions (widget_id, version, blob_key, bytes, sha256, model, tokens_in, tokens_out, created_at)
                 VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    t(w.id),
                    t(&key),
                    SqlValue::Integer(w.html.len() as i64),
                    t(&sha256_hex(w.html)),
                    opt_t(w.model),
                    opt_i(w.tokens_in),
                    opt_i(w.tokens_out),
                    SqlValue::Integer(now),
                ],
            ),
        ],
        true,
    )?;
    Ok(())
}

/// Telegram HTML card + the Open button for one widget.
fn card(cfg: &Config, id: &str, name: &str, private_chat: bool, lead: &str) -> (String, Vec<Vec<Value>>) {
    let url = cfg.widget_url(id);
    let mut lines = vec![lead.to_string(), format!("<b>{}</b>", escape_html(name)), format!("ID: <code>{id}</code>")];
    if url.starts_with("http") {
        lines.push(format!("Link: {}", escape_html(&url)));
    }
    let buttons = open_button(&url, private_chat, "Open").map(|b| vec![vec![b]]).unwrap_or_default();
    (lines.join("\n"), buttons)
}

/// (id, name) of a live widget of `owner` by id, else by name (newest first).
fn find_widget(owner: i64, reference: &str) -> R<Option<(String, String)>> {
    let live = "SELECT id, name FROM widgets WHERE owner_id = ? AND deleted_at IS NULL";
    let mut rows = Vec::new();
    if is_widget_id(reference) {
        rows = exec(&format!("{live} AND id = ?"), vec![SqlValue::Integer(owner), t(reference)])?.rows;
    }
    if rows.is_empty() {
        rows = exec(
            &format!("{live} AND name = ? COLLATE NOCASE ORDER BY updated_at DESC LIMIT 1"),
            vec![SqlValue::Integer(owner), t(reference)],
        )?
        .rows;
    }
    Ok(rows.first().map(|r| (text(r.first()), text(r.get(1)))))
}

// ---------------------------------------------------------------------------------- webhook

fn handle_webhook(req: &Request, cfg: &Config) -> R<Reply> {
    let (Some(secret), true) = (cfg.webhook_secret.as_deref().filter(|_| cfg.webhook_secret_ok()), cfg.bot_token.is_some()) else {
        return Ok(error(503, "not_configured", "the bot is not configured"));
    };
    if !safe_equal(&req.header("x-telegram-bot-api-secret-token").unwrap_or_default(), secret) {
        return Ok(error(401, "unauthorized", "bad secret token"));
    }
    if req.body.is_empty() {
        return Ok(error(400, "invalid_body", "a JSON body is required"));
    }
    let Ok(raw) = serde_json::from_slice::<Value>(&req.body) else {
        return Ok(error(400, "invalid_json", "the body is not valid JSON"));
    };
    let Some(update) = telegram::parse_update(&raw) else {
        return Ok(error(400, "invalid_update", "not a Telegram update"));
    };

    ensure_schema()?;
    let now = now_ms();
    // Telegram re-delivers an update until it gets a 2xx: claim the id; a repeat is answered 200.
    let claim = exec(
        "INSERT OR IGNORE INTO updates (update_id, received_at) VALUES (?, ?)",
        vec![SqlValue::Integer(update.update_id), SqlValue::Integer(now)],
    )?;
    if claim.rows_affected == 0 {
        return Ok(json_reply(200, json!({"ok": true, "duplicate": true})));
    }
    let done = (|| -> R<()> {
        if let Some(m) = &update.message {
            if let (Some(text), Some(from)) = (&m.text, m.from_id) {
                let action = bot::route(text, m.reply_text.as_deref(), m.chat_type == "private", &cfg.bot_username);
                perform(action, m, from, update.update_id, cfg, req)?;
            }
        }
        if update.update_id % 100 == 0 {
            exec("DELETE FROM updates WHERE received_at < ?", vec![SqlValue::Integer(now - 3 * DAY_MS)])?;
        }
        Ok(())
    })();
    if let Err(e) = done {
        // Release the claim and answer 5xx so Telegram retries; every effect is keyed by the update id.
        log::log(log::Level::Error, &format!("update {} failed: {}", update.update_id, e.text()));
        let _ = exec("DELETE FROM updates WHERE update_id = ?", vec![SqlValue::Integer(update.update_id)]);
        return Ok(error(500, "temporary_failure", "try again later"));
    }
    Ok(json_reply(200, json!({"ok": true})))
}

fn perform(a: Action, m: &IncomingMessage, from: i64, update_id: i64, cfg: &Config, req: &Request) -> R<()> {
    let private_chat = m.chat_type == "private";
    let chat = m.chat_id;
    match a {
        Action::Ignore => Ok(()),
        Action::Reply(text) => reply(cfg, chat, &text, vec![]),
        Action::Start => {
            exec(
                "INSERT OR IGNORE INTO users (tg_id, username, created_at) VALUES (?, ?, ?)",
                vec![SqlValue::Integer(from), opt_t(m.from_username.as_deref()), SqlValue::Integer(now_ms())],
            )?;
            reply(cfg, chat, HELP, vec![])
        }
        Action::Save { name, html } => {
            let count = exec("SELECT COUNT(*) FROM widgets WHERE owner_id = ? AND deleted_at IS NULL", vec![SqlValue::Integer(from)])?;
            if int(count.rows.first().and_then(|r| r.first())) >= MAX_WIDGETS_PER_USER {
                return reply(cfg, chat, &format!("Your library is full ({MAX_WIDGETS_PER_USER} widgets). Delete some with /delete first."), vec![]);
            }
            // The id comes from the update, so a retried update saves the same widget once.
            let id = derived_id(&format!("save:{update_id}"));
            let doc = match extract_html(&html) {
                Extracted::Ok(d) => d,
                Extracted::TooLarge => return reply(cfg, chat, "That page is too big (256 KB at most).", vec![]),
                Extracted::NoHtml => return reply(cfg, chat, "I could not find an HTML page in that message.", vec![]),
            };
            save_widget(&NewWidget {
                id: &id,
                owner_id: from,
                name: &name,
                prompt: "(saved by hand)",
                html: &doc,
                model: None,
                tokens_in: None,
                tokens_out: None,
            })?;
            let (text, buttons) = card(cfg, &id, &name, private_chat, "Saved to your library:");
            reply(cfg, chat, &text, buttons)
        }
        Action::Library { page } => {
            let offset = (page - 1) * LIBRARY_PAGE;
            let rows = exec(
                "SELECT id, name FROM widgets WHERE owner_id = ? AND deleted_at IS NULL
                 ORDER BY updated_at DESC LIMIT ? OFFSET ?",
                vec![SqlValue::Integer(from), SqlValue::Integer(LIBRARY_PAGE + 1), SqlValue::Integer(offset)],
            )?
            .rows;
            if rows.is_empty() {
                let text = if page == 1 { "Your library is empty. Send /new with a prompt, or /save with your own HTML." } else { "No more widgets." };
                return reply(cfg, chat, text, vec![]);
            }
            let shown: Vec<(String, String)> = rows.iter().take(LIBRARY_PAGE as usize).map(|r| (text(r.first()), text(r.get(1)))).collect();
            let mut lines: Vec<String> = shown
                .iter()
                .enumerate()
                .map(|(i, (id, name))| format!("{}. <b>{}</b> — <code>{id}</code>", offset + i as i64 + 1, escape_html(name)))
                .collect();
            if rows.len() as i64 > LIBRARY_PAGE {
                lines.push(format!("\nMore: /library {}", page + 1));
            }
            let buttons = shown.iter().filter_map(|(id, name)| open_button(&cfg.widget_url(id), private_chat, name)).map(|b| vec![b]).collect();
            reply(cfg, chat, &format!("Your widgets:\n{}\n\n/open <i>id</i> to open one, /delete <i>id</i> to remove it.", lines.join("\n")), buttons)
        }
        Action::Open { reference } => match find_widget(from, &reference)? {
            None => reply(cfg, chat, &format!("No widget <b>{}</b> in your library. /library lists them.", escape_html(&reference)), vec![]),
            Some((id, name)) => {
                let (text, buttons) = card(cfg, &id, &name, private_chat, "Here it is:");
                reply(cfg, chat, &text, buttons)
            }
        },
        Action::Delete { id } => {
            if !is_widget_id(&id) {
                return reply(cfg, chat, "That is not a widget id. /library shows the ids.", vec![]);
            }
            let r = exec(
                "UPDATE widgets SET deleted_at = ? WHERE id = ? AND owner_id = ? AND deleted_at IS NULL",
                vec![SqlValue::Integer(now_ms()), t(&id), SqlValue::Integer(from)],
            )?;
            if r.rows_affected > 0 {
                for k in exec("SELECT blob_key FROM widget_versions WHERE widget_id = ?", vec![t(&id)])?.rows {
                    blob::delete(&text(k.first()))?;
                }
            }
            reply(cfg, chat, if r.rows_affected > 0 { "Deleted." } else { "No such widget in your library." }, vec![])
        }
        Action::Generate { prompt } => start_generation(&prompt, m, from, update_id, cfg, req),
    }
}

/// The breaker's reason while it is open.
fn breaker_open() -> R<Option<String>> {
    let Some(kv::Value::Json(s)) = kv::get(BREAKER_KEY)? else { return Ok(None) };
    let b: Value = serde_json::from_str(&s).unwrap_or(Value::Null);
    Ok((b["blockedUntil"].as_i64().unwrap_or(0) > now_ms()).then(|| b["reason"].as_str().unwrap_or("credits").to_string()))
}

fn start_generation(prompt: &str, m: &IncomingMessage, from: i64, update_id: i64, cfg: &Config, req: &Request) -> R<()> {
    let chat = m.chat_id;
    if cfg.openrouter_key.is_none() {
        return reply(cfg, chat, &openrouter::user_message(AiErrorKind::NotConfigured), vec![]);
    }
    let now = now_ms();
    let minute = kv::incr(format!("rl/{from}/{}", now / 60_000).as_bytes(), 1, kv::SetOptions { ttl_seconds: Some(120) })?;
    let today = kv::incr(format!("day/{from}/{}", utc_date(now)).as_bytes(), 1, kv::SetOptions { ttl_seconds: Some(2 * 86_400) })?;
    if minute > PER_MINUTE {
        return reply(cfg, chat, "Slow down a little: at most 5 widgets a minute.", vec![]);
    }
    if today > cfg.daily_limit {
        return reply(cfg, chat, &format!("That is {} widgets today, the daily limit. /library still works.", cfg.daily_limit), vec![]);
    }

    let job_id = format!("j{update_id}");
    let paused = breaker_open()?;
    exec(
        "INSERT OR IGNORE INTO jobs (id, owner_id, chat_id, private, kind, prompt, status, created_at)
         VALUES (?, ?, ?, ?, 'new', ?, ?, ?)",
        vec![
            t(&job_id),
            SqlValue::Integer(from),
            SqlValue::Integer(chat),
            SqlValue::Integer(i64::from(m.chat_type == "private")),
            t(prompt),
            t(if paused.is_some() { "waiting_credit" } else { "queued" }),
            SqlValue::Integer(now),
        ],
    )?;
    if let Some(reason) = paused {
        // No OpenRouter call while the breaker is open: the prompt waits for /admin/resume.
        let kind = if reason == "auth" { AiErrorKind::Auth } else { AiErrorKind::Credits };
        return reply(cfg, chat, &format!("{}{KEPT}", openrouter::user_message(kind)), vec![]);
    }
    let body = json!({"job": job_id}).to_string();
    queue::enqueue(&req.self_slug(), body.as_bytes(), &queue::SendOptions { delay_seconds: None, dedup_id: Some(format!("job:{job_id}")) })?;
    reply(cfg, chat, "Generating your widget… this can take a minute.", vec![])
}

// ---------------------------------------------------------------------------------- queue

fn generate(cfg: &Config, prompt: &str) -> GenResult {
    let Some(key) = cfg.openrouter_key.as_deref() else {
        return openrouter::fail(AiErrorKind::NotConfigured, None, "OPENROUTER_API_KEY is not set", None);
    };
    let auth = format!("Bearer {key}");
    let mut headers = vec![("authorization", auth.as_str()), ("content-type", "application/json"), ("x-title", "widgetcreatormegabot")];
    if let Some(u) = cfg.public_url.as_deref() {
        headers.push(("http-referer", u));
    }
    let body = openrouter::chat_request(prompt, &cfg.model).to_string();
    match post(&format!("{}/chat/completions", cfg.openrouter_base), &headers, body.as_bytes(), 120) {
        Ok(r) => openrouter::classify(r.status, &r.body, r.retry_after.as_deref()),
        Err(e) => openrouter::fail(AiErrorKind::Network, None, e, None),
    }
}

/// What the queue should do with one message.
enum Outcome {
    Ack,
    Retry(Option<u64>),
}

fn run_job(body: &Value, cfg: &Config) -> R<Outcome> {
    let Some(job_id) = body["job"].as_str() else { return Ok(Outcome::Ack) };
    let rows = exec("SELECT owner_id, chat_id, private, prompt, status, attempts FROM jobs WHERE id = ?", vec![t(job_id)])?.rows;
    let Some(job) = rows.first() else { return Ok(Outcome::Ack) };
    let status = text(job.get(4));
    if status != "queued" && status != "running" {
        return Ok(Outcome::Ack); // done, failed, waiting
    }
    let (owner, chat, private_chat, prompt) = (int(job.first()), int(job.get(1)), int(job.get(2)) == 1, text(job.get(3)));
    let attempts = int(job.get(5)) + 1;
    exec("UPDATE jobs SET status = 'running', attempts = ? WHERE id = ?", vec![SqlValue::Integer(attempts), t(job_id)])?;

    if breaker_open()?.is_some() {
        exec("UPDATE jobs SET status = 'waiting_credit' WHERE id = ?", vec![t(job_id)])?;
        reply(cfg, chat, &format!("{}{KEPT}", openrouter::user_message(AiErrorKind::Credits)), vec![])?;
        return Ok(Outcome::Ack);
    }

    let e: AiError = match generate(cfg, &prompt) {
        GenResult::Ok { html, model, tokens_in, tokens_out } => {
            // Deterministic id per job: a redelivered message finds the widget it already saved.
            let id = derived_id(&format!("job:{job_id}"));
            let name = title_of(&html).unwrap_or_else(|| {
                if prompt.chars().count() > 40 {
                    format!("{}…", prompt.chars().take(39).collect::<String>())
                } else {
                    prompt.clone()
                }
            });
            save_widget(&NewWidget {
                id: &id,
                owner_id: owner,
                name: &name,
                prompt: &prompt,
                html: &html,
                model: model.as_deref(),
                tokens_in,
                tokens_out,
            })?;
            exec(
                "UPDATE jobs SET status = 'done', widget_id = ?, finished_at = ? WHERE id = ?",
                vec![t(&id), SqlValue::Integer(now_ms()), t(job_id)],
            )?;
            let (text, buttons) = card(cfg, &id, &name, private_chat, "Your widget is ready and saved to /library:");
            reply(cfg, chat, &text, buttons)?;
            return Ok(Outcome::Ack);
        }
        GenResult::Err(e) => e,
    };

    warn(&format!("job {job_id}: openrouter {} ({}): {}", e.kind.as_str(), e.status.map_or("-".into(), |s| s.to_string()), e.message));
    if e.kind.retryable() && attempts < MAX_AI_ATTEMPTS {
        exec("UPDATE jobs SET status = 'queued', error_code = ? WHERE id = ?", vec![t(e.kind.as_str()), t(job_id)])?;
        return Ok(Outcome::Retry(e.retry_after.map(|r| r.max(1))));
    }
    let waiting = e.kind.opens_breaker();
    if waiting {
        let state = json!({"blockedUntil": now_ms() + BREAKER_SECONDS * 1000, "reason": e.kind.as_str()}).to_string();
        kv::set(BREAKER_KEY, &kv::Value::Json(state), kv::SetOptions { ttl_seconds: Some(BREAKER_SECONDS as u64) })?;
        alert_admin(cfg, e.kind.as_str());
    }
    exec(
        "UPDATE jobs SET status = ?, error_code = ?, finished_at = ? WHERE id = ?",
        vec![t(if waiting { "waiting_credit" } else { "failed" }), t(e.kind.as_str()), SqlValue::Integer(now_ms()), t(job_id)],
    )?;
    reply(cfg, chat, &format!("{}{}", openrouter::user_message(e.kind), if waiting { KEPT } else { "" }), vec![])?;
    Ok(Outcome::Ack)
}

/// Once per 6 h: tell the admin chat (ADMIN_CHAT_ID) that OpenRouter refuses the bot.
fn alert_admin(cfg: &Config, kind: &str) {
    let Some(admin) = cfg.admin_chat_id else { return };
    match kv::incr(format!("alert/{kind}").as_bytes(), 1, kv::SetOptions { ttl_seconds: Some(6 * 3600) }) {
        Ok(1) => {}
        _ => return,
    }
    let text = format!("@widgetcreatormegabot: OpenRouter refused a generation (<code>{kind}</code>). Generation is paused; POST /admin/resume after fixing it.");
    if let Err(e) = reply(cfg, admin, &text, vec![]) {
        warn(&format!("admin alert: {}", e.text()));
    }
}

/// `{messages: [{id, body, attempt}]}`: a 2xx acks all but the ids in `x-rt-queue-retry`.
fn handle_queue(req: &Request, cfg: &Config) -> R<Reply> {
    ensure_schema()?;
    let batch: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
    let mut retry = Vec::new();
    for m in batch["messages"].as_array().into_iter().flatten() {
        let id = m["id"].as_str().unwrap_or("");
        // The body arrives as JSON, or as the JSON text when the platform passes it as a string.
        let body = match &m["body"] {
            Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
            v => v.clone(),
        };
        let outcome = run_job(&body, cfg).unwrap_or_else(|e| {
            log::log(log::Level::Error, &format!("queue message {id} (attempt {}) failed: {}", m["attempt"], e.text()));
            match e {
                Fail::Telegram { retry_after: Some(r), .. } => Outcome::Retry(Some(r)),
                _ => Outcome::Retry(None),
            }
        });
        if let Outcome::Retry(delay) = outcome {
            retry.push(delay.map_or(id.to_string(), |d| format!("{id};delay={d}")));
        }
    }
    let mut r = json_reply(200, json!({"ok": true}));
    if !retry.is_empty() {
        r.headers.push(("x-rt-queue-retry".into(), retry.join(",").into_bytes()));
    }
    Ok(r)
}

// ---------------------------------------------------------------------------------- admin

fn require_admin(req: &Request, cfg: &Config) -> Option<Reply> {
    let Some(expected) = cfg.admin_token.as_deref().filter(|t| t.len() >= MIN_SECRET_LENGTH) else {
        return Some(error(503, "admin_disabled", &format!("set the ADMIN_TOKEN secret (at least {MIN_SECRET_LENGTH} characters)")));
    };
    let given = req.header("authorization").and_then(|h| h.strip_prefix("Bearer ").map(|t| t.trim().to_string()));
    if given.is_some_and(|g| safe_equal(&g, expected)) {
        return None;
    }
    let mut r = error(401, "unauthorized", "admin token required");
    r.headers.push(("www-authenticate".into(), b"Bearer".to_vec()));
    Some(r)
}

fn handle_setup(req: &Request, cfg: &Config) -> R<Reply> {
    if cfg.bot_token.is_none() {
        return Ok(error(503, "not_configured", "set the TELEGRAM_BOT_TOKEN secret"));
    }
    if !cfg.webhook_secret_ok() {
        return Ok(error(503, "not_configured", "set TELEGRAM_WEBHOOK_SECRET: 16-256 characters of A-Z a-z 0-9 _ -"));
    }
    if req.body.len() > 4096 {
        return Ok(error(413, "too_large", "body must be at most 4096 bytes"));
    }
    let opts: Value = if req.body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice(&req.body) {
            Ok(v) => v,
            Err(_) => return Ok(error(400, "invalid_json", "the body is not valid JSON")),
        }
    };
    let url = opts["url"].as_str().map(String::from).or_else(|| cfg.public_url.as_ref().map(|u| format!("{u}/webhook")));
    let Some(url) = url.filter(|u| u.starts_with("https://") && u.len() <= 512) else {
        return Ok(error(400, "invalid_url", "Telegram needs an https:// webhook URL: set PUBLIC_URL or send {\"url\": …}"));
    };
    let commands: Vec<Value> = COMMANDS.iter().map(|(c, d)| json!({"command": c, "description": d})).collect();
    let steps = (|| -> R<Value> {
        let me = tg(cfg, "getMe", &json!({}))?;
        tg(
            cfg,
            "setWebhook",
            &json!({
                "url": url,
                "secret_token": cfg.webhook_secret,
                "allowed_updates": ["message"],
                "max_connections": 10,
                "drop_pending_updates": opts["dropPendingUpdates"] == true,
            }),
        )?;
        tg(cfg, "setMyCommands", &json!({"commands": commands}))?;
        Ok(me)
    })();
    Ok(match steps {
        Ok(me) => json_reply(200, json!({"ok": true, "bot": me["username"], "webhook": url})),
        Err(Fail::Telegram { description, .. }) => error(502, "telegram_error", &description),
        Err(_) => error(502, "telegram_unreachable", "could not reach the Telegram Bot API"),
    })
}

fn handle_status(cfg: &Config) -> R<Reply> {
    ensure_schema()?;
    let c = exec(
        "SELECT (SELECT COUNT(*) FROM widgets WHERE deleted_at IS NULL),
                (SELECT COUNT(*) FROM users),
                (SELECT COUNT(*) FROM jobs WHERE status = 'waiting_credit'),
                (SELECT COUNT(*) FROM jobs WHERE status = 'failed')",
        vec![],
    )?;
    let row = c.rows.first();
    let n = |i: usize| int(row.and_then(|r| r.get(i)));
    let webhook = match tg(cfg, "getWebhookInfo", &json!({})) {
        Ok(v) => v,
        Err(Fail::Telegram { description, .. }) => json!({"error": description}),
        Err(_) => json!({"error": "telegram unreachable"}),
    };
    let breaker = match kv::get(BREAKER_KEY)? {
        Some(kv::Value::Json(s)) => serde_json::from_str(&s).unwrap_or(Value::Null),
        _ => Value::Null,
    };
    Ok(json_reply(
        200,
        json!({
            "counts": {"widgets": n(0), "users": n(1), "waiting_credit": n(2), "failed": n(3)},
            "breaker": breaker,
            "webhook": webhook,
        }),
    ))
}

/// Clears the breaker and re-queues the oldest 20 held prompts (run again for more).
fn handle_resume(req: &Request) -> R<Reply> {
    ensure_schema()?;
    kv::delete(BREAKER_KEY)?;
    let held = exec("SELECT id FROM jobs WHERE status = 'waiting_credit' ORDER BY created_at LIMIT 20", vec![])?.rows;
    let stamp = now_ms();
    let slug = req.self_slug();
    for j in &held {
        let id = text(j.first());
        exec("UPDATE jobs SET status = 'queued', attempts = 0 WHERE id = ? AND status = 'waiting_credit'", vec![t(&id)])?;
        let body = json!({"job": id}).to_string();
        queue::enqueue(&slug, body.as_bytes(), &queue::SendOptions { delay_seconds: None, dedup_id: Some(format!("job:{id}:{stamp}")) })?;
    }
    Ok(json_reply(200, json!({"ok": true, "requeued": held.len()})))
}

fn serve_widget(id: &str) -> R<Reply> {
    if !is_widget_id(id) {
        return Ok(error(404, "not_found", "no such widget"));
    }
    ensure_schema()?;
    let rows = exec(
        "SELECT v.blob_key FROM widgets w JOIN widget_versions v ON v.widget_id = w.id AND v.version = w.cur_version
         WHERE w.id = ? AND w.deleted_at IS NULL",
        vec![t(id)],
    )?
    .rows;
    let Some(key) = rows.first().map(|r| text(r.first())) else { return Ok(error(404, "not_found", "no such widget")) };
    let Some((_, body)) = blob::get(&key)? else { return Ok(error(404, "not_found", "no such widget")) };
    let headers = widgets::widget_headers().iter().map(|(k, v)| (k.to_string(), v.as_bytes().to_vec())).collect();
    Ok(Reply { status: 200, headers, body })
}

// ---------------------------------------------------------------------------------- entry

fn route(req: &Request, cfg: &Config) -> R<Reply> {
    let path = req.path.as_str();
    let m = req.method.as_str();
    if path == "/__rt/queue" && m == "POST" && req.header("x-rt-trigger").as_deref() == Some("queue") {
        return handle_queue(req, cfg);
    }
    if path == "/webhook" && m == "POST" {
        return handle_webhook(req, cfg);
    }
    if let Some(id) = path.strip_prefix("/w/").filter(|id| !id.contains('/')) {
        if m == "GET" || m == "HEAD" {
            return serve_widget(id);
        }
    }
    if path == "/" && m == "GET" {
        return Ok(json_reply(
            200,
            json!({
                "service": "widget-bot",
                "configured": {
                    "botToken": cfg.bot_token.is_some(),
                    "webhookSecret": cfg.webhook_secret_ok(),
                    "adminToken": cfg.admin_token.is_some(),
                    "openRouterKey": cfg.openrouter_key.is_some(),
                    "publicUrl": cfg.public_url.is_some(),
                },
            }),
        ));
    }
    if !matches!(path, "/setup" | "/status" | "/admin/resume") {
        return Ok(error(404, "not_found", "no such route"));
    }
    if let Some(denied) = require_admin(req, cfg) {
        return Ok(denied);
    }
    match (path, m) {
        ("/setup", "POST") => handle_setup(req, cfg),
        ("/status", "GET") => handle_status(cfg),
        ("/admin/resume", "POST") => handle_resume(req),
        _ => Ok(error(405, "method_not_allowed", &format!("{m} is not allowed here"))),
    }
}

impl Guest for Component {
    fn handle(incoming: IncomingRequest, out: ResponseOutparam) {
        let method = method_name(&incoming.method());
        let pq = incoming.path_with_query().unwrap_or_else(|| "/".into());
        let raw_path = pq.split('?').next().unwrap_or("/").trim_end_matches('/');
        let path = if raw_path.is_empty() { "/".to_string() } else { raw_path.to_string() };
        let headers = incoming.headers().entries();
        let head = method == "HEAD";
        let Some(body) = read_body(&incoming, MAX_UPDATE_BYTES + 1024 * 1024) else {
            return send(out, error(413, "too_large", &format!("body must be at most {MAX_UPDATE_BYTES} bytes")), head);
        };
        if path == "/webhook" && body.len() > MAX_UPDATE_BYTES {
            return send(out, error(413, "too_large", &format!("body must be at most {MAX_UPDATE_BYTES} bytes")), head);
        }
        let req = Request { method, path, headers, body };
        let cfg = config();
        let reply = route(&req, &cfg).unwrap_or_else(|e| {
            log::log(log::Level::Error, &e.text());
            error(500, "internal", "internal error")
        });
        send(out, reply, head);
    }
}
