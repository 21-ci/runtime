//! Embedded JavaScript (`/js` at the repository root): the bootstrap run when the base snapshot
//! is built, and the `std:*` modules served to guests by the bundle loader (not bundled).

pub const BOOTSTRAP_JS: &str = include_str!("../../../js/bootstrap.js");
pub const RT_KV_JS: &str = include_str!("../../../js/rt_kv.js");
pub const RT_SQL_JS: &str = include_str!("../../../js/rt_sql.js");
pub const RT_SQLITE_JS: &str = include_str!("../../../js/rt_sqlite.js");
pub const RT_BLOB_JS: &str = include_str!("../../../js/rt_blob.js");
pub const RT_QUEUE_JS: &str = include_str!("../../../js/rt_queue.js");
pub const RT_SERVICES_JS: &str = include_str!("../../../js/rt_services.js");
pub const RT_PLATFORM_JS: &str = include_str!("../../../js/rt_platform.js");
pub const RT_ASSETS_JS: &str = include_str!("../../../js/rt_assets.js");
pub const RT_LOG_JS: &str = include_str!("../../../js/rt_log.js");
pub const RT_SECRETS_JS: &str = include_str!("../../../js/rt_secrets.js");
pub const RT_LOCK_JS: &str = include_str!("../../../js/rt_lock.js");
pub const RT_SCHEDULE_JS: &str = include_str!("../../../js/rt_schedule.js");
pub const RT_DURABLE_JS: &str = include_str!("../../../js/rt_durable.js");
pub const RT_SOCKETS_JS: &str = include_str!("../../../js/rt_sockets.js");
pub const RT_TCP_JS: &str = include_str!("../../../js/rt_tcp.js");
pub const RT_CLOUDFLARE_SOCKETS_JS: &str = include_str!("../../../js/rt_cloudflare_sockets.js");
pub const RT_PUBSUB_JS: &str = include_str!("../../../js/rt_pubsub.js");
pub const RT_STREAM_JS: &str = include_str!("../../../js/rt_stream.js");
pub const RT_SDK_JS: &str = include_str!("../../../js/rt_sdk.js");
pub const RT_SDK_SERVER_JS: &str = include_str!("../../../js/rt_sdk_server.js");

/// `(specifier, source)` of every built-in `std:*` module.
pub const RT_MODULES: &[(&str, &str)] = &[
    ("std:kv", RT_KV_JS),
    ("std:assets", RT_ASSETS_JS),
    ("std:log", RT_LOG_JS),
    ("std:secrets", RT_SECRETS_JS),
    ("std:lock", RT_LOCK_JS),
    ("std:schedule", RT_SCHEDULE_JS),
    ("std:sockets", RT_SOCKETS_JS),
    ("std:sockets/tcp", RT_TCP_JS),
    ("cloudflare:sockets", RT_CLOUDFLARE_SOCKETS_JS),
    ("std:durable", RT_DURABLE_JS),
    ("std:sql", RT_SQL_JS),
    ("std:sqlite", RT_SQLITE_JS),
    ("std:blob", RT_BLOB_JS),
    ("std:queue", RT_QUEUE_JS),
    ("std:services", RT_SERVICES_JS),
    ("std:pubsub", RT_PUBSUB_JS),
    ("std:stream", RT_STREAM_JS),
    ("std:platform", RT_PLATFORM_JS),
    ("std:sdk", RT_SDK_JS),
    ("std:sdk/server", RT_SDK_SERVER_JS),
];

/// Source of a built-in `std:*` module.
pub fn rt_module_source(specifier: &str) -> Option<&'static str> {
    RT_MODULES.iter().find(|(s, _)| *s == specifier).map(|(_, src)| *src)
}

macro_rules! node_modules {
    ($($spec:literal => $file:literal),* $(,)?) => {
        &[$(($spec, include_str!(concat!("../../../js/node/", $file)))),*]
    };
}

/// `(specifier, source)` of every `node:*` module served under the `nodejs_compat` flag, plus the
/// internal `node:globals` module the build prepends to the entry module.
pub const NODE_MODULES: &[(&str, &str)] = node_modules![
    "node:assert" => "assert.js",
    "node:async_hooks" => "async_hooks.js",
    "node:buffer" => "buffer.js",
    "node:crypto" => "crypto.js",
    "node:dns" => "dns.js",
    "node:events" => "events.js",
    "node:globals" => "globals.js",
    "node:net" => "net.js",
    "node:os" => "os.js",
    "node:path" => "path.js",
    "node:process" => "process.js",
    "node:querystring" => "querystring.js",
    "node:stream" => "stream.js",
    "node:stream/promises" => "stream_promises.js",
    "node:stream/web" => "stream_web.js",
    "node:string_decoder" => "string_decoder.js",
    "node:timers" => "timers.js",
    "node:tls" => "tls.js",
    "node:url" => "url.js",
    "node:util" => "util.js",
    "node:zlib" => "zlib.js",
];

/// Source of a `node:*` module (served only when the bundle enables `nodejs_compat`).
pub fn node_module_source(specifier: &str) -> Option<&'static str> {
    NODE_MODULES.iter().find(|(s, _)| *s == specifier).map(|(_, src)| *src)
}

/// The error text for an import of a module renamed before release (`rt:kv` -> `std:kv`).
pub fn renamed_module_message(specifier: &str) -> Option<String> {
    rt_build::renamed_to(specifier).map(|to| format!("`{specifier}` was renamed to `{to}`"))
}
