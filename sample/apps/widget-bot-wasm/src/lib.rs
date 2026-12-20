//! @widgetcreatormegabot as a WASI P2 component: AI-generated Telegram Mini App widgets kept in a
//! per-user library. Same routes, storage and replies as widget-bot-deno (one smoke covers both).
//!
//!   POST /webhook        Telegram updates (X-Telegram-Bot-Api-Secret-Token checked)
//!   GET  /w/<id>         a widget page (capability URL, sandboxed by CSP)
//!   POST /setup          admin: getMe + setWebhook(PUBLIC_URL/webhook, secret) + setMyCommands
//!   GET  /status         admin: counters, AI breaker state, getWebhookInfo
//!   POST /admin/resume   admin: clear the AI breaker and re-queue the prompts it held
//!   GET  /               public health (which settings are present, never their values)
//!   POST /__rt/queue     queue trigger, {job}: one generation (never inside /webhook)

pub mod bot;
pub mod openrouter;
pub mod telegram;
pub mod widgets;

#[cfg(target_arch = "wasm32")]
mod component;
