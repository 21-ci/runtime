//! OpenRouter chat completions: request, error classification and the texts users see when the
//! AI is not available. Same matrix as widget-bot-deno/src/openrouter.ts.

use serde_json::{json, Value};

use crate::widgets::{extract_html, Extracted};

pub const DEFAULT_BASE_URL: &str = "https://openrouter.ai/api/v1";
pub const DEFAULT_MODEL: &str = "openai/gpt-4o-mini";
pub const MAX_PROMPT_CHARS: usize = 2000;

pub const SYSTEM_PROMPT: &str = "You build Telegram Mini App widgets. \
Return ONE self-contained HTML5 document and nothing else: no markdown fences, no explanations. \
Inline all CSS and JavaScript. The only external script allowed is https://telegram.org/js/telegram-web-app.js. \
Mobile first. Use the Telegram theme CSS variables (var(--tg-theme-bg-color), var(--tg-theme-text-color), \
var(--tg-theme-button-color), var(--tg-theme-button-text-color)) with sensible fallbacks. \
No network requests of any kind (no fetch, XHR, WebSocket, external images or fonts). Keep it under 60 KB.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AiErrorKind {
    NotConfigured,
    Credits,
    KeyLimit,
    InFlight,
    Auth,
    RateLimited,
    Unavailable,
    BadRequest,
    Provider,
    Truncated,
    NoHtml,
    TooLarge,
    Network,
}

impl AiErrorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotConfigured => "not_configured",
            Self::Credits => "credits",
            Self::KeyLimit => "key_limit",
            Self::InFlight => "in_flight",
            Self::Auth => "auth",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::BadRequest => "bad_request",
            Self::Provider => "provider",
            Self::Truncated => "truncated",
            Self::NoHtml => "no_html",
            Self::TooLarge => "too_large",
            Self::Network => "network",
        }
    }

    /// Worth another attempt from the queue (with retry_after, or the queue's backoff).
    pub fn retryable(self) -> bool {
        matches!(self, Self::InFlight | Self::RateLimited | Self::Unavailable | Self::Network)
    }

    /// Turns off generation for a while, so further prompts do not call OpenRouter at all.
    pub fn opens_breaker(self) -> bool {
        matches!(self, Self::Credits | Self::KeyLimit | Self::Auth)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AiError {
    pub kind: AiErrorKind,
    pub status: Option<u16>,
    pub retry_after: Option<u64>,
    /// For logs only (never the key).
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum GenResult {
    Ok { html: String, model: Option<String>, tokens_in: Option<i64>, tokens_out: Option<i64> },
    Err(AiError),
}

pub fn fail(kind: AiErrorKind, status: Option<u16>, message: impl Into<String>, retry_after: Option<u64>) -> GenResult {
    GenResult::Err(AiError { kind, status, retry_after, message: message.into() })
}

pub fn chat_request(prompt: &str, model: &str) -> Value {
    json!({
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": format!("Build this widget: {prompt}")},
        ],
        "max_tokens": 8000,
        "temperature": 0.7,
    })
}

fn short(s: &str) -> String {
    s.chars().take(300).collect()
}

/// Maps one OpenRouter answer (status, body, Retry-After header) to a result.
pub fn classify(status: u16, body: &[u8], retry_after: Option<&str>) -> GenResult {
    let body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let err = body.get("error").filter(|e| e.is_object());
    let msg = err.and_then(|e| e["message"].as_str()).map(short).unwrap_or_else(|| format!("HTTP {status}"));
    let retry_after = retry_after.and_then(|h| h.trim().parse::<f64>().ok()).filter(|n| *n >= 0.0).map(|n| (n.ceil() as u64).min(3600));
    let s = Some(status);

    if !(200..=299).contains(&status) {
        return match status {
            402 => match err.and_then(|e| e["metadata"]["limit_source"].as_str()) {
                Some("openrouter_in_flight_budget") => fail(AiErrorKind::InFlight, s, msg, retry_after.or(Some(5))),
                Some("openrouter_key_limit") => fail(AiErrorKind::KeyLimit, s, msg, None),
                _ => fail(AiErrorKind::Credits, s, msg, None),
            },
            401 | 403 => fail(AiErrorKind::Auth, s, msg, None),
            429 => fail(AiErrorKind::RateLimited, s, msg, retry_after),
            400 => fail(AiErrorKind::BadRequest, s, msg, None),
            _ => fail(AiErrorKind::Unavailable, s, msg, retry_after),
        };
    }
    // A 200 can still carry an error raised mid-generation.
    if err.is_some() {
        return fail(AiErrorKind::Provider, s, msg, None);
    }
    let Some(choice) = body["choices"].get(0).filter(|c| c.is_object()) else {
        return fail(AiErrorKind::Provider, s, "no choices in the answer", None);
    };
    if choice["error"].is_object() {
        return fail(AiErrorKind::Provider, s, short(choice["error"]["message"].as_str().unwrap_or("choice error")), None);
    }
    let content = choice["message"]["content"].as_str().unwrap_or("");
    let cut = choice["finish_reason"].as_str() == Some("length");
    let html = match extract_html(content) {
        Extracted::Ok(h) => h,
        _ if cut => return fail(AiErrorKind::Truncated, s, "the answer was cut off (max_tokens)", None),
        Extracted::TooLarge => return fail(AiErrorKind::TooLarge, s, "document too large", None),
        Extracted::NoHtml => return fail(AiErrorKind::NoHtml, s, "no HTML in the answer", None),
    };
    if cut && !html.to_ascii_lowercase().contains("</html") {
        return fail(AiErrorKind::Truncated, s, "the answer was cut off (max_tokens)", None);
    }
    GenResult::Ok {
        html,
        model: body["model"].as_str().map(String::from),
        tokens_in: body["usage"]["prompt_tokens"].as_i64(),
        tokens_out: body["usage"]["completion_tokens"].as_i64(),
    }
}

pub const MANUAL_HINT: &str = "You can still add a widget yourself: send <code>/save Name</code> followed by the HTML (or reply /save to a message with the HTML), and /library shows everything you saved.";

/// Telegram HTML; no user or model text is in it.
pub fn user_message(k: AiErrorKind) -> String {
    use AiErrorKind::*;
    let lead = match k {
        NotConfigured => "AI generation is not set up on this bot yet.",
        Credits | KeyLimit => "AI generation is paused: the AI credit is used up.",
        Auth => "AI generation is unavailable right now (the AI provider refused our key). The admin has been told.",
        RateLimited | InFlight | Unavailable | Network => {
            "The AI service is busy or unreachable right now, so I could not build the widget. Please try again later."
        }
        BadRequest => "The AI service could not process that prompt. Try rewording it.",
        Truncated | TooLarge => "The generated widget was too big. Try asking for something simpler.",
        Provider | NoHtml => "The AI answered, but not with a usable widget. Please try again.",
    };
    format!("{lead}\n\n{MANUAL_HINT}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use AiErrorKind::*;

    fn kind(status: u16, body: Value, ra: Option<&str>) -> (AiErrorKind, Option<u64>) {
        match classify(status, body.to_string().as_bytes(), ra) {
            GenResult::Err(e) => (e.kind, e.retry_after),
            ok => panic!("expected an error, got {ok:?}"),
        }
    }
    fn e(code: u16, msg: &str) -> Value {
        json!({"error": {"code": code, "message": msg}})
    }
    fn answer(content: &str, finish: &str) -> Value {
        json!({"model": "m/x", "choices": [{"message": {"content": content}, "finish_reason": finish}], "usage": {"prompt_tokens": 5, "completion_tokens": 9}})
    }

    #[test]
    fn success_carries_html_model_usage() {
        match classify(200, answer("<html><body>x</body></html>", "stop").to_string().as_bytes(), None) {
            GenResult::Ok { model, tokens_in, tokens_out, html } => {
                assert_eq!((model.as_deref(), tokens_in, tokens_out), (Some("m/x"), Some(5), Some(9)));
                assert!(html.contains("<body>x</body>"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn failure_matrix() {
        assert_eq!(kind(402, e(402, "Insufficient credits"), None), (Credits, None));
        assert_eq!(kind(402, json!({"error": {"message": "cap", "metadata": {"limit_source": "openrouter_key_limit"}}}), None).0, KeyLimit);
        assert_eq!(kind(402, json!({"error": {"message": "b", "metadata": {"limit_source": "openrouter_in_flight_budget"}}}), Some("7")), (InFlight, Some(7)));
        assert_eq!(kind(401, e(401, "No auth credentials found"), None).0, Auth);
        assert_eq!(kind(403, e(403, "moderation"), None).0, Auth);
        assert_eq!(kind(429, e(429, "slow"), Some("3")), (RateLimited, Some(3)));
        assert_eq!(kind(400, e(400, "bad"), None).0, BadRequest);
        assert_eq!(classify(503, b"<html>gateway</html>", None), fail(Unavailable, Some(503), "HTTP 503", None));
        assert_eq!(kind(200, e(502, "provider died"), None).0, Provider);
        assert_eq!(kind(200, json!({"choices": [{"error": {"message": "x"}}]}), None).0, Provider);
        assert_eq!(kind(200, answer("I cannot help with that.", "stop"), None).0, NoHtml);
        assert_eq!(kind(200, answer("<html><body>half", "length"), None).0, Truncated);
    }

    #[test]
    fn policy_and_messages() {
        for k in [RateLimited, Unavailable, Network, InFlight] {
            assert!(k.retryable());
        }
        assert!(!Credits.retryable());
        for k in [Credits, KeyLimit, Auth] {
            assert!(k.opens_breaker());
        }
        assert!(!BadRequest.opens_breaker());
        for k in [NotConfigured, Credits, Auth, RateLimited, BadRequest, Provider, NoHtml, TooLarge] {
            assert!(user_message(k).ends_with(MANUAL_HINT), "{k:?}");
        }
        assert_eq!(chat_request("a clock", "m/y")["model"], "m/y");
    }
}
