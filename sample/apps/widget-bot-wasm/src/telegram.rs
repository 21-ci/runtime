//! Telegram Bot API: update validation, HTML escaping and request bodies (pure; the component
//! sends them). https://core.telegram.org/bots/api

use serde_json::{json, Value};

pub const TELEGRAM_TEXT_LIMIT: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessage {
    pub chat_id: i64,
    pub chat_type: String,
    pub message_id: i64,
    pub from_id: Option<i64>,
    pub from_username: Option<String>,
    pub text: Option<String>,
    /// Text of the message this one replies to (/save as a reply).
    pub reply_text: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedUpdate {
    pub update_id: i64,
    /// None for update types the bot ignores.
    pub message: Option<IncomingMessage>,
}

fn take(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn text_of(m: &Value) -> Option<String> {
    m["text"].as_str().map(|t| take(t, TELEGRAM_TEXT_LIMIT)).or_else(|| m["caption"].as_str().map(|t| take(t, 1024)))
}

/// Only the fields the bot uses are checked; anything malformed is rejected as a whole.
pub fn parse_update(raw: &Value) -> Option<ParsedUpdate> {
    let update_id = raw.get("update_id")?.as_i64().filter(|u| *u >= 0)?;
    let Some(msg) = raw.get("message") else {
        return Some(ParsedUpdate { update_id, message: None });
    };
    let chat = msg.get("chat").filter(|c| c.is_object())?;
    let chat_id = chat["id"].as_i64()?;
    let chat_type = chat["type"].as_str()?.to_string();
    let message_id = msg["message_id"].as_i64()?;
    let from = msg.get("from").filter(|f| f.is_object());
    Some(ParsedUpdate {
        update_id,
        message: Some(IncomingMessage {
            chat_id,
            chat_type,
            message_id,
            from_id: from.and_then(|f| f["id"].as_i64()),
            from_username: from.and_then(|f| f["username"].as_str()).map(|u| take(u, 64)),
            text: text_of(msg),
            reply_text: msg.get("reply_to_message").filter(|r| r.is_object()).and_then(text_of),
        }),
    })
}

/// Telegram HTML parse mode: <, > and & (and quotes, for attributes).
pub fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

pub fn clip(text: &str) -> String {
    if text.chars().count() <= TELEGRAM_TEXT_LIMIT {
        text.to_string()
    } else {
        format!("{}…", take(text, TELEGRAM_TEXT_LIMIT - 1))
    }
}

/// 16-256 characters of A-Z a-z 0-9 _ - (Telegram allows 1+, the bot wants an unguessable one).
pub fn is_valid_secret_token(s: &str) -> bool {
    (16..=256).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// An "Open" button: Mini App in private chats (needs https), a link elsewhere, none for http.
pub fn open_button(url: &str, private_chat: bool, text: &str) -> Option<Value> {
    if !url.starts_with("https://") {
        return None;
    }
    Some(if private_chat { json!({"text": text, "web_app": {"url": url}}) } else { json!({"text": text, "url": url}) })
}

/// sendMessage parameters; `html` must have every user or model string escaped.
pub fn send_message(chat_id: i64, html: &str, buttons: Vec<Vec<Value>>) -> Value {
    let mut p = json!({
        "chat_id": chat_id,
        "text": clip(html),
        "parse_mode": "HTML",
        "link_preview_options": {"is_disabled": true},
    });
    if !buttons.is_empty() {
        p["reply_markup"] = json!({ "inline_keyboard": buttons });
    }
    p
}

/// Telegram's answer: Ok(result) or Err((error_code, description, retry_after)).
pub fn api_result(status: u16, body: &[u8]) -> Result<Value, (i64, String, Option<u64>)> {
    let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    if (200..300).contains(&status) && v["ok"] == true {
        return Ok(v["result"].clone());
    }
    Err((
        v["error_code"].as_i64().unwrap_or(status as i64),
        v["description"].as_str().map(String::from).unwrap_or_else(|| format!("HTTP {status}")),
        v["parameters"]["retry_after"].as_u64(),
    ))
}

/// The chat cannot be reached and retrying will not help (blocked bot, deleted chat).
pub fn permanent(code: i64, description: &str) -> bool {
    let d = description.to_ascii_lowercase();
    code == 403 || (code == 400 && (d.contains("chat not found") || d.contains("user is deactivated") || d.contains("bot was kicked")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_messages_and_replies() {
        let u = parse_update(&json!({"update_id": 7, "message": {"message_id": 3, "chat": {"id": 42, "type": "private"},
            "from": {"id": 42, "username": "ann"}, "text": "/save X",
            "reply_to_message": {"message_id": 2, "chat": {"id": 42, "type": "private"}, "text": "<p>a</p>"}}}));
        assert_eq!(
            u,
            Some(ParsedUpdate {
                update_id: 7,
                message: Some(IncomingMessage {
                    chat_id: 42,
                    chat_type: "private".into(),
                    message_id: 3,
                    from_id: Some(42),
                    from_username: Some("ann".into()),
                    text: Some("/save X".into()),
                    reply_text: Some("<p>a</p>".into()),
                }),
            })
        );
        assert_eq!(parse_update(&json!({"update_id": 8, "edited_message": {}})), Some(ParsedUpdate { update_id: 8, message: None }));
        assert_eq!(parse_update(&json!({"update_id": "8"})), None);
        assert_eq!(parse_update(&json!({"update_id": 9, "message": {"message_id": 1, "chat": {"id": "x", "type": "private"}}})), None);
        assert_eq!(parse_update(&Value::Null), None);
    }

    #[test]
    fn escaping_buttons_tokens_results() {
        assert_eq!(escape_html("<b a=\"1\">&</b>"), "&lt;b a=&quot;1&quot;&gt;&amp;&lt;/b&gt;");
        assert_eq!(open_button("https://h/w/x", true, "Open"), Some(json!({"text": "Open", "web_app": {"url": "https://h/w/x"}})));
        assert_eq!(open_button("https://h/w/x", false, "Open"), Some(json!({"text": "Open", "url": "https://h/w/x"})));
        assert_eq!(open_button("http://h/w/x", true, "Open"), None);
        assert!(!is_valid_secret_token("short"));
        assert!(is_valid_secret_token(&"a".repeat(16)));
        assert!(!is_valid_secret_token(&format!("{}!", "a".repeat(15))));
        assert_eq!(api_result(200, br#"{"ok":true,"result":{"message_id":5}}"#), Ok(json!({"message_id": 5})));
        assert_eq!(
            api_result(429, br#"{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":3}}"#),
            Err((429, "Too Many Requests".into(), Some(3)))
        );
        assert!(permanent(403, "Forbidden: bot was blocked by the user"));
        assert!(!permanent(429, "Too Many Requests"));
    }
}
