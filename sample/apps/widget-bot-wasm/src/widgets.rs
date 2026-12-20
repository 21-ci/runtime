//! Widget HTML: extraction from model output, validation, ids and the headers widgets are served
//! with. Same rules as the Deno version (widget-bot-deno/src/widgets.ts).

use sha2::{Digest, Sha256};

pub const MAX_WIDGET_BYTES: usize = 256 * 1024;
pub const MAX_NAME_CHARS: usize = 64;
pub const TELEGRAM_WEB_APP_JS: &str = "https://telegram.org/js/telegram-web-app.js";

/// Widgets are untrusted (AI output or pasted by a user) and share the host with /webhook: the
/// sandbox gives them an opaque origin and connect-src 'none' keeps them from calling anything.
pub const WIDGET_CSP: &str = "sandbox allow-scripts allow-forms allow-popups; default-src 'none'; \
script-src 'unsafe-inline' https://telegram.org; style-src 'unsafe-inline'; img-src data: blob: https:; \
font-src data:; connect-src 'none'; frame-ancestors https://web.telegram.org https://*.telegram.org";

pub fn widget_headers() -> [(&'static str, &'static str); 5] {
    [
        ("content-type", "text/html; charset=utf-8"),
        ("content-security-policy", WIDGET_CSP),
        ("x-content-type-options", "nosniff"),
        ("referrer-policy", "no-referrer"),
        ("cache-control", "private, max-age=0"),
    ]
}

#[derive(Debug, PartialEq, Eq)]
pub enum Extracted {
    Ok(String),
    NoHtml,
    TooLarge,
}

fn is_tag_name_start(b: u8) -> bool {
    b.is_ascii_alphabetic()
}

/// Index of the first `<!doctype html` or `<html` (followed by whitespace or `>`).
fn document_start(lower: &str) -> Option<usize> {
    let b = lower.as_bytes();
    let mut best: Option<usize> = None;
    if let Some(i) = find_doctype(lower) {
        best = Some(i);
    }
    let mut from = 0;
    while let Some(i) = lower[from..].find("<html") {
        let at = from + i;
        if matches!(b.get(at + 5), Some(c) if c.is_ascii_whitespace() || *c == b'>') {
            best = Some(best.map_or(at, |x| x.min(at)));
            break;
        }
        from = at + 5;
    }
    best
}

fn find_doctype(lower: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(i) = lower[from..].find("<!doctype") {
        let at = from + i;
        let rest = lower[at + 9..].trim_start();
        if lower[at + 9..].len() > rest.len() && rest.starts_with("html") {
            return Some(at);
        }
        from = at + 9;
    }
    None
}

/// End (exclusive) of the first `</html>` (with optional whitespace before `>`) in `lower`.
fn html_close_end(lower: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(i) = lower[from..].find("</html") {
        let at = from + i + 6;
        let rest = &lower[at..];
        let trimmed = rest.trim_start();
        if trimmed.starts_with('>') {
            return Some(at + (rest.len() - trimmed.len()) + 1);
        }
        from = at;
    }
    None
}

/// Has an opening tag (`<name` + whitespace or `>`) and some closing tag after it.
fn has_element(s: &str) -> bool {
    let b = s.as_bytes();
    for (i, _) in s.match_indices('<') {
        let name_end = b[i + 1..].iter().position(|c| !(c.is_ascii_alphanumeric() || *c == b'-')).map(|p| i + 1 + p);
        if let (Some(&first), Some(end)) = (b.get(i + 1), name_end) {
            if is_tag_name_start(first) && end > i + 1 && (b[end].is_ascii_whitespace() || b[end] == b'>') {
                return s[end..].contains("</");
            }
        }
    }
    false
}

/// The first fenced block (```lang\n … ``` or to the end of the text).
fn fenced(text: &str) -> Option<&str> {
    let start = text.find("```")?;
    let after = &text[start + 3..];
    let nl = after.find('\n')?;
    let lang = after[..nl].trim_end_matches('\r').trim_end_matches([' ', '\t']);
    if !lang.chars().all(|c| c.is_ascii_alphabetic()) {
        return None;
    }
    let body = &after[nl + 1..];
    Some(body.find("```").map_or(body, |e| &body[..e]))
}

/// Takes the first HTML document out of a model answer (prose and ``` fences around it are
/// dropped). A document without </html> runs to the end of its fence or of the text; a bare
/// fragment (tags but no <html>) is wrapped in a minimal page.
pub fn extract_html(text: &str) -> Extracted {
    let mut src = text;
    if let Some(f) = fenced(text) {
        if f.as_bytes().windows(2).any(|w| w[0] == b'<' && (w[1].is_ascii_alphabetic() || w[1] == b'!')) {
            src = f;
        }
    }
    let lower = src.to_ascii_lowercase();
    let html = if let Some(start) = document_start(&lower) {
        match html_close_end(&lower[start..]) {
            Some(end) => src[start..start + end].to_string(),
            None => src[start..].trim().to_string(),
        }
    } else if has_element(src) {
        format!("<!doctype html>\n<html><head><meta charset=\"utf-8\"></head><body>\n{}\n</body></html>", src.trim())
    } else {
        return Extracted::NoHtml;
    };
    let html = with_telegram_shell(&html);
    if html.len() > MAX_WIDGET_BYTES {
        return Extracted::TooLarge;
    }
    Extracted::Ok(html)
}

/// A pasted message is saved only when it plainly is HTML: it starts with a document or a tag.
pub fn looks_like_html(text: &str) -> bool {
    let t = text.trim_start().to_ascii_lowercase();
    if find_doctype(&t) == Some(0) || document_start(&t) == Some(0) {
        return true;
    }
    let b = t.as_bytes();
    if b.len() < 3 || b[0] != b'<' || !is_tag_name_start(b[1]) {
        return false;
    }
    let end = b[1..].iter().position(|c| !(c.is_ascii_alphanumeric() || *c == b'-')).map(|p| p + 1);
    matches!(end.and_then(|e| b.get(e)), Some(c) if c.is_ascii_whitespace() || *c == b'>' || *c == b'/')
}

/// Adds the viewport meta and the Telegram Mini App script when the page has none of its own.
pub fn with_telegram_shell(html: &str) -> String {
    let lower = html.to_ascii_lowercase();
    let mut inject = String::new();
    if !(lower.contains("name=\"viewport") || lower.contains("name='viewport") || lower.contains("name=viewport")) {
        inject.push_str("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">");
    }
    if !html.contains(TELEGRAM_WEB_APP_JS) {
        inject.push_str(&format!("<script src=\"{TELEGRAM_WEB_APP_JS}\"></script>"));
    }
    if inject.is_empty() {
        return html.to_string();
    }
    let tag_end = |name: &str| -> Option<usize> {
        let mut from = 0;
        while let Some(i) = lower[from..].find(name) {
            let at = from + i;
            if matches!(lower.as_bytes().get(at + name.len()), Some(c) if c.is_ascii_whitespace() || *c == b'>') {
                return lower[at..].find('>').map(|e| at + e + 1);
            }
            from = at + name.len();
        }
        None
    };
    if let Some(at) = tag_end("<head") {
        format!("{}{inject}{}", &html[..at], &html[at..])
    } else {
        let at = tag_end("<html").unwrap_or(0);
        format!("{}<head>{inject}</head>{}", &html[..at], &html[at..])
    }
}

pub fn title_of(html: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let open = lower.find("<title")?;
    let start = open + lower[open..].find('>')? + 1;
    let end = start + lower[start..].find("</title>")?;
    let mut t = html[start..end].to_string();
    for (e, c) in [("&lt;", "<"), ("&gt;", ">"), ("&quot;", "\""), ("&#39;", "'"), ("&apos;", "'"), ("&nbsp;", " "), ("&amp;", "&")] {
        t = t.replace(e, c);
    }
    let t = clean_name(&t);
    (!t.is_empty()).then_some(t)
}

/// One line, no control characters, at most MAX_NAME_CHARS.
pub fn clean_name(s: &str) -> String {
    let one: Vec<&str> = s.split(|c: char| c.is_whitespace() || c.is_control()).filter(|p| !p.is_empty()).collect();
    one.join(" ").chars().take(MAX_NAME_CHARS).collect()
}

pub fn is_widget_id(s: &str) -> bool {
    s.len() == 22 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn sha256_hex(s: &str) -> String {
    Sha256::digest(s.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// A widget id derived from an update or job id: a retried update or redelivered job saves the
/// same widget once. 22 hex characters (88 bits of a SHA-256).
pub fn derived_id(seed: &str) -> String {
    sha256_hex(seed)[..22].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(e: Extracted) -> String {
        match e {
            Extracted::Ok(h) => h,
            other => panic!("expected html, got {other:?}"),
        }
    }

    #[test]
    fn extracts_from_fences_and_prose() {
        let h = ok(extract_html("Sure!\n```html\n<!DOCTYPE html><html><head></head><body>hi</body></html>\n```\nEnjoy"));
        assert_eq!(
            h,
            format!("<!DOCTYPE html><html><head><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><script src=\"{TELEGRAM_WEB_APP_JS}\"></script></head><body>hi</body></html>")
        );
    }

    #[test]
    fn missing_close_fragment_and_failures() {
        assert!(ok(extract_html("<html><body><p>a")).ends_with("<p>a"));
        assert!(ok(extract_html("<div>x</div>")).contains("<body>\n<div>x</div>\n</body>"));
        assert_eq!(extract_html("no markup here"), Extracted::NoHtml);
        assert_eq!(extract_html(&format!("<html><body>{}</body></html>", "x".repeat(MAX_WIDGET_BYTES))), Extracted::TooLarge);
        let own = format!("<html><head><meta name=\"viewport\" content=\"x\"><script src=\"{TELEGRAM_WEB_APP_JS}\"></script></head></html>");
        assert_eq!(extract_html(&own), Extracted::Ok(own.clone()));
    }

    #[test]
    fn helpers() {
        assert_eq!(title_of("<title>\n A  &lt;b&gt; </title>").as_deref(), Some("A <b>"));
        assert_eq!(title_of("<p>none</p>"), None);
        assert!(looks_like_html("  <div>"));
        assert!(looks_like_html("<!doctype html><p>"));
        assert!(!looks_like_html("I like <b>"));
        assert!(is_widget_id(&derived_id("job:j1")));
        assert_ne!(derived_id("a"), derived_id("b"));
        assert_eq!(clean_name("a\n\tb  c"), "a b c");
        assert!(widget_headers()[1].1.starts_with("sandbox allow-scripts allow-forms allow-popups; default-src 'none';"));
    }
}
