//! What a message asks for (pure): commands, prompts and pasted HTML become an Action. The
//! component carries them out. Same rules as widget-bot-deno/src/bot.ts.

use crate::openrouter::MAX_PROMPT_CHARS;
use crate::widgets::{clean_name, looks_like_html, title_of};

pub const BOT_USERNAME: &str = "widgetcreatormegabot";
pub const LIBRARY_PAGE: i64 = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Start,
    Generate { prompt: String },
    Save { name: String, html: String },
    Library { page: i64 },
    Open { reference: String },
    Delete { id: String },
    /// Usage errors and fixed answers (Telegram HTML).
    Reply(String),
    Ignore,
}

pub const COMMANDS: [(&str, &str); 6] = [
    ("new", "Generate a widget from a prompt"),
    ("save", "Save your own HTML as a widget"),
    ("library", "Your saved widgets"),
    ("open", "Open a widget by id or name"),
    ("delete", "Delete a widget"),
    ("help", "How this bot works"),
];

pub const HELP: &str = "I build small Telegram Mini App widgets from a description and keep them in your library.\n\n\
<b>/new</b> <i>prompt</i> — generate a widget (or just send the prompt as a message)\n\
<b>/save</b> <i>Name</i> + HTML on the next lines — save your own widget (or reply /save to a message with HTML)\n\
<b>/library</b> — your widgets\n\
<b>/open</b> <i>id or name</i> — open a widget\n\
<b>/delete</b> <i>id</i> — delete a widget";

#[derive(Debug, PartialEq, Eq)]
pub struct Command {
    pub cmd: String,
    pub args: String,
}

fn word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// "/cmd", "/cmd args", "/cmd@bot args" (args may span lines). Another bot's command: None.
pub fn parse_command(text: &str, bot_username: &str) -> Option<Command> {
    let rest = text.trim().strip_prefix('/')?;
    let name_len = rest.find(|c: char| !word_char(c)).unwrap_or(rest.len());
    if name_len == 0 || name_len > 32 {
        return None;
    }
    let (name, mut rest) = rest.split_at(name_len);
    if let Some(after) = rest.strip_prefix('@') {
        let n = after.find(|c: char| !word_char(c)).unwrap_or(after.len());
        if !(3..=64).contains(&n) || !after[..n].eq_ignore_ascii_case(bot_username) {
            return None;
        }
        rest = &after[n..];
    }
    if !(rest.is_empty() || rest.starts_with([' ', '\t', '\n', '\r'])) {
        return None;
    }
    Some(Command { cmd: name.to_ascii_lowercase(), args: rest.trim().to_string() })
}

/// `/save Name\n<html>`, `/save <html>` or `/save Name` as a reply to the HTML.
pub fn parse_save(args: &str, reply_text: Option<&str>) -> Action {
    let (mut name, mut html) = ("", "");
    if looks_like_html(args) {
        html = args;
    } else if let Some((n, h)) = args.split_once('\n') {
        (name, html) = (n, h);
    } else {
        name = args;
    }
    if html.trim().is_empty() {
        if let Some(r) = reply_text {
            html = r;
        }
    }
    if html.trim().is_empty() {
        return Action::Reply("Send <code>/save Name</code> with the HTML on the next lines, or reply <code>/save Name</code> to a message that holds the HTML.".into());
    }
    if !looks_like_html(html) {
        return Action::Reply("That does not look like HTML. A widget starts with <code>&lt;!doctype html&gt;</code> or a tag.".into());
    }
    let mut n = clean_name(name);
    if n.is_empty() {
        n = title_of(html).unwrap_or_else(|| "Untitled widget".into());
    }
    Action::Save { name: n, html: html.trim().to_string() }
}

fn prompt(p: &str) -> Action {
    if p.chars().count() > MAX_PROMPT_CHARS {
        return Action::Reply(format!("That prompt is too long: keep it under {MAX_PROMPT_CHARS} characters."));
    }
    Action::Generate { prompt: p.to_string() }
}

pub fn route(text: &str, reply_text: Option<&str>, private_chat: bool, bot_username: &str) -> Action {
    let text = text.trim();
    if text.is_empty() {
        return Action::Ignore;
    }
    let Some(c) = parse_command(text, bot_username) else {
        if text.starts_with('/') {
            return Action::Ignore;
        }
        if looks_like_html(text) {
            return parse_save("", Some(text));
        }
        // Plain text is a prompt only in a private chat: in groups the bot would answer everyone.
        return if private_chat { prompt(text) } else { Action::Ignore };
    };
    match c.cmd.as_str() {
        "start" | "help" => Action::Start,
        "new" if c.args.is_empty() => Action::Reply("Describe the widget after the command, e.g. <code>/new a pomodoro timer with a big start button</code>".into()),
        "new" => prompt(&c.args),
        "save" => parse_save(&c.args, reply_text),
        "library" => {
            let page = if c.args.is_empty() { 1 } else { c.args.parse::<i64>().unwrap_or(1) };
            Action::Library { page: if (1..=1000).contains(&page) { page } else { 1 } }
        }
        "open" if c.args.is_empty() => Action::Reply("Send <code>/open id</code> or <code>/open name</code>. /library lists your widgets.".into()),
        "open" => Action::Open { reference: clean_name(&c.args) },
        "delete" if c.args.is_empty() => Action::Reply("Send <code>/delete id</code>. /library shows the ids.".into()),
        "delete" => Action::Delete { id: c.args.split_whitespace().next().unwrap_or("").to_string() },
        _ if private_chat => Action::Reply("I do not know that command. /help lists what I can do.".into()),
        _ => Action::Ignore,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dm(t: &str) -> Action {
        route(t, None, true, BOT_USERNAME)
    }

    #[test]
    fn commands() {
        assert_eq!(parse_command("/new  a clock ", BOT_USERNAME), Some(Command { cmd: "new".into(), args: "a clock".into() }));
        assert_eq!(parse_command("/NEW@WidgetCreatorMegaBot timer", BOT_USERNAME), Some(Command { cmd: "new".into(), args: "timer".into() }));
        assert_eq!(parse_command("/save Clock\n<p>x</p>", BOT_USERNAME).unwrap().args, "Clock\n<p>x</p>");
        assert_eq!(parse_command("/new@otherbot timer", BOT_USERNAME), None);
        assert_eq!(parse_command("hello", BOT_USERNAME), None);
    }

    #[test]
    fn routing() {
        assert_eq!(dm("a pomodoro timer"), Action::Generate { prompt: "a pomodoro timer".into() });
        assert_eq!(dm("/new a dice roller"), Action::Generate { prompt: "a dice roller".into() });
        assert!(matches!(dm("/new"), Action::Reply(_)));
        assert!(matches!(dm(&"x".repeat(2001)), Action::Reply(_)));
        assert_eq!(dm("/library 2"), Action::Library { page: 2 });
        assert_eq!(dm("/library abc"), Action::Library { page: 1 });
        assert_eq!(dm("/open My Clock"), Action::Open { reference: "My Clock".into() });
        assert_eq!(dm("/delete abc def"), Action::Delete { id: "abc".into() });
        assert_eq!(dm("/start"), Action::Start);
        assert!(matches!(dm("/frobnicate"), Action::Reply(_)));
        assert_eq!(route("a timer", None, false, BOT_USERNAME), Action::Ignore);
        assert_eq!(route("/frobnicate", None, false, BOT_USERNAME), Action::Ignore);
    }

    #[test]
    fn saving() {
        assert_eq!(dm("/save Clock\n<div>12:00</div>"), Action::Save { name: "Clock".into(), html: "<div>12:00</div>".into() });
        let doc = "<!doctype html><html><body>x</body></html>";
        assert_eq!(route("/save Mine", Some(doc), true, BOT_USERNAME), Action::Save { name: "Mine".into(), html: doc.into() });
        let page = "<!doctype html><html><head><title>Dice &amp; Co</title></head><body></body></html>";
        assert_eq!(dm(page), Action::Save { name: "Dice & Co".into(), html: page.into() });
        assert_eq!(parse_save("<p>hi</p>", None), Action::Save { name: "Untitled widget".into(), html: "<p>hi</p>".into() });
        assert!(matches!(parse_save("Name", None), Action::Reply(_)));
        assert!(matches!(parse_save("Name\nnot html at all", None), Action::Reply(_)));
    }
}
