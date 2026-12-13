// What a message asks for (pure): commands, prompts and pasted HTML become an Action. main.ts
// carries the actions out against std:sql / std:blob / std:queue.

import { MAX_PROMPT_CHARS } from "./openrouter.ts";
import { cleanName, looksLikeHtml, titleOf } from "./widgets.ts";

export const BOT_USERNAME = "widgetcreatormegabot";
export const LIBRARY_PAGE = 10;

export type Action =
  | { kind: "start" }
  | { kind: "generate"; prompt: string }
  | { kind: "save"; name: string; html: string }
  | { kind: "library"; page: number }
  | { kind: "open"; ref: string }
  | { kind: "delete"; id: string }
  | { kind: "reply"; text: string } // usage errors and fixed answers (Telegram HTML)
  | { kind: "ignore" };

export const COMMANDS = [
  { command: "new", description: "Generate a widget from a prompt" },
  { command: "save", description: "Save your own HTML as a widget" },
  { command: "library", description: "Your saved widgets" },
  { command: "open", description: "Open a widget by id or name" },
  { command: "delete", description: "Delete a widget" },
  { command: "help", description: "How this bot works" },
];

export const HELP = [
  "I build small Telegram Mini App widgets from a description and keep them in your library.",
  "",
  "<b>/new</b> <i>prompt</i> — generate a widget (or just send the prompt as a message)",
  "<b>/save</b> <i>Name</i> + HTML on the next lines — save your own widget (or reply /save to a message with HTML)",
  "<b>/library</b> — your widgets",
  "<b>/open</b> <i>id or name</i> — open a widget",
  "<b>/delete</b> <i>id</i> — delete a widget",
].join("\n");

export interface Command {
  cmd: string;
  args: string;
}

// "/cmd", "/cmd args", "/cmd@bot args" (args may span lines). A command addressed to another bot
// is not ours: null.
export function parseCommand(text: string, botUsername = BOT_USERNAME): Command | null {
  const m = /^\/([A-Za-z0-9_]{1,32})(?:@([A-Za-z0-9_]{3,64}))?(?:[ \t]+|\r?\n|$)([\s\S]*)$/.exec(text.trim());
  if (!m) return null;
  if (m[2] && m[2].toLowerCase() !== botUsername.toLowerCase()) return null;
  return { cmd: m[1].toLowerCase(), args: m[3].trim() };
}

export interface MessageIn {
  text: string;
  replyText: string | null;
  privateChat: boolean;
}

// `/save Name\n<html>`, `/save <html>` or `/save Name` as a reply to the HTML.
export function parseSave(args: string, replyText: string | null): Action {
  const nl = args.indexOf("\n");
  let name = "";
  let html = "";
  if (looksLikeHtml(args)) html = args;
  else if (nl >= 0) {
    name = args.slice(0, nl);
    html = args.slice(nl + 1);
  } else name = args;
  if (!html.trim() && replyText) html = replyText;
  if (!html.trim()) {
    return { kind: "reply", text: "Send <code>/save Name</code> with the HTML on the next lines, or reply <code>/save Name</code> to a message that holds the HTML." };
  }
  if (!looksLikeHtml(html)) return { kind: "reply", text: "That does not look like HTML. A widget starts with <code>&lt;!doctype html&gt;</code> or a tag." };
  return { kind: "save", name: cleanName(name) || titleOf(html) || "Untitled widget", html: html.trim() };
}

export function route(m: MessageIn, botUsername = BOT_USERNAME): Action {
  const text = m.text.trim();
  if (!text) return { kind: "ignore" };
  const c = parseCommand(text, botUsername);
  if (!c) {
    if (text.startsWith("/")) return { kind: "ignore" }; // another bot's command
    if (looksLikeHtml(text)) return parseSave("", text);
    // Plain text is a prompt only in a private chat: in groups the bot would answer everyone.
    return m.privateChat ? prompt(text) : { kind: "ignore" };
  }
  switch (c.cmd) {
    case "start":
    case "help":
      return { kind: "start" };
    case "new":
      return c.args ? prompt(c.args) : { kind: "reply", text: "Describe the widget after the command, e.g. <code>/new a pomodoro timer with a big start button</code>" };
    case "save":
      return parseSave(c.args, m.replyText);
    case "library": {
      const page = Number(c.args || "1");
      return { kind: "library", page: Number.isInteger(page) && page >= 1 && page <= 1000 ? page : 1 };
    }
    case "open":
      return c.args ? { kind: "open", ref: cleanName(c.args) } : { kind: "reply", text: "Send <code>/open id</code> or <code>/open name</code>. /library lists your widgets." };
    case "delete":
      return c.args ? { kind: "delete", id: c.args.split(/\s+/)[0] } : { kind: "reply", text: "Send <code>/delete id</code>. /library shows the ids." };
    default:
      return m.privateChat ? { kind: "reply", text: "I do not know that command. /help lists what I can do." } : { kind: "ignore" };
  }
}

function prompt(p: string): Action {
  if (p.length > MAX_PROMPT_CHARS) return { kind: "reply", text: `That prompt is too long: keep it under ${MAX_PROMPT_CHARS} characters.` };
  return { kind: "generate", prompt: p };
}
