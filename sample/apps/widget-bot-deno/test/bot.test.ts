// Run: node --test test/*.test.ts   (Node >= 22.18 strips the types)   or   deno test
import { test } from "node:test";
import assert from "node:assert/strict";
import { parseCommand, parseSave, route } from "../src/bot.ts";
import { parseUpdate, escapeHtml, openButton, isValidSecretToken } from "../src/telegram.ts";

const dm = (text: string, replyText: string | null = null) => route({ text, replyText, privateChat: true });

test("parseCommand: args, bot suffix, foreign bot", () => {
  assert.deepEqual(parseCommand("/new  a clock "), { cmd: "new", args: "a clock" });
  assert.deepEqual(parseCommand("/NEW@WidgetCreatorMegaBot timer"), { cmd: "new", args: "timer" });
  assert.deepEqual(parseCommand("/save Clock\n<p>x</p>"), { cmd: "save", args: "Clock\n<p>x</p>" });
  assert.equal(parseCommand("/new@otherbot timer"), null);
  assert.equal(parseCommand("hello"), null);
});

test("route: prompts, commands and groups", () => {
  assert.deepEqual(dm("a pomodoro timer"), { kind: "generate", prompt: "a pomodoro timer" });
  assert.deepEqual(dm("/new a dice roller"), { kind: "generate", prompt: "a dice roller" });
  assert.equal(dm("/new").kind, "reply");
  assert.equal(dm("x".repeat(2001)).kind, "reply");
  assert.deepEqual(dm("/library 2"), { kind: "library", page: 2 });
  assert.deepEqual(dm("/library abc"), { kind: "library", page: 1 });
  assert.deepEqual(dm("/open My Clock"), { kind: "open", ref: "My Clock" });
  assert.deepEqual(dm("/delete abc def"), { kind: "delete", id: "abc" });
  assert.deepEqual(dm("/start"), { kind: "start" });
  assert.equal(dm("/frobnicate").kind, "reply");
  assert.deepEqual(route({ text: "a timer", replyText: null, privateChat: false }), { kind: "ignore" });
  assert.deepEqual(route({ text: "/frobnicate", replyText: null, privateChat: false }), { kind: "ignore" });
});

test("save: inline HTML, reply, pasted page, title fallback", () => {
  assert.deepEqual(dm("/save Clock\n<div>12:00</div>"), { kind: "save", name: "Clock", html: "<div>12:00</div>" });
  assert.deepEqual(dm("/save Mine", "<!doctype html><html><body>x</body></html>"), {
    kind: "save",
    name: "Mine",
    html: "<!doctype html><html><body>x</body></html>",
  });
  const page = "<!doctype html><html><head><title>Dice &amp; Co</title></head><body></body></html>";
  assert.deepEqual(dm(page), { kind: "save", name: "Dice & Co", html: page });
  assert.deepEqual(parseSave("<p>hi</p>", null), { kind: "save", name: "Untitled widget", html: "<p>hi</p>" });
  assert.equal(parseSave("Name", null).kind, "reply");
  assert.equal(parseSave("Name\nnot html at all", null).kind, "reply");
});

test("parseUpdate: message, reply_to_message, ignored and malformed updates", () => {
  const u = parseUpdate({
    update_id: 7,
    message: {
      message_id: 3,
      chat: { id: 42, type: "private" },
      from: { id: 42, username: "ann" },
      text: "/save X",
      reply_to_message: { message_id: 2, chat: { id: 42, type: "private" }, text: "<p>a</p>" },
    },
  });
  assert.deepEqual(u, {
    updateId: 7,
    message: { chatId: 42, chatType: "private", messageId: 3, fromId: 42, fromUsername: "ann", text: "/save X", replyText: "<p>a</p>" },
  });
  assert.deepEqual(parseUpdate({ update_id: 8, edited_message: {} }), { updateId: 8, message: null });
  assert.equal(parseUpdate({ update_id: "8" }), null);
  assert.equal(parseUpdate({ update_id: 9, message: { message_id: 1, chat: { id: "x", type: "private" } } }), null);
  assert.equal(parseUpdate(null), null);
});

test("escapeHtml, openButton, secret token", () => {
  assert.equal(escapeHtml(`<b a="1">&</b>`), "&lt;b a=&quot;1&quot;&gt;&amp;&lt;/b&gt;");
  assert.deepEqual(openButton("https://h/w/x", true), { text: "Open", web_app: { url: "https://h/w/x" } });
  assert.deepEqual(openButton("https://h/w/x", false), { text: "Open", url: "https://h/w/x" });
  assert.equal(openButton("http://h/w/x", true), null);
  assert.equal(isValidSecretToken("short"), false);
  assert.equal(isValidSecretToken("a".repeat(16)), true);
  assert.equal(isValidSecretToken("a".repeat(15) + "!"), false);
});
