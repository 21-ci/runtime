// Run: node --test test/*.test.ts
import { test } from "node:test";
import assert from "node:assert/strict";
import { classifyResponse, generate, isRetryable, MANUAL_HINT, opensBreaker, userMessage } from "../src/openrouter.ts";
import { extractHtml, isWidgetId, looksLikeHtml, MAX_WIDGET_BYTES, newWidgetId, titleOf, widgetHeaders } from "../src/widgets.ts";

const ok = (content: string, finish = "stop") =>
  JSON.stringify({ model: "m/x", choices: [{ message: { content }, finish_reason: finish }], usage: { prompt_tokens: 5, completion_tokens: 9 } });
const errBody = (code: number, message: string, metadata?: unknown) => JSON.stringify({ error: { code, message, metadata } });

test("extractHtml: fences, prose, fragments, missing </html>, size cap", () => {
  const r = extractHtml("Sure!\n```html\n<!DOCTYPE html><html><head></head><body>hi</body></html>\n```\nEnjoy");
  assert.ok(r.ok);
  assert.match(r.html, /^<!DOCTYPE html><html><head><meta name="viewport"[^>]*><script src="https:\/\/telegram.org\/js\/telegram-web-app.js"><\/script><\/head><body>hi<\/body><\/html>$/);
  const cut = extractHtml("<html><body><p>a");
  assert.ok(cut.ok && cut.html.endsWith("<p>a"));
  const frag = extractHtml("<div>x</div>");
  assert.ok(frag.ok && frag.html.includes("<body>\n<div>x</div>\n</body>"));
  assert.deepEqual(extractHtml("no markup here"), { ok: false, reason: "no_html" });
  assert.deepEqual(extractHtml(`<html><body>${"x".repeat(MAX_WIDGET_BYTES)}</body></html>`), { ok: false, reason: "too_large" });
  const own = '<html><head><meta name="viewport" content="x"><script src="https://telegram.org/js/telegram-web-app.js"></script></head></html>';
  assert.deepEqual(extractHtml(own), { ok: true, html: own });
});

test("widget helpers: title, html sniffing, ids, CSP", () => {
  assert.equal(titleOf("<title>\n A  &lt;b&gt; </title>"), "A <b>");
  assert.equal(titleOf("<p>none</p>"), null);
  assert.equal(looksLikeHtml("  <div>"), true);
  assert.equal(looksLikeHtml("I like <b>"), false);
  assert.ok(isWidgetId(newWidgetId()));
  assert.notEqual(newWidgetId(), newWidgetId());
  const h = widgetHeaders();
  assert.match(h["content-security-policy"], /^sandbox allow-scripts allow-forms allow-popups; default-src 'none';.*connect-src 'none';/);
  assert.equal(h["x-content-type-options"], "nosniff");
});

test("classify: success carries html, model and usage", () => {
  const r = classifyResponse(200, ok("<html><body>x</body></html>"));
  assert.ok(r.ok);
  assert.equal(r.model, "m/x");
  assert.equal(r.tokensIn, 5);
  assert.equal(r.tokensOut, 9);
});

test("classify: the OpenRouter failure matrix", () => {
  const kind = (s: number, b: string, ra: string | null = null) => {
    const r = classifyResponse(s, b, ra);
    assert.equal(r.ok, false);
    return r.ok ? null : r.error;
  };
  assert.equal(kind(402, errBody(402, "Insufficient credits"))?.kind, "credits");
  assert.equal(kind(402, errBody(402, "cap", { limit_source: "openrouter_key_limit" }))?.kind, "key_limit");
  assert.deepEqual(
    [kind(402, errBody(402, "busy", { limit_source: "openrouter_in_flight_budget" }), "7")?.kind, kind(402, errBody(402, "busy", { limit_source: "openrouter_in_flight_budget" }), "7")?.retryAfter],
    ["in_flight", 7],
  );
  assert.equal(kind(401, errBody(401, "No auth credentials found"))?.kind, "auth");
  assert.equal(kind(403, errBody(403, "moderation"))?.kind, "auth");
  const rl = kind(429, errBody(429, "slow"), "3");
  assert.deepEqual([rl?.kind, rl?.retryAfter], ["rate_limited", 3]);
  assert.equal(kind(400, errBody(400, "bad"))?.kind, "bad_request");
  assert.equal(kind(503, "<html>gateway</html>")?.kind, "unavailable");
  assert.equal(kind(200, errBody(502, "provider died"))?.kind, "provider");
  assert.equal(kind(200, JSON.stringify({ choices: [{ error: { message: "x" } }] }))?.kind, "provider");
  assert.equal(kind(200, ok("I cannot help with that."))?.kind, "no_html");
  assert.equal(kind(200, ok("<html><body>half", "length"))?.kind, "truncated");
});

test("generate: never throws; no key, network error and 401 are results", async () => {
  assert.equal((await generate({ apiKey: undefined, model: "m", prompt: "p" })).ok, false);
  const down = await generate({ apiKey: "k", model: "m", prompt: "p", fetchFn: () => Promise.reject(new TypeError("fetch failed")) });
  assert.deepEqual(down.ok ? null : down.error.kind, "network");
  let seen: { url: string; auth: string | null; body: { model: string } } | null = null;
  const r = await generate({
    apiKey: "sk-test",
    baseUrl: "https://or.example/api/v1/",
    model: "m/y",
    prompt: "a clock",
    fetchFn: (url, init) => {
      seen = { url: String(url), auth: new Headers(init?.headers).get("authorization"), body: JSON.parse(String(init?.body)) };
      return Promise.resolve(new Response(errBody(401, "No cookie auth credentials found"), { status: 401 }));
    },
  });
  assert.deepEqual(seen && [seen.url, seen.auth, seen.body.model], ["https://or.example/api/v1/chat/completions", "Bearer sk-test", "m/y"]);
  assert.equal(r.ok ? null : r.error.kind, "auth");
});

test("failure policy and messages point at the manual path", () => {
  assert.deepEqual(["rate_limited", "unavailable", "network", "in_flight"].map((k) => isRetryable(k as never)), [true, true, true, true]);
  assert.equal(isRetryable("credits"), false);
  assert.deepEqual(["credits", "key_limit", "auth"].map((k) => opensBreaker(k as never)), [true, true, true]);
  assert.equal(opensBreaker("bad_request"), false);
  for (const k of ["not_configured", "credits", "auth", "rate_limited", "bad_request", "provider", "no_html", "too_large"] as const) {
    assert.ok(userMessage(k).endsWith(MANUAL_HINT), k);
  }
  assert.ok(MANUAL_HINT.includes("/save") && MANUAL_HINT.includes("/library"));
});
