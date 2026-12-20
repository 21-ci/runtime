// Test double for the Telegram Bot API and OpenRouter, used by smoke.sh (both bot versions).
// Plain Node (>= 18), no dependencies. Run it on a host the runtime node can reach over a public
// address (the node's egress guard refuses loopback and private addresses):
//
//   STUB_PORT=18990 node stub-server.mjs
//
// Telegram:   POST /tg/bot<token>/<method>   records {method, params}; the token is never stored
// OpenRouter: POST /or/chat/completions        scripted by a keyword in the last user message:
//               MOCK_OK      200 with a fenced HTML document
//               MOCK_402     402 openrouter_credits until POST /topup        MOCK_429  429 Retry-After: 1
//               MOCK_200ERR  200 with {error}               anything else: 401 (like a bad key)
// Inspect:    GET /calls?chat_id=<id>          recorded Bot API calls, newest first
//             GET /or-count                    number of OpenRouter requests so far
//             POST /topup[?on=0]                     MOCK_402 prompts succeed (credit bought); ?on=0 undoes it
import { createServer } from "node:http";

const calls = [];
let orCount = 0;
let credit = false;
let nextMessageId = 1000;

const send = (res, status, body, headers = {}) => {
  res.writeHead(status, { "content-type": "application/json", ...headers });
  res.end(JSON.stringify(body));
};

const readBody = (req) =>
  new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });

const HTML = "<!doctype html><html><head><title>Mock clock</title></head><body><h1>Mock clock</h1></body></html>";

function openRouter(res, body) {
  orCount++;
  let prompt = "";
  try {
    const msgs = JSON.parse(body).messages ?? [];
    prompt = String(msgs[msgs.length - 1]?.content ?? "");
  } catch { /* fallthrough: 401 */ }
  if (prompt.includes("MOCK_OK") || (credit && prompt.includes("MOCK_402"))) {
    return send(res, 200, {
      id: "gen-1", model: "mock/model",
      choices: [{ finish_reason: "stop", message: { role: "assistant", content: "Here you go:\n```html\n" + HTML + "\n```" } }],
      usage: { prompt_tokens: 10, completion_tokens: 20 },
    });
  }
  if (prompt.includes("MOCK_402") && !credit) {
    return send(res, 402, { error: { code: 402, message: "Insufficient credits", metadata: { limit_source: "openrouter_credits" } } });
  }
  if (prompt.includes("MOCK_429")) return send(res, 429, { error: { code: 429, message: "Rate limited" } }, { "retry-after": "1" });
  if (prompt.includes("MOCK_200ERR")) return send(res, 200, { error: { code: 502, message: "provider failed" } });
  return send(res, 401, { error: { code: 401, message: "No auth credentials found" } });
}

createServer(async (req, res) => {
  const url = new URL(req.url, "http://stub");
  const body = req.method === "POST" ? await readBody(req) : "";
  const tg = /^\/tg\/bot[^/]+\/([A-Za-z]+)$/.exec(url.pathname);
  if (tg && req.method === "POST") {
    let params = {};
    try { params = JSON.parse(body || "{}"); } catch { /* recorded as {} */ }
    calls.unshift({ at: Date.now(), method: tg[1], params });
    calls.length = Math.min(calls.length, 500);
    const result = tg[1] === "sendMessage"
      ? { message_id: nextMessageId++, date: 0, chat: { id: params.chat_id, type: "private" } }
      : tg[1] === "getMe" ? { id: 1, is_bot: true, first_name: "Stub", username: "widgetcreatormegabot" } : true;
    return send(res, 200, { ok: true, result });
  }
  if (url.pathname === "/or/chat/completions" && req.method === "POST") return openRouter(res, body);
  if (url.pathname === "/calls") {
    const chat = url.searchParams.get("chat_id");
    return send(res, 200, { calls: calls.filter((c) => chat === null || String(c.params.chat_id) === chat) });
  }
  if (url.pathname === "/or-count") return send(res, 200, { count: orCount });
  if (url.pathname === "/topup" && req.method === "POST") {
    credit = url.searchParams.get("on") !== "0";
    return send(res, 200, { ok: true });
  }
  send(res, 404, { error: "not found" });
}).listen(Number(process.env.STUB_PORT ?? 18990), "0.0.0.0");
