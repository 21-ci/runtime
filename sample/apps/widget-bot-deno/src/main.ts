// @widgetcreatormegabot: AI-generated Telegram Mini App widgets, kept in a per-user library.
// Webhook mode, Deno guest. Design: temp-review/tg-bot-design.md (runtime repo).
//
//   POST /webhook        Telegram updates (X-Telegram-Bot-Api-Secret-Token checked)
//   GET  /w/<id>         a widget page (capability URL, sandboxed by CSP)
//   POST /setup          admin: getMe + setWebhook(PUBLIC_URL/webhook, secret) + setMyCommands
//   GET  /status         admin: counters, AI breaker state, getWebhookInfo
//   POST /admin/resume   admin: clear the AI breaker and re-queue the prompts it held
//   GET  /               public health (which settings are present, never their values)
//   queue                {job: "<id>"}: one generation (OpenRouter is never called inside /webhook)
//
// The AI is optional: when OpenRouter refuses (no credit 402, bad key 401, …) the user gets a polite
// message, and /save, /library, /open and /delete keep working because they never touch it.

import { sql } from "std:sql";
import { kv } from "std:kv";
import { blob } from "std:blob";
import { enqueue } from "std:queue";
import { secrets } from "std:secrets";
import { error, errorText, json, readJson, requireAdmin, safeEqual } from "./http.ts";
import { type Action, BOT_USERNAME, COMMANDS, HELP, LIBRARY_PAGE, route } from "./bot.ts";
import { DEFAULT_BASE_URL, DEFAULT_MODEL, generate, isRetryable, opensBreaker, userMessage } from "./openrouter.ts";
import {
  BotApi,
  escapeHtml,
  type IncomingMessage,
  type InlineButton,
  isValidSecretToken,
  openButton,
  parseUpdate,
  TelegramError,
} from "./telegram.ts";
import { byteLength, extractHtml, isWidgetId, newWidgetId, sha256Hex, titleOf, widgetHeaders } from "./widgets.ts";

interface Ctx {
  taskId: string;
  service: { id: string; slug: string; version: number };
  trigger: string;
  deadline: number;
}
interface QueueMessage {
  id: string;
  body: unknown;
  attempt: number;
  ack(): void;
  retry(o?: { delaySeconds?: number }): void;
}
interface SqlResult {
  columns: string[];
  rows: unknown[][];
  rowsAffected: number;
}

const DEFAULT_SLUG = "widget-bot";
const MAX_UPDATE_BYTES = 256 * 1024;
const DAY_MS = 86_400_000;
const BREAKER_KEY = "or/credit_state";
const BREAKER_SECONDS = 15 * 60;
const PER_MINUTE = 5;
const MAX_AI_ATTEMPTS = 3;
const MAX_WIDGETS_PER_USER = 500;

// ---------------------------------------------------------------------------------- config

function env(name: string): string | undefined {
  const v = Deno.env.get(name);
  return v === undefined || v === "" ? undefined : v;
}

interface Config {
  botToken?: string;
  webhookSecret?: string;
  adminToken?: string;
  openRouterKey?: string;
  publicUrl?: string;
  telegramBase?: string;
  openRouterBase: string;
  model: string;
  botUsername: string;
  dailyLimit: number;
  adminChatId: number | null;
}

function config(): Config {
  const daily = Number(env("DAILY_GEN_LIMIT") ?? "20");
  const adminChat = Number(env("ADMIN_CHAT_ID") ?? "");
  return {
    botToken: secrets.get("TELEGRAM_BOT_TOKEN") ?? undefined,
    webhookSecret: secrets.get("TELEGRAM_WEBHOOK_SECRET") ?? undefined,
    adminToken: secrets.get("ADMIN_TOKEN") ?? undefined,
    openRouterKey: secrets.get("OPENROUTER_API_KEY") ?? undefined,
    publicUrl: env("PUBLIC_URL")?.replace(/\/+$/, ""),
    telegramBase: env("TELEGRAM_API_BASE"),
    openRouterBase: env("OPENROUTER_BASE_URL") ?? DEFAULT_BASE_URL,
    model: env("OPENROUTER_MODEL") ?? DEFAULT_MODEL,
    botUsername: env("BOT_USERNAME") ?? BOT_USERNAME,
    dailyLimit: Number.isInteger(daily) && daily > 0 ? daily : 20,
    adminChatId: Number.isSafeInteger(adminChat) && adminChat !== 0 ? adminChat : null,
  };
}

const botFor = (cfg: Config) => new BotApi({ token: cfg.botToken ?? "", base: cfg.telegramBase });
const selfSlug = (ctx: Ctx) => ctx.service.slug || env("SELF_SLUG") || DEFAULT_SLUG;
const widgetUrl = (cfg: Config, id: string) => (cfg.publicUrl ? `${cfg.publicUrl}/w/${id}` : `/w/${id}`);

// ---------------------------------------------------------------------------------- SQL

function objects(r: SqlResult): Record<string, unknown>[] {
  return r.rows.map((row) => Object.fromEntries(r.columns.map((c, i) => [c, row[i]])));
}

async function one(text: string, args: unknown[] = []): Promise<Record<string, unknown> | null> {
  return objects(await sql.execute(text, args) as SqlResult)[0] ?? null;
}

// Read first; only a database without the schema pays for the write batch. The index created
// last proves the whole batch committed.
let schemaReady = false;
async function ensureSchema() {
  if (schemaReady) return;
  const found = await sql.execute("SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'jobs_status'") as SqlResult;
  if (found.rows.length === 0) {
    await sql.batch([
      `CREATE TABLE IF NOT EXISTS users (
         tg_id INTEGER PRIMARY KEY, username TEXT, created_at INTEGER NOT NULL, banned INTEGER NOT NULL DEFAULT 0)`,
      `CREATE TABLE IF NOT EXISTS widgets (
         id TEXT PRIMARY KEY, owner_id INTEGER NOT NULL, name TEXT NOT NULL, prompt TEXT NOT NULL,
         cur_version INTEGER NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, deleted_at INTEGER)`,
      `CREATE INDEX IF NOT EXISTS widgets_owner ON widgets (owner_id, deleted_at, updated_at DESC)`,
      `CREATE TABLE IF NOT EXISTS widget_versions (
         widget_id TEXT NOT NULL, version INTEGER NOT NULL, blob_key TEXT NOT NULL, bytes INTEGER NOT NULL,
         sha256 TEXT NOT NULL, model TEXT, tokens_in INTEGER, tokens_out INTEGER, created_at INTEGER NOT NULL,
         PRIMARY KEY (widget_id, version))`,
      `CREATE TABLE IF NOT EXISTS jobs (
         id TEXT PRIMARY KEY, owner_id INTEGER NOT NULL, chat_id INTEGER NOT NULL, private INTEGER NOT NULL,
         widget_id TEXT, kind TEXT NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, error_code TEXT,
         attempts INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, finished_at INTEGER)`,
      `CREATE TABLE IF NOT EXISTS updates (update_id INTEGER PRIMARY KEY, received_at INTEGER NOT NULL)`,
      `CREATE INDEX IF NOT EXISTS jobs_status ON jobs (status, created_at)`,
    ], "write");
  }
  schemaReady = true;
}

// ---------------------------------------------------------------------------------- library

interface Widget {
  id: string;
  name: string;
  updated_at: number;
}

// Writes the HTML to blob first, then the rows: a crash in between leaves an orphan blob, never a
// row pointing at nothing. `id` is fixed by the caller so a retried job reuses it.
async function saveWidget(o: {
  id: string;
  ownerId: number;
  name: string;
  prompt: string;
  html: string;
  model?: string | null;
  tokensIn?: number | null;
  tokensOut?: number | null;
}): Promise<void> {
  const now = Date.now();
  const key = `w/${o.id}/1.html`;
  await blob.put(key, o.html, { contentType: "text/html; charset=utf-8" });
  await sql.batch([
    { sql: "INSERT OR IGNORE INTO users (tg_id, created_at) VALUES (?, ?)", args: [o.ownerId, now] },
    {
      sql: `INSERT OR IGNORE INTO widgets (id, owner_id, name, prompt, cur_version, created_at, updated_at)
            VALUES (?, ?, ?, ?, 1, ?, ?)`,
      args: [o.id, o.ownerId, o.name, o.prompt, now, now],
    },
    {
      sql: `INSERT OR IGNORE INTO widget_versions (widget_id, version, blob_key, bytes, sha256, model, tokens_in, tokens_out, created_at)
            VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?)`,
      args: [o.id, key, byteLength(o.html), await sha256Hex(o.html), o.model ?? null, o.tokensIn ?? null, o.tokensOut ?? null, now],
    },
  ], "write");
}

async function widgetCount(ownerId: number): Promise<number> {
  return Number((await one("SELECT COUNT(*) AS n FROM widgets WHERE owner_id = ? AND deleted_at IS NULL", [ownerId]))?.n ?? 0);
}

// Telegram HTML card + the Open button for one widget.
function card(cfg: Config, w: { id: string; name: string }, privateChat: boolean, lead: string) {
  const url = widgetUrl(cfg, w.id);
  const button = openButton(url, privateChat);
  const text = [
    lead,
    `<b>${escapeHtml(w.name)}</b>`,
    `ID: <code>${w.id}</code>`,
    url.startsWith("http") ? `Link: ${escapeHtml(url)}` : "",
  ].filter(Boolean).join("\n");
  return { text, markup: { inline_keyboard: button ? [[button]] : [] } };
}

async function findWidget(ownerId: number, ref: string): Promise<Widget | null> {
  const cols = "id, name, updated_at";
  const live = "owner_id = ? AND deleted_at IS NULL";
  const row = isWidgetId(ref) ? await one(`SELECT ${cols} FROM widgets WHERE ${live} AND id = ?`, [ownerId, ref]) : null;
  return (row ?? await one(
    `SELECT ${cols} FROM widgets WHERE ${live} AND name = ? COLLATE NOCASE ORDER BY updated_at DESC LIMIT 1`,
    [ownerId, ref],
  )) as Widget | null;
}

// ---------------------------------------------------------------------------------- webhook

async function handleWebhook(req: Request, cfg: Config, ctx: Ctx): Promise<Response> {
  if (!isValidSecretToken(cfg.webhookSecret) || !cfg.botToken) return error(503, "not_configured", "the bot is not configured");
  const given = req.headers.get("x-telegram-bot-api-secret-token") ?? "";
  if (!(await safeEqual(given, cfg.webhookSecret))) return error(401, "unauthorized", "bad secret token");

  const body = await readJson(req, MAX_UPDATE_BYTES);
  if (!body.ok) return body.response;
  const update = parseUpdate(body.value);
  if (!update) return error(400, "invalid_update", "not a Telegram update");

  await ensureSchema();
  const now = Date.now();
  // Telegram re-delivers an update until it gets a 2xx: claim the id; a repeat is answered 200.
  const claim = await sql.execute("INSERT OR IGNORE INTO updates (update_id, received_at) VALUES (?, ?)", [update.updateId, now]) as SqlResult;
  if (claim.rowsAffected === 0) return json({ ok: true, duplicate: true });

  try {
    const m = update.message;
    if (m?.text != null && m.fromId !== null) {
      const action = route({ text: m.text, replyText: m.replyText, privateChat: m.chatType === "private" }, cfg.botUsername);
      await perform(action, m as IncomingMessage & { fromId: number }, update.updateId, cfg, ctx);
    }
    if (update.updateId % 100 === 0) await sql.execute("DELETE FROM updates WHERE received_at < ?", [now - 3 * DAY_MS]);
  } catch (e) {
    // Release the claim and answer 5xx so Telegram retries; every effect is keyed by the update id.
    console.error(`update ${update.updateId} failed:`, errorText(e));
    await sql.execute("DELETE FROM updates WHERE update_id = ?", [update.updateId]).catch(() => {});
    return error(500, "temporary_failure", "try again later");
  }
  return json({ ok: true });
}

// A chat that cannot be reached (blocked bot, deleted chat) is not worth a retry.
async function reply(cfg: Config, chatId: number, text: string, buttons: InlineButton[][] = []): Promise<number | null> {
  try {
    const r = await botFor(cfg).sendMessage(chatId, text, { inline_keyboard: buttons });
    return typeof r?.message_id === "number" ? r.message_id : null;
  } catch (e) {
    if (e instanceof TelegramError && e.permanent) {
      console.warn(`chat ${chatId} unreachable: ${e.message}`);
      return null;
    }
    throw e;
  }
}

async function perform(a: Action, m: IncomingMessage & { fromId: number }, updateId: number, cfg: Config, ctx: Ctx) {
  const privateChat = m.chatType === "private";
  switch (a.kind) {
    case "ignore":
      return;
    case "reply":
      await reply(cfg, m.chatId, a.text);
      return;
    case "start":
      await sql.execute("INSERT OR IGNORE INTO users (tg_id, username, created_at) VALUES (?, ?, ?)", [m.fromId, m.fromUsername, Date.now()]);
      await reply(cfg, m.chatId, HELP);
      return;
    case "save": {
      if (await widgetCount(m.fromId) >= MAX_WIDGETS_PER_USER) {
        await reply(cfg, m.chatId, `Your library is full (${MAX_WIDGETS_PER_USER} widgets). Delete some with /delete first.`);
        return;
      }
      // The id comes from the update, so a retried update saves the same widget once.
      const id = (await sha256Hex(`save:${updateId}`)).slice(0, 22);
      const doc = extractHtml(a.html);
      if (!doc.ok) {
        await reply(cfg, m.chatId, doc.reason === "too_large" ? "That page is too big (256 KB at most)." : "I could not find an HTML page in that message.");
        return;
      }
      await saveWidget({ id, ownerId: m.fromId, name: a.name, prompt: "(saved by hand)", html: doc.html });
      const c = card(cfg, { id, name: a.name }, privateChat, "Saved to your library:");
      await reply(cfg, m.chatId, c.text, c.markup.inline_keyboard);
      return;
    }
    case "library": {
      const offset = (a.page - 1) * LIBRARY_PAGE;
      const rows = objects(await sql.execute(
        `SELECT id, name, updated_at FROM widgets WHERE owner_id = ? AND deleted_at IS NULL
         ORDER BY updated_at DESC LIMIT ? OFFSET ?`,
        [m.fromId, LIBRARY_PAGE + 1, offset],
      ) as SqlResult) as unknown as Widget[];
      if (rows.length === 0) {
        await reply(cfg, m.chatId, a.page === 1 ? "Your library is empty. Send /new with a prompt, or /save with your own HTML." : "No more widgets.");
        return;
      }
      const shown = rows.slice(0, LIBRARY_PAGE);
      const lines = shown.map((w, i) => `${offset + i + 1}. <b>${escapeHtml(w.name)}</b> — <code>${w.id}</code>`);
      if (rows.length > LIBRARY_PAGE) lines.push(`\nMore: /library ${a.page + 1}`);
      const buttons = shown.map((w) => openButton(widgetUrl(cfg, w.id), privateChat, w.name)).filter((b) => b !== null).map((b) => [b!]);
      await reply(cfg, m.chatId, `Your widgets:\n${lines.join("\n")}\n\n/open <i>id</i> to open one, /delete <i>id</i> to remove it.`, buttons);
      return;
    }
    case "open": {
      const w = await findWidget(m.fromId, a.ref);
      if (!w) {
        await reply(cfg, m.chatId, `No widget <b>${escapeHtml(a.ref)}</b> in your library. /library lists them.`);
        return;
      }
      const c = card(cfg, w, privateChat, "Here it is:");
      await reply(cfg, m.chatId, c.text, c.markup.inline_keyboard);
      return;
    }
    case "delete": {
      if (!isWidgetId(a.id)) {
        await reply(cfg, m.chatId, "That is not a widget id. /library shows the ids.");
        return;
      }
      const r = await sql.execute(
        "UPDATE widgets SET deleted_at = ? WHERE id = ? AND owner_id = ? AND deleted_at IS NULL",
        [Date.now(), a.id, m.fromId],
      ) as SqlResult;
      if (r.rowsAffected) {
        const keys = objects(await sql.execute("SELECT blob_key FROM widget_versions WHERE widget_id = ?", [a.id]) as SqlResult);
        for (const k of keys) await blob.delete(String(k.blob_key));
      }
      await reply(cfg, m.chatId, r.rowsAffected ? "Deleted." : "No such widget in your library.");
      return;
    }
    case "generate":
      await startGeneration(a.prompt, m, updateId, cfg, ctx);
      return;
  }
}

interface Breaker {
  blockedUntil: number;
  reason: string;
}

async function startGeneration(prompt: string, m: IncomingMessage & { fromId: number }, updateId: number, cfg: Config, ctx: Ctx) {
  if (!cfg.openRouterKey) {
    await reply(cfg, m.chatId, userMessage("not_configured"));
    return;
  }
  const now = Date.now();
  const minute = await kv.incr(`rl/${m.fromId}/${Math.floor(now / 60_000)}`, 1, { ttlSeconds: 120 });
  const today = await kv.incr(`day/${m.fromId}/${new Date(now).toISOString().slice(0, 10)}`, 1, { ttlSeconds: 2 * 86400 });
  if (minute > PER_MINUTE) {
    await reply(cfg, m.chatId, "Slow down a little: at most 5 widgets a minute.");
    return;
  }
  if (today > cfg.dailyLimit) {
    await reply(cfg, m.chatId, `That is ${cfg.dailyLimit} widgets today, the daily limit. /library still works.`);
    return;
  }

  const jobId = `j${updateId}`;
  const breaker = await kv.get<Breaker>(BREAKER_KEY);
  const paused = breaker !== null && breaker.blockedUntil > now;
  await sql.execute(
    `INSERT OR IGNORE INTO jobs (id, owner_id, chat_id, private, kind, prompt, status, created_at)
     VALUES (?, ?, ?, ?, 'new', ?, ?, ?)`,
    [jobId, m.fromId, m.chatId, m.chatType === "private" ? 1 : 0, prompt, paused ? "waiting_credit" : "queued", now],
  );
  if (paused) {
    // No OpenRouter call while the breaker is open: the prompt waits for /admin/resume.
    await reply(cfg, m.chatId, `${userMessage(breaker!.reason === "auth" ? "auth" : "credits")}\n\nYour prompt is kept and will run when generation resumes.`);
    return;
  }
  await enqueue(selfSlug(ctx), { job: jobId }, { dedupId: `job:${jobId}` });
  await reply(cfg, m.chatId, "Generating your widget… this can take a minute.");
}

// ---------------------------------------------------------------------------------- queue

async function runJob(msg: QueueMessage, cfg: Config) {
  const b = msg.body;
  const jobId = typeof b === "object" && b !== null && "job" in b && typeof b.job === "string" ? b.job : null;
  const job = jobId ? await one("SELECT * FROM jobs WHERE id = ?", [jobId]) : null;
  if (!job || (job.status !== "queued" && job.status !== "running")) return msg.ack(); // done, failed, unknown
  const chatId = Number(job.chat_id);
  const ownerId = Number(job.owner_id);
  const attempts = Number(job.attempts) + 1;
  await sql.execute("UPDATE jobs SET status = 'running', attempts = ? WHERE id = ?", [attempts, jobId]);

  const breaker = await kv.get<Breaker>(BREAKER_KEY);
  if (breaker && breaker.blockedUntil > Date.now()) {
    await sql.execute("UPDATE jobs SET status = 'waiting_credit' WHERE id = ?", [jobId]);
    await reply(cfg, chatId, `${userMessage("credits")}\n\nYour prompt is kept and will run when generation resumes.`);
    return msg.ack();
  }

  const prompt = String(job.prompt);
  const r = await generate({ apiKey: cfg.openRouterKey, baseUrl: cfg.openRouterBase, model: cfg.model, prompt, referer: cfg.publicUrl });
  if (r.ok) {
    // Deterministic id per job: a redelivered message finds the widget it already saved.
    const id = (await sha256Hex(`job:${jobId}`)).slice(0, 22);
    const name = titleOf(r.html) ?? (prompt.length > 40 ? `${prompt.slice(0, 39)}…` : prompt);
    await saveWidget({ id, ownerId, name, prompt, html: r.html, model: r.model, tokensIn: r.tokensIn, tokensOut: r.tokensOut });
    await sql.execute("UPDATE jobs SET status = 'done', widget_id = ?, finished_at = ? WHERE id = ?", [id, Date.now(), jobId]);
    const c = card(cfg, { id, name }, Number(job.private) === 1, "Your widget is ready and saved to /library:");
    await reply(cfg, chatId, c.text, c.markup.inline_keyboard);
    return msg.ack();
  }

  const e = r.error;
  console.warn(`job ${jobId}: openrouter ${e.kind} (${e.status ?? "-"}): ${e.message}`);
  if (isRetryable(e.kind) && attempts < MAX_AI_ATTEMPTS) {
    await sql.execute("UPDATE jobs SET status = 'queued', error_code = ? WHERE id = ?", [e.kind, jobId]);
    return msg.retry(e.retryAfter !== null ? { delaySeconds: Math.max(1, e.retryAfter) } : undefined);
  }
  const waiting = opensBreaker(e.kind);
  if (waiting) {
    await kv.set(BREAKER_KEY, { blockedUntil: Date.now() + BREAKER_SECONDS * 1000, reason: e.kind } satisfies Breaker, { ttlSeconds: BREAKER_SECONDS });
    await alertAdmin(cfg, e.kind);
  }
  await sql.execute(
    "UPDATE jobs SET status = ?, error_code = ?, finished_at = ? WHERE id = ?",
    [waiting ? "waiting_credit" : "failed", e.kind, Date.now(), jobId],
  );
  const kept = waiting ? "\n\nYour prompt is kept and will run when generation resumes." : "";
  await reply(cfg, chatId, `${userMessage(e.kind)}${kept}`);
  msg.ack();
}

// Once per 6 h: tell the admin chat (ADMIN_CHAT_ID) that OpenRouter refuses the bot.
async function alertAdmin(cfg: Config, kind: string) {
  if (cfg.adminChatId === null) return;
  if ((await kv.incr(`alert/${kind}`, 1, { ttlSeconds: 6 * 3600 })) !== 1) return;
  await reply(cfg, cfg.adminChatId, `@widgetcreatormegabot: OpenRouter refused a generation (<code>${kind}</code>). Generation is paused; POST /admin/resume after fixing it.`)
    .catch((e) => console.warn("admin alert:", errorText(e)));
}

// ---------------------------------------------------------------------------------- admin

async function handleSetup(req: Request, cfg: Config): Promise<Response> {
  if (!cfg.botToken) return error(503, "not_configured", "set the TELEGRAM_BOT_TOKEN secret");
  if (!isValidSecretToken(cfg.webhookSecret)) return error(503, "not_configured", "set TELEGRAM_WEBHOOK_SECRET: 16-256 characters of A-Z a-z 0-9 _ -");
  const body = await readJson(req, 4096, true);
  if (!body.ok) return body.response;
  const opts = (body.value ?? {}) as Record<string, unknown>;
  const url = typeof opts.url === "string" ? opts.url : cfg.publicUrl ? `${cfg.publicUrl}/webhook` : null;
  if (!url || !url.startsWith("https://") || url.length > 512) return error(400, "invalid_url", "Telegram needs an https:// webhook URL: set PUBLIC_URL or send {\"url\": …}");
  const bot = botFor(cfg);
  try {
    const me = await bot.call<{ username?: string }>("getMe");
    await bot.call("setWebhook", {
      url,
      secret_token: cfg.webhookSecret,
      allowed_updates: ["message"],
      max_connections: 10,
      drop_pending_updates: opts.dropPendingUpdates === true,
    });
    await bot.call("setMyCommands", { commands: COMMANDS });
    return json({ ok: true, bot: me.username ?? null, webhook: url });
  } catch (e) {
    if (e instanceof TelegramError) return error(502, "telegram_error", e.message);
    return error(502, "telegram_unreachable", "could not reach the Telegram Bot API");
  }
}

async function handleStatus(cfg: Config): Promise<Response> {
  await ensureSchema();
  const counts = await one(
    `SELECT (SELECT COUNT(*) FROM widgets WHERE deleted_at IS NULL) AS widgets,
            (SELECT COUNT(*) FROM users) AS users,
            (SELECT COUNT(*) FROM jobs WHERE status = 'waiting_credit') AS waiting_credit,
            (SELECT COUNT(*) FROM jobs WHERE status = 'failed') AS failed`,
  );
  let webhook: unknown = null;
  try {
    webhook = await botFor(cfg).call("getWebhookInfo");
  } catch (e) {
    webhook = { error: e instanceof TelegramError ? e.message : "telegram unreachable" };
  }
  return json({ counts, breaker: await kv.get(BREAKER_KEY), webhook });
}

// Clears the breaker and re-queues the oldest 20 held prompts (run again for more).
async function handleResume(ctx: Ctx): Promise<Response> {
  await ensureSchema();
  await kv.delete(BREAKER_KEY);
  const held = objects(await sql.execute("SELECT id FROM jobs WHERE status = 'waiting_credit' ORDER BY created_at LIMIT 20") as SqlResult);
  const stamp = Date.now();
  for (const j of held) {
    await sql.execute("UPDATE jobs SET status = 'queued', attempts = 0 WHERE id = ? AND status = 'waiting_credit'", [j.id]);
    await enqueue(selfSlug(ctx), { job: j.id }, { dedupId: `job:${j.id}:${stamp}` });
  }
  return json({ ok: true, requeued: held.length });
}

async function serveWidget(id: string): Promise<Response> {
  if (!isWidgetId(id)) return error(404, "not_found", "no such widget");
  await ensureSchema();
  const row = await one(
    `SELECT v.blob_key FROM widgets w JOIN widget_versions v ON v.widget_id = w.id AND v.version = w.cur_version
     WHERE w.id = ? AND w.deleted_at IS NULL`,
    [id],
  );
  const obj = row ? await blob.get(String(row.blob_key)) : null;
  if (!obj) return error(404, "not_found", "no such widget");
  return new Response(obj.body, { headers: widgetHeaders() });
}

// ---------------------------------------------------------------------------------- entry

export default {
  async fetch(req: Request, ctx: Ctx): Promise<Response> {
    const path = new URL(req.url).pathname.replace(/\/+$/, "") || "/";
    const cfg = config();
    try {
      if (path === "/webhook" && req.method === "POST") return await handleWebhook(req, cfg, ctx);
      const w = /^\/w\/([^/]+)$/.exec(path);
      if (w && (req.method === "GET" || req.method === "HEAD")) return await serveWidget(w[1]);
      if (path === "/" && req.method === "GET") {
        return json({
          service: "widget-bot",
          configured: {
            botToken: Boolean(cfg.botToken),
            webhookSecret: isValidSecretToken(cfg.webhookSecret),
            adminToken: Boolean(cfg.adminToken),
            openRouterKey: Boolean(cfg.openRouterKey),
            publicUrl: Boolean(cfg.publicUrl),
          },
        });
      }
      if (!["/setup", "/status", "/admin/resume"].includes(path)) return error(404, "not_found", "no such route");
      const denied = await requireAdmin(req, cfg.adminToken);
      if (denied) return denied;
      if (path === "/setup" && req.method === "POST") return await handleSetup(req, cfg);
      if (path === "/status" && req.method === "GET") return await handleStatus(cfg);
      if (path === "/admin/resume" && req.method === "POST") return await handleResume(ctx);
      return error(405, "method_not_allowed", `${req.method} is not allowed here`);
    } catch (e) {
      console.error(errorText(e));
      return error(500, "internal", "internal error");
    }
  },

  async queue(batch: { messages: QueueMessage[] }): Promise<void> {
    const cfg = config();
    await ensureSchema();
    for (const m of batch.messages) {
      try {
        await runJob(m, cfg);
      } catch (e) {
        console.error(`queue message ${m.id} (attempt ${m.attempt}) failed:`, errorText(e));
        if (e instanceof TelegramError && e.retryAfter) m.retry({ delaySeconds: e.retryAfter });
        else m.retry();
      }
    }
  },
};
