// Telegram Bot API: update validation (pure), HTML escaping and a small client over fetch.
// https://core.telegram.org/bots/api

export const TELEGRAM_TEXT_LIMIT = 4096;

export interface IncomingMessage {
  chatId: number;
  chatType: string; // "private" | "group" | "supergroup" | "channel"
  messageId: number;
  fromId: number | null;
  fromUsername: string | null;
  text: string | null; // null for stickers, photos, …
  replyText: string | null; // text of the message this one replies to (/save as a reply)
}

export interface ParsedUpdate {
  updateId: number;
  message: IncomingMessage | null; // null for update types the bot ignores
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const safeInt = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v);

// The widget text may be a whole HTML page: messages keep the full 4096 characters Telegram allows.
const textOf = (m: Record<string, unknown>): string | null =>
  typeof m.text === "string" ? m.text.slice(0, TELEGRAM_TEXT_LIMIT) : typeof m.caption === "string" ? m.caption.slice(0, 1024) : null;

// Only the fields the bot uses are checked; anything malformed is rejected as a whole.
export function parseUpdate(raw: unknown): ParsedUpdate | null {
  if (!isObj(raw) || !safeInt(raw.update_id) || raw.update_id < 0) return null;
  const updateId = raw.update_id;
  const msg = raw.message; // other update types are ignored (setWebhook asks for "message" only)
  if (msg === undefined) return { updateId, message: null };
  if (!isObj(msg) || !isObj(msg.chat)) return null;
  const { id: chatId, type: chatType } = msg.chat;
  if (!safeInt(chatId) || typeof chatType !== "string" || !safeInt(msg.message_id)) return null;
  const from = isObj(msg.from) ? msg.from : null;
  return {
    updateId,
    message: {
      chatId,
      chatType,
      messageId: msg.message_id,
      fromId: from && safeInt(from.id) ? from.id : null,
      fromUsername: from && typeof from.username === "string" ? from.username.slice(0, 64) : null,
      text: textOf(msg),
      replyText: isObj(msg.reply_to_message) ? textOf(msg.reply_to_message) : null,
    },
  };
}

// Telegram HTML parse mode: only <, > and & need escaping (quotes too inside attributes).
export function escapeHtml(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

export function clip(text: string, limit = TELEGRAM_TEXT_LIMIT): string {
  return text.length <= limit ? text : `${text.slice(0, limit - 1)}…`;
}

// Telegram allows 1-256 characters A-Z, a-z, 0-9, _ and - for secret_token; this bot also wants
// at least 16, so the secret cannot be guessed.
export function isValidSecretToken(s: string | undefined): s is string {
  return typeof s === "string" && /^[A-Za-z0-9_-]{16,256}$/.test(s);
}

export type InlineButton = { text: string; url: string } | { text: string; web_app: { url: string } };
export interface ReplyMarkup {
  inline_keyboard: InlineButton[][];
}

// An "Open" button for a widget URL: a Mini App button in private chats (needs https), a link
// button elsewhere (web_app buttons are refused outside private chats), none for a plain http URL.
export function openButton(url: string, privateChat: boolean, text = "Open"): InlineButton | null {
  if (!url.startsWith("https://")) return null;
  return privateChat ? { text, web_app: { url } } : { text, url };
}

export class TelegramError extends Error {
  status: number;
  errorCode: number;
  retryAfter: number | null;

  constructor(status: number, errorCode: number, description: string, retryAfter: number | null) {
    super(`telegram ${errorCode}: ${description}`);
    this.name = "TelegramError";
    this.status = status;
    this.errorCode = errorCode;
    this.retryAfter = retryAfter;
  }

  // The chat cannot be reached and retrying will not help (blocked bot, deleted chat).
  get permanent(): boolean {
    return this.errorCode === 403 || (this.errorCode === 400 && /chat not found|user is deactivated|bot was kicked/i.test(this.message));
  }
}

export interface BotApiOptions {
  token: string;
  base?: string; // https://api.telegram.org, or a stub in tests (TELEGRAM_API_BASE)
  timeoutMs?: number;
  fetchFn?: typeof fetch;
}

export class BotApi {
  #token: string;
  #base: string;
  #timeoutMs: number;
  #fetch: typeof fetch;

  constructor(o: BotApiOptions) {
    this.#token = o.token;
    this.#base = (o.base ?? "https://api.telegram.org").replace(/\/+$/, "");
    this.#timeoutMs = o.timeoutMs ?? 10_000;
    this.#fetch = o.fetchFn ?? fetch;
  }

  async call<T = unknown>(method: string, params: Record<string, unknown> = {}): Promise<T> {
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), this.#timeoutMs);
    let res: Response;
    try {
      // The token is part of the URL: never log the URL or the request.
      res = await this.#fetch(`${this.#base}/bot${this.#token}/${method}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(params),
        signal: ac.signal,
      });
    } finally {
      clearTimeout(timer);
    }
    let data: Record<string, unknown> | null = null;
    try {
      const parsed = await res.json();
      data = isObj(parsed) ? parsed : null;
    } catch {
      // not JSON (proxy error page, …)
    }
    if (res.ok && data?.ok === true) return data.result as T;
    const p = isObj(data?.parameters) ? data!.parameters as Record<string, unknown> : {};
    throw new TelegramError(
      res.status,
      typeof data?.error_code === "number" ? data.error_code : res.status,
      typeof data?.description === "string" ? data.description : `HTTP ${res.status}`,
      typeof p.retry_after === "number" ? p.retry_after : null,
    );
  }

  // `html` is Telegram HTML: every user or model string in it must have gone through escapeHtml.
  sendMessage(chatId: number, html: string, markup?: ReplyMarkup): Promise<{ message_id?: number }> {
    const params: Record<string, unknown> = {
      chat_id: chatId,
      text: clip(html),
      parse_mode: "HTML",
      link_preview_options: { is_disabled: true },
    };
    if (markup && markup.inline_keyboard.length > 0) params.reply_markup = markup;
    return this.call("sendMessage", params);
  }
}
