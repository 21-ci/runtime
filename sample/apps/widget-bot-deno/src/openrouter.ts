// OpenRouter chat completions: request, error classification and the texts users see when the
// AI is not available. Web APIs only, so `node --test` can load it.
// https://openrouter.ai/docs/api_reference/errors-and-debugging

import { extractHtml } from "./widgets.ts";

export const DEFAULT_BASE_URL = "https://openrouter.ai/api/v1";
export const DEFAULT_MODEL = "openai/gpt-4o-mini";
export const MAX_PROMPT_CHARS = 2000;

export const SYSTEM_PROMPT = [
  "You build Telegram Mini App widgets.",
  "Return ONE self-contained HTML5 document and nothing else: no markdown fences, no explanations.",
  "Inline all CSS and JavaScript. The only external script allowed is https://telegram.org/js/telegram-web-app.js.",
  "Mobile first. Use the Telegram theme CSS variables (var(--tg-theme-bg-color), var(--tg-theme-text-color),",
  "var(--tg-theme-button-color), var(--tg-theme-button-text-color)) with sensible fallbacks.",
  "No network requests of any kind (no fetch, XHR, WebSocket, external images or fonts).",
  "Keep it under 60 KB.",
].join(" ");

export type AiErrorKind =
  | "not_configured" // no API key
  | "credits" // 402 openrouter_credits: the account has no credit
  | "key_limit" // 402 openrouter_key_limit: the key's spending cap
  | "in_flight" // 402 openrouter_in_flight_budget: transient, wait Retry-After
  | "auth" // 401 / 403: key rejected
  | "rate_limited" // 429
  | "unavailable" // 408 / 502 / 503 / other 5xx
  | "bad_request" // 400
  | "provider" // 200 with an error body
  | "truncated" // finish_reason "length" and no complete document
  | "no_html" // the answer has no HTML
  | "too_large" // the document is over MAX_WIDGET_BYTES
  | "network"; // no answer at all

export interface AiError {
  kind: AiErrorKind;
  status: number | null;
  retryAfter: number | null; // seconds
  message: string; // for logs only (never the key)
}

export type GenResult =
  | { ok: true; html: string; model: string | null; tokensIn: number | null; tokensOut: number | null }
  | { ok: false; error: AiError };

export function chatRequest(prompt: string, model: string, current?: string): Record<string, unknown> {
  const user = current
    ? `Here is the current widget:\n\n${current}\n\nChange it as follows: ${prompt}`
    : `Build this widget: ${prompt}`;
  return {
    model,
    messages: [{ role: "system", content: SYSTEM_PROMPT }, { role: "user", content: user }],
    max_tokens: 8000,
    temperature: 0.7,
  };
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);

function retryAfterSeconds(h: string | null): number | null {
  if (!h) return null;
  const n = Number(h);
  if (Number.isFinite(n) && n >= 0) return Math.min(Math.ceil(n), 3600);
  const at = Date.parse(h);
  return Number.isNaN(at) ? null : Math.max(0, Math.min(Math.ceil((at - Date.now()) / 1000), 3600));
}

const fail = (kind: AiErrorKind, status: number | null, message: string, retryAfter: number | null = null): GenResult => ({
  ok: false,
  error: { kind, status, retryAfter, message },
});

// Maps one OpenRouter answer (status, body text, Retry-After header) to a result.
export function classifyResponse(status: number, bodyText: string, retryAfterHeader: string | null = null): GenResult {
  let body: unknown = null;
  try {
    body = JSON.parse(bodyText);
  } catch {
    // not JSON: handled by status below
  }
  const err = isObj(body) && isObj(body.error) ? body.error : null;
  const msg = typeof err?.message === "string" ? err.message.slice(0, 300) : `HTTP ${status}`;
  const retryAfter = retryAfterSeconds(retryAfterHeader);

  if (status < 200 || status > 299) {
    if (status === 402) {
      const source = isObj(err?.metadata) ? err!.metadata.limit_source : undefined;
      if (source === "openrouter_in_flight_budget") return fail("in_flight", status, msg, retryAfter ?? 5);
      if (source === "openrouter_key_limit") return fail("key_limit", status, msg);
      return fail("credits", status, msg);
    }
    if (status === 401 || status === 403) return fail("auth", status, msg);
    if (status === 429) return fail("rate_limited", status, msg, retryAfter);
    if (status === 400) return fail("bad_request", status, msg);
    return fail("unavailable", status, msg, retryAfter);
  }

  // A 200 can still carry an error raised mid-generation.
  if (err) return fail("provider", status, msg);
  const choice = isObj(body) && Array.isArray(body.choices) && isObj(body.choices[0]) ? body.choices[0] : null;
  if (!choice) return fail("provider", status, "no choices in the answer");
  if (isObj(choice.error)) {
    return fail("provider", status, typeof choice.error.message === "string" ? choice.error.message.slice(0, 300) : "choice error");
  }
  const content = isObj(choice.message) && typeof choice.message.content === "string" ? choice.message.content : "";
  const extracted = extractHtml(content);
  if (!extracted.ok) {
    if (choice.finish_reason === "length") return fail("truncated", status, "the answer was cut off (max_tokens)");
    return fail(extracted.reason, status, extracted.reason === "too_large" ? "document too large" : "no HTML in the answer");
  }
  if (choice.finish_reason === "length" && !/<\/html\s*>/i.test(extracted.html)) {
    return fail("truncated", status, "the answer was cut off (max_tokens)");
  }
  const usage = isObj(body) && isObj(body.usage) ? body.usage : {};
  return {
    ok: true,
    html: extracted.html,
    model: isObj(body) && typeof body.model === "string" ? body.model : null,
    tokensIn: typeof usage.prompt_tokens === "number" ? usage.prompt_tokens : null,
    tokensOut: typeof usage.completion_tokens === "number" ? usage.completion_tokens : null,
  };
}

export interface GenerateOptions {
  apiKey: string | undefined;
  baseUrl?: string;
  model: string;
  prompt: string;
  current?: string;
  timeoutMs?: number;
  fetchFn?: typeof fetch;
  referer?: string;
}

// Never throws: every failure is a GenResult the caller turns into a polite message.
export async function generate(o: GenerateOptions): Promise<GenResult> {
  if (!o.apiKey) return fail("not_configured", null, "OPENROUTER_API_KEY is not set");
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), o.timeoutMs ?? 120_000);
  try {
    const headers: Record<string, string> = {
      authorization: `Bearer ${o.apiKey}`,
      "content-type": "application/json",
      "x-title": "widgetcreatormegabot",
    };
    if (o.referer) headers["http-referer"] = o.referer;
    const res = await (o.fetchFn ?? fetch)(`${(o.baseUrl ?? DEFAULT_BASE_URL).replace(/\/+$/, "")}/chat/completions`, {
      method: "POST",
      headers,
      body: JSON.stringify(chatRequest(o.prompt, o.model, o.current)),
      signal: ac.signal,
    });
    return classifyResponse(res.status, await res.text(), res.headers.get("retry-after"));
  } catch (e) {
    return fail("network", null, e instanceof Error ? e.name : "fetch failed");
  } finally {
    clearTimeout(timer);
  }
}

// Worth another attempt from the queue (with retryAfter, or the queue's backoff).
export const isRetryable = (k: AiErrorKind) => k === "in_flight" || k === "rate_limited" || k === "unavailable" || k === "network";

// Turns off generation for a while, so further prompts do not call OpenRouter at all.
export const opensBreaker = (k: AiErrorKind) => k === "credits" || k === "key_limit" || k === "auth";

export const MANUAL_HINT =
  "You can still add a widget yourself: send <code>/save Name</code> followed by the HTML (or reply /save to a message with the HTML), and /library shows everything you saved.";

// Telegram HTML; no user or model text is in it.
export function userMessage(k: AiErrorKind): string {
  const lead = (() => {
    switch (k) {
      case "not_configured":
        return "AI generation is not set up on this bot yet.";
      case "credits":
      case "key_limit":
        return "AI generation is paused: the AI credit is used up.";
      case "auth":
        return "AI generation is unavailable right now (the AI provider refused our key). The admin has been told.";
      case "rate_limited":
      case "in_flight":
      case "unavailable":
      case "network":
        return "The AI service is busy or unreachable right now, so I could not build the widget. Please try again later.";
      case "bad_request":
        return "The AI service could not process that prompt. Try rewording it.";
      case "truncated":
      case "too_large":
        return "The generated widget was too big. Try asking for something simpler.";
      case "provider":
      case "no_html":
        return "The AI answered, but not with a usable widget. Please try again.";
    }
  })();
  return `${lead}\n\n${MANUAL_HINT}`;
}
