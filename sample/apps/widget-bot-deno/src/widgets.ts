// Widget HTML: extraction from model output, validation, ids and the headers widgets are served
// with. Web APIs only (no std:* imports), so `node --test` can load it.

export const MAX_WIDGET_BYTES = 256 * 1024;
export const MAX_NAME_CHARS = 64;
export const TELEGRAM_WEB_APP_JS = "https://telegram.org/js/telegram-web-app.js";

// Widgets are untrusted (AI output or pasted by a user) and share the host with /webhook: the
// sandbox gives them an opaque origin and connect-src 'none' keeps them from calling anything.
export const WIDGET_CSP = [
  "sandbox allow-scripts allow-forms allow-popups",
  "default-src 'none'",
  "script-src 'unsafe-inline' https://telegram.org",
  "style-src 'unsafe-inline'",
  "img-src data: blob: https:",
  "font-src data:",
  "connect-src 'none'",
  "frame-ancestors https://web.telegram.org https://*.telegram.org",
].join("; ");

export function widgetHeaders(): Record<string, string> {
  return {
    "content-type": "text/html; charset=utf-8",
    "content-security-policy": WIDGET_CSP,
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    "cache-control": "private, max-age=0",
  };
}

export type Extracted = { ok: true; html: string } | { ok: false; reason: "no_html" | "too_large" };

const byteLength = (s: string) => new TextEncoder().encode(s).byteLength;

// Takes the first HTML document out of a model answer (prose and ``` fences around it are
// dropped). A document without </html> runs to the end of its fence or of the text; a bare
// fragment (tags but no <html>) is wrapped in a minimal page.
export function extractHtml(text: string): Extracted {
  let src = text;
  const fence = /```[a-zA-Z]*[ \t]*\r?\n([\s\S]*?)(?:```|$)/.exec(text);
  if (fence && /<[a-z!]/i.test(fence[1])) src = fence[1];

  let html: string | null = null;
  const start = src.search(/<!doctype\s+html|<html[\s>]/i);
  if (start >= 0) {
    const rest = src.slice(start);
    const end = /<\/html\s*>/i.exec(rest);
    html = end ? rest.slice(0, end.index + end[0].length) : rest.trim();
  } else if (/<([a-z][a-z0-9-]*)[\s>][\s\S]*<\/\1\s*>/i.test(src)) {
    html = `<!doctype html>\n<html><head><meta charset="utf-8"></head><body>\n${src.trim()}\n</body></html>`;
  }
  if (html === null) return { ok: false, reason: "no_html" };
  html = withTelegramShell(html);
  if (byteLength(html) > MAX_WIDGET_BYTES) return { ok: false, reason: "too_large" };
  return { ok: true, html };
}

// A pasted message is saved only when it plainly is HTML: it starts with a document or a tag.
export function looksLikeHtml(text: string): boolean {
  return /^\s*(<!doctype\s+html|<html[\s>]|<[a-z][a-z0-9-]*[\s>/])/i.test(text);
}

// Adds the viewport meta and the Telegram Mini App script when the page has none of its own.
export function withTelegramShell(html: string): string {
  let out = html;
  const inject: string[] = [];
  if (!/name=["']?viewport/i.test(out)) inject.push('<meta name="viewport" content="width=device-width, initial-scale=1">');
  if (!out.includes(TELEGRAM_WEB_APP_JS)) inject.push(`<script src="${TELEGRAM_WEB_APP_JS}"></script>`);
  if (inject.length === 0) return out;
  const head = /<head[^>]*>/i.exec(out);
  if (head) {
    const at = head.index + head[0].length;
    out = `${out.slice(0, at)}${inject.join("")}${out.slice(at)}`;
  } else {
    const tag = /<html[^>]*>/i.exec(out);
    const at = tag ? tag.index + tag[0].length : 0;
    out = `${out.slice(0, at)}<head>${inject.join("")}</head>${out.slice(at)}`;
  }
  return out;
}

const ENTITIES: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: '"', "#39": "'", apos: "'", nbsp: " " };

export function titleOf(html: string): string | null {
  const m = /<title[^>]*>([\s\S]*?)<\/title>/i.exec(html);
  if (!m) return null;
  const t = cleanName(m[1].replace(/&(amp|lt|gt|quot|#39|apos|nbsp);/g, (_, e) => ENTITIES[e]));
  return t || null;
}

// One line, no control characters, at most MAX_NAME_CHARS.
export function cleanName(s: string): string {
  const one = s.replace(/[\u0000-\u001f\u007f]+/g, " ").replace(/\s+/g, " ").trim();
  return [...one].slice(0, MAX_NAME_CHARS).join("");
}

// 16 random bytes, base64url without padding: 22 characters, unguessable (the widget URL is a
// capability).
export function newWidgetId(): string {
  const b = crypto.getRandomValues(new Uint8Array(16));
  return btoa(String.fromCharCode(...b)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export const isWidgetId = (s: string) => /^[A-Za-z0-9_-]{22}$/.test(s);

export async function sha256Hex(s: string): Promise<string> {
  const d = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(s)));
  return [...d].map((x) => x.toString(16).padStart(2, "0")).join("");
}

export { byteLength };
