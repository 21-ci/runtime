// node:querystring — legacy parse/stringify.

export function escape(s) {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}
export function unescape(s) {
  try {
    return decodeURIComponent(s);
  } catch {
    return s;
  }
}

const prim = (v) =>
  typeof v === "string" ? v : typeof v === "number" && Number.isFinite(v) ? String(v) : typeof v === "bigint" ? String(v) : typeof v === "boolean" ? (v ? "true" : "false") : "";

export function stringify(obj, sep = "&", eq = "=") {
  if (obj === null || typeof obj !== "object") return "";
  const out = [];
  for (const k of Object.keys(obj)) {
    const v = obj[k];
    if (Array.isArray(v)) for (const x of v) out.push(`${escape(k)}${eq}${escape(prim(x))}`);
    else out.push(`${escape(k)}${eq}${escape(prim(v))}`);
  }
  return out.join(sep);
}

export function parse(str, sep = "&", eq = "=", options) {
  const out = Object.create(null);
  if (typeof str !== "string" || str.length === 0) return out;
  const max = options?.maxKeys ?? 1000;
  let parts = str.split(sep);
  if (max > 0) parts = parts.slice(0, max);
  for (const part of parts) {
    if (part === "") continue;
    const i = part.indexOf(eq);
    const rawK = i >= 0 ? part.slice(0, i) : part;
    const rawV = i >= 0 ? part.slice(i + eq.length) : "";
    const k = unescape(rawK.replace(/\+/g, " "));
    const v = unescape(rawV.replace(/\+/g, " "));
    if (k in out) {
      if (Array.isArray(out[k])) out[k].push(v);
      else out[k] = [out[k], v];
    } else {
      out[k] = v;
    }
  }
  return out;
}

export const encode = stringify;
export const decode = parse;
export default { escape, unescape, stringify, parse, encode, decode };
