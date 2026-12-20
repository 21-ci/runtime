// node:url — WHATWG URL re-exports plus the common legacy helpers.

export const URL = globalThis.URL;
export const URLSearchParams = globalThis.URLSearchParams;

function invalid(name, value) {
  const e = new TypeError(`The "${name}" argument must be of type string or an instance of URL. Received ${typeof value}`);
  e.code = "ERR_INVALID_ARG_TYPE";
  return e;
}

export function fileURLToPath(url) {
  const u = typeof url === "string" ? new globalThis.URL(url) : url;
  if (!(u instanceof globalThis.URL)) throw invalid("path", url);
  if (u.protocol !== "file:") {
    const e = new TypeError("The URL must be of scheme file");
    e.code = "ERR_INVALID_URL_SCHEME";
    throw e;
  }
  if (u.hostname !== "") {
    const e = new TypeError(`File URL host must be "localhost" or empty on linux`);
    e.code = "ERR_INVALID_FILE_URL_HOST";
    throw e;
  }
  if (/%2f/i.test(u.pathname)) {
    const e = new TypeError("File URL path must not include encoded / characters");
    e.code = "ERR_INVALID_FILE_URL_PATH";
    throw e;
  }
  return decodeURIComponent(u.pathname);
}

export function pathToFileURL(path) {
  if (typeof path !== "string") throw invalid("path", path);
  const abs = path.startsWith("/") ? path : `/${path}`;
  const u = new globalThis.URL("file://");
  u.pathname = abs.replace(/%/g, "%25").replace(/\?/g, "%3F").replace(/#/g, "%23").replace(/\n/g, "%0A").replace(/\r/g, "%0D").replace(/\t/g, "%09");
  return u;
}

export function urlToHttpOptions(url) {
  const o = {
    protocol: url.protocol,
    hostname: url.hostname.startsWith("[") ? url.hostname.slice(1, -1) : url.hostname,
    hash: url.hash,
    search: url.search,
    pathname: url.pathname,
    path: `${url.pathname || ""}${url.search || ""}`,
    href: url.href,
  };
  if (url.port !== "") o.port = Number(url.port);
  if (url.username || url.password) o.auth = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`;
  return o;
}

export function domainToASCII(domain) {
  try {
    return new globalThis.URL(`http://${domain}`).hostname;
  } catch {
    return "";
  }
}
export const domainToUnicode = domainToASCII;

/** Legacy `url.parse` over WHATWG `URL`; relative inputs resolve against `http://x` and are reported without it. */
export function parse(input, parseQueryString = false) {
  const str = String(input);
  let u;
  let relative = false;
  try {
    u = new globalThis.URL(str);
  } catch {
    u = new globalThis.URL(str, "http://rt.invalid");
    relative = true;
  }
  const query = u.search.length > 1 ? u.search.slice(1) : null;
  return {
    protocol: relative ? null : u.protocol,
    slashes: relative ? null : /^[a-z][a-z0-9+.-]*:\/\//i.test(str) || null,
    auth: relative || (!u.username && !u.password) ? null : `${u.username}${u.password ? `:${u.password}` : ""}`,
    host: relative ? null : u.host,
    port: relative || u.port === "" ? null : u.port,
    hostname: relative ? null : u.hostname,
    hash: u.hash === "" ? null : u.hash,
    search: u.search === "" ? null : u.search,
    query: parseQueryString ? Object.fromEntries(u.searchParams) : query,
    pathname: u.pathname,
    path: u.pathname + u.search,
    href: relative ? u.pathname + u.search + u.hash : u.href,
  };
}

export function format(input) {
  if (typeof input === "string") return input;
  if (input instanceof globalThis.URL) return input.href;
  const o = input;
  let host = o.host ?? (o.hostname ? o.hostname + (o.port ? `:${o.port}` : "") : "");
  let protocol = o.protocol ?? "";
  if (protocol && !protocol.endsWith(":")) protocol += ":";
  const auth = o.auth ? `${encodeURIComponent(o.auth).replace(/%3A/i, ":")}@` : "";
  const slashes = o.slashes || /^(https?|ftp|file|wss?):$/.test(protocol) ? "//" : "";
  let search = o.search ?? "";
  if (!search && o.query && typeof o.query === "object") {
    const qs = new globalThis.URLSearchParams(o.query).toString();
    if (qs) search = `?${qs}`;
  }
  if (search && !search.startsWith("?")) search = `?${search}`;
  let hash = o.hash ?? "";
  if (hash && !hash.startsWith("#")) hash = `#${hash}`;
  const pathname = o.pathname ?? "";
  return `${protocol}${host ? slashes : ""}${auth}${host}${pathname}${search}${hash}`;
}

export function resolve(from, to) {
  const base = new globalThis.URL(from, "http://rt.invalid");
  const r = new globalThis.URL(to, base);
  return /^[a-z][a-z0-9+.-]*:/i.test(from) || /^[a-z][a-z0-9+.-]*:/i.test(to) ? r.href : r.pathname + r.search + r.hash;
}

export default {
  URL,
  URLSearchParams,
  fileURLToPath,
  pathToFileURL,
  urlToHttpOptions,
  domainToASCII,
  domainToUnicode,
  parse,
  format,
  resolve,
};
