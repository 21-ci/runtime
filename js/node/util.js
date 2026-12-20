// node:util — curated subset: format, inspect, promisify, types, TextEncoder/Decoder, deep equality.

export const TextEncoder = globalThis.TextEncoder;
export const TextDecoder = globalThis.TextDecoder;

const customInspect = Symbol.for("nodejs.util.inspect.custom");
const customPromisify = Symbol.for("nodejs.util.promisify.custom");

const tag = (v) => Object.prototype.toString.call(v).slice(8, -1);

export const types = {
  isPromise: (v) => v instanceof Promise,
  isDate: (v) => v instanceof Date,
  isRegExp: (v) => v instanceof RegExp,
  isMap: (v) => v instanceof Map,
  isSet: (v) => v instanceof Set,
  isWeakMap: (v) => v instanceof WeakMap,
  isWeakSet: (v) => v instanceof WeakSet,
  isTypedArray: (v) => ArrayBuffer.isView(v) && !(v instanceof DataView),
  isUint8Array: (v) => v instanceof Uint8Array,
  isArrayBuffer: (v) => v instanceof ArrayBuffer,
  isAnyArrayBuffer: (v) =>
    v instanceof ArrayBuffer || (typeof SharedArrayBuffer !== "undefined" && v instanceof SharedArrayBuffer),
  isArrayBufferView: (v) => ArrayBuffer.isView(v),
  isDataView: (v) => v instanceof DataView,
  isNativeError: (v) => v instanceof Error,
  isAsyncFunction: (v) => typeof v === "function" && tag(v) === "AsyncFunction",
  isGeneratorFunction: (v) => typeof v === "function" && /^(Async)?GeneratorFunction$/.test(tag(v)),
  isBoxedPrimitive: (v) => v instanceof Number || v instanceof String || v instanceof Boolean || v instanceof BigInt || v instanceof Symbol,
  isProxy: () => false,
};

export const isArray = Array.isArray;
export const isBoolean = (v) => typeof v === "boolean";
export const isNull = (v) => v === null;
export const isNullOrUndefined = (v) => v == null;
export const isNumber = (v) => typeof v === "number";
export const isString = (v) => typeof v === "string";
export const isSymbol = (v) => typeof v === "symbol";
export const isUndefined = (v) => v === undefined;
export const isRegExp = types.isRegExp;
export const isObject = (v) => v !== null && typeof v === "object";
export const isDate = types.isDate;
export const isError = (v) => v instanceof Error;
export const isFunction = (v) => typeof v === "function";
export const isPrimitive = (v) => v === null || (typeof v !== "object" && typeof v !== "function");

function quote(s) {
  const q = !s.includes("'") ? "'" : !s.includes('"') ? '"' : !s.includes("`") ? "`" : "'";
  return q + s.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(q === "'" ? /'/g : q === '"' ? /"/g : /`/g, "\\" + q) + q;
}

function isIdent(k) {
  return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(k);
}

/** A readable rendering of `value` (a subset of Node's `util.inspect`). */
export function inspect(value, opts) {
  if (typeof opts === "boolean") opts = { showHidden: opts };
  const o = { depth: 2, breakLength: 80, compact: 3, ...opts };
  return fmt(value, o, 0, new Set());
}
inspect.custom = customInspect;
inspect.defaultOptions = { depth: 2, breakLength: 80, compact: 3 };

function fmt(v, o, level, seen) {
  switch (typeof v) {
    case "string":
      return level === 0 && o.__top ? v : quote(v);
    case "number":
      return Object.is(v, -0) ? "-0" : String(v);
    case "bigint":
      return `${v}n`;
    case "boolean":
    case "undefined":
      return String(v);
    case "symbol":
      return v.toString();
    case "function": {
      const base = v.name ? `[Function: ${v.name}]` : "[Function (anonymous)]";
      const keys = Object.keys(v);
      return keys.length ? fmtObject(v, o, level, seen, base + " ", keys, "{", "}") : base;
    }
  }
  if (v === null) return "null";
  if (typeof v[customInspect] === "function") {
    const r = v[customInspect](o.depth - level, o, inspect);
    return typeof r === "string" ? r : fmt(r, o, level, seen);
  }
  if (seen.has(v)) return "[Circular *1]";
  if (v instanceof Error) {
    const stack = v.stack || `${v.name}: ${v.message}`;
    const extra = Object.keys(v);
    if (!extra.length) return stack;
    seen.add(v);
    const r = fmtObject(v, o, level, seen, stack + " ", extra, "{", "}");
    seen.delete(v);
    return r;
  }
  if (v instanceof Date) return Number.isNaN(v.getTime()) ? "Invalid Date" : v.toISOString();
  if (v instanceof RegExp) return String(v);
  if (v instanceof Promise) return "Promise { <unknown> }";
  if (v instanceof WeakMap || v instanceof WeakSet) return `${v.constructor.name} { <items unknown> }`;
  if (level > o.depth) return Array.isArray(v) ? "[Array]" : `[${v.constructor?.name ?? "Object"}]`;
  seen.add(v);
  let out;
  if (Array.isArray(v)) {
    const items = [];
    for (let i = 0; i < v.length; i++) items.push(fmt(v[i], o, level + 1, seen));
    const extra = Object.keys(v).filter((k) => !/^\d+$/.test(k));
    for (const k of extra) items.push(`${isIdent(k) ? k : quote(k)}: ${fmt(v[k], o, level + 1, seen)}`);
    out = wrap(items, "[", "]", o, level, "");
  } else if (v instanceof Map) {
    const items = [];
    for (const [k, val] of v) items.push(`${fmt(k, o, level + 1, seen)} => ${fmt(val, o, level + 1, seen)}`);
    out = wrap(items, "{", "}", o, level, `Map(${v.size}) `);
  } else if (v instanceof Set) {
    const items = [];
    for (const val of v) items.push(fmt(val, o, level + 1, seen));
    out = wrap(items, "{", "}", o, level, `Set(${v.size}) `);
  } else if (ArrayBuffer.isView(v) && !(v instanceof DataView)) {
    const items = [];
    const n = Math.min(v.length, 100);
    for (let i = 0; i < n; i++) items.push(fmt(v[i], o, level + 1, seen));
    if (v.length > n) items.push(`... ${v.length - n} more item${v.length - n > 1 ? "s" : ""}`);
    out = wrap(items, "[", "]", o, level, `${v.constructor.name}(${v.length}) `);
  } else if (v instanceof ArrayBuffer) {
    out = `ArrayBuffer { byteLength: ${v.byteLength} }`;
  } else {
    const ctor = v.constructor?.name;
    const prefix = ctor && ctor !== "Object" ? `${ctor} ` : ctor === undefined ? "[Object: null prototype] " : "";
    out = fmtObject(v, o, level, seen, prefix, Object.keys(v).concat(Object.getOwnPropertySymbols(v).filter((s) => Object.prototype.propertyIsEnumerable.call(v, s))), "{", "}");
  }
  seen.delete(v);
  return out;
}

function fmtObject(v, o, level, seen, prefix, keys, open, close) {
  if (level > o.depth) return `[${v.constructor?.name ?? "Object"}]`;
  const items = keys.map((k) => {
    const name = typeof k === "symbol" ? `[${k.toString()}]` : isIdent(k) ? k : quote(k);
    return `${name}: ${fmt(v[k], o, level + 1, seen)}`;
  });
  return wrap(items, open, close, o, level, prefix);
}

function wrap(items, open, close, o, level, prefix) {
  if (items.length === 0) return `${prefix}${open}${close}`;
  const oneLine = `${prefix}${open} ${items.join(", ")} ${close}`;
  if (oneLine.length + level * 2 <= o.breakLength && !oneLine.includes("\n")) {
    return open === "[" && prefix === "" ? `[ ${items.join(", ")} ]` : oneLine;
  }
  const pad = "  ".repeat(level + 1);
  return `${prefix}${open}\n${pad}${items.join(`,\n${pad}`)}\n${"  ".repeat(level)}${close}`;
}

/** printf-style formatting (`%s %d %i %f %j %o %O %%`). */
export function format(...args) {
  if (typeof args[0] !== "string") {
    return args.map((a) => (typeof a === "string" ? a : inspect(a))).join(" ");
  }
  let i = 1;
  const f = args[0];
  let out = f.replace(/%[sdifjoOc%]/g, (m) => {
    if (m === "%%") return "%";
    if (i >= args.length) return m;
    const a = args[i++];
    switch (m) {
      case "%s":
        return typeof a === "string" ? a : typeof a === "bigint" ? `${a}n` : typeof a === "object" && a !== null ? inspect(a, { depth: 0 }) : String(a);
      case "%d":
        return typeof a === "bigint" ? `${a}n` : typeof a === "symbol" ? "NaN" : String(Number(a));
      case "%i":
        return typeof a === "bigint" ? `${a}n` : typeof a === "symbol" ? "NaN" : String(parseInt(a));
      case "%f":
        return typeof a === "symbol" ? "NaN" : String(parseFloat(a));
      case "%j":
        try {
          return JSON.stringify(a);
        } catch {
          return "[Circular]";
        }
      case "%o":
      case "%O":
        return inspect(a);
      default:
        return "";
    }
  });
  for (; i < args.length; i++) out += " " + (typeof args[i] === "string" ? args[i] : inspect(args[i]));
  return out;
}

export function promisify(fn) {
  if (typeof fn !== "function") {
    const e = new TypeError(`The "original" argument must be of type function. Received ${typeof fn}`);
    e.code = "ERR_INVALID_ARG_TYPE";
    throw e;
  }
  if (fn[customPromisify]) return fn[customPromisify];
  function wrapped(...args) {
    return new Promise((resolve, reject) => {
      fn.call(this, ...args, (err, ...values) => {
        if (err) reject(err);
        else resolve(values[0]);
      });
    });
  }
  Object.setPrototypeOf(wrapped, Object.getPrototypeOf(fn));
  Object.defineProperties(wrapped, Object.getOwnPropertyDescriptors(fn));
  return wrapped;
}
promisify.custom = customPromisify;

export function callbackify(fn) {
  return function (...args) {
    const cb = args.pop();
    fn.apply(this, args).then(
      (v) => queueMicrotask(() => cb(null, v)),
      (e) => queueMicrotask(() => cb(e ?? new Error("Promise was rejected with a falsy value"))),
    );
  };
}

export function inherits(ctor, superCtor) {
  Object.defineProperty(ctor, "super_", { value: superCtor, writable: true, configurable: true });
  Object.setPrototypeOf(ctor.prototype, superCtor.prototype);
}

export function deprecate(fn, msg, code) {
  let warned = false;
  return function (...args) {
    if (!warned) {
      warned = true;
      console.warn(`${code ? `[${code}] ` : ""}DeprecationWarning: ${msg}`);
    }
    return fn.apply(this, args);
  };
}

export function debuglog() {
  const f = () => {};
  f.enabled = false;
  return f;
}
export const debug = debuglog;

export function stripVTControlCharacters(s) {
  // deno-lint-ignore no-control-regex
  return String(s).replace(/\u001b\[[0-9;?]*[ -\/]*[@-~]/g, "");
}

export function isDeepStrictEqual(a, b) {
  return deepEqual(a, b, true, new Map());
}

/** Structural equality; `strict` compares with `Object.is` and checks prototypes. */
export function deepEqual(a, b, strict, memo) {
  if (strict ? Object.is(a, b) : a == b || (a !== a && b !== b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (strict && Object.getPrototypeOf(a) !== Object.getPrototypeOf(b)) return false;
  if (tag(a) !== tag(b)) return false;
  if (memo.get(a) === b) return true;
  memo.set(a, b);
  if (a instanceof Date) return a.getTime() === b.getTime();
  if (a instanceof RegExp) return String(a) === String(b);
  if (a instanceof Error && (a.message !== b.message || a.name !== b.name)) return false;
  if (ArrayBuffer.isView(a)) {
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) if (!Object.is(a[i], b[i]) && a[i] !== b[i]) return false;
    return true;
  }
  if (a instanceof Map) {
    if (a.size !== b.size) return false;
    for (const [k, v] of a) {
      if (!b.has(k) || !deepEqual(v, b.get(k), strict, memo)) return false;
    }
    return true;
  }
  if (a instanceof Set) {
    if (a.size !== b.size) return false;
    outer: for (const v of a) {
      if (b.has(v)) continue;
      if (typeof v === "object") {
        for (const w of b) if (deepEqual(v, w, strict, memo)) continue outer;
      }
      return false;
    }
    return true;
  }
  const ka = Object.keys(a);
  const kb = Object.keys(b);
  if (ka.length !== kb.length) return false;
  for (const k of ka) {
    if (!Object.prototype.hasOwnProperty.call(b, k) || !deepEqual(a[k], b[k], strict, memo)) return false;
  }
  return true;
}

export function parseArgs() {
  const e = new Error("util.parseArgs is not supported on rt");
  e.code = "ERR_NOT_SUPPORTED_ON_RT";
  throw e;
}

export function toUSVString(s) {
  return String(s).toWellFormed();
}

export default {
  TextEncoder: globalThis.TextEncoder,
  TextDecoder: globalThis.TextDecoder,
  types,
  inspect,
  format,
  promisify,
  callbackify,
  inherits,
  deprecate,
  debuglog,
  debug,
  stripVTControlCharacters,
  isDeepStrictEqual,
  isArray,
  isBoolean,
  isNull,
  isNullOrUndefined,
  isNumber,
  isString,
  isSymbol,
  isUndefined,
  isRegExp,
  isObject,
  isDate,
  isError,
  isFunction,
  isPrimitive,
  parseArgs,
  toUSVString,
};
