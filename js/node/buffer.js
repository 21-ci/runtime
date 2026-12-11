// node:buffer — a Uint8Array-backed Buffer (curated subset of Node's API).

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");
const utf16Decoder = new TextDecoder("utf-16le");

export const kMaxLength = 2 ** 32;
export const INSPECT_MAX_BYTES = 50;
export const constants = { MAX_LENGTH: kMaxLength, MAX_STRING_LENGTH: 2 ** 29 - 24 };

function notEncoding(enc) {
  const e = new TypeError(`Unknown encoding: ${enc}`);
  e.code = "ERR_UNKNOWN_ENCODING";
  return e;
}

function normEnc(enc) {
  if (enc === undefined || enc === null) return "utf8";
  switch (String(enc).toLowerCase()) {
    case "utf8":
    case "utf-8":
      return "utf8";
    case "hex":
      return "hex";
    case "base64":
      return "base64";
    case "base64url":
      return "base64url";
    case "latin1":
    case "binary":
      return "latin1";
    case "ascii":
      return "ascii";
    case "ucs2":
    case "ucs-2":
    case "utf16le":
    case "utf-16le":
      return "utf16le";
    default:
      throw notEncoding(enc);
  }
}

function bytesToBinary(u8) {
  let out = "";
  for (let i = 0; i < u8.length; i += 0x8000) {
    out += String.fromCharCode.apply(null, u8.subarray(i, i + 0x8000));
  }
  return out;
}

function base64Decode(str) {
  let s = str.replace(/-/g, "+").replace(/_/g, "/").replace(/[^A-Za-z0-9+/]/g, "");
  while (s.length % 4 !== 0) {
    if (s.length % 4 === 1) s = s.slice(0, -1);
    else s += "=";
  }
  const bin = globalAtob(s);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function encode(str, enc) {
  switch (normEnc(enc)) {
    case "utf8":
      return textEncoder.encode(str);
    case "hex": {
      const n = str.length >> 1;
      const out = new Uint8Array(n);
      let i = 0;
      for (; i < n; i++) {
        const b = parseInt(str.substr(i * 2, 2), 16);
        if (Number.isNaN(b) || !/^[0-9a-fA-F]{2}$/.test(str.substr(i * 2, 2))) break;
        out[i] = b;
      }
      return i === n ? out : out.subarray(0, i);
    }
    case "base64":
    case "base64url":
      return base64Decode(str);
    case "latin1":
    case "ascii": {
      const out = new Uint8Array(str.length);
      for (let i = 0; i < str.length; i++) out[i] = str.charCodeAt(i) & 0xff;
      return out;
    }
    case "utf16le": {
      const out = new Uint8Array(str.length * 2);
      for (let i = 0; i < str.length; i++) {
        const c = str.charCodeAt(i);
        out[i * 2] = c & 0xff;
        out[i * 2 + 1] = c >> 8;
      }
      return out;
    }
  }
}

function decode(u8, enc) {
  switch (normEnc(enc)) {
    case "utf8":
      return textDecoder.decode(u8);
    case "hex": {
      let s = "";
      for (let i = 0; i < u8.length; i++) s += (u8[i] < 16 ? "0" : "") + u8[i].toString(16);
      return s;
    }
    case "base64":
      return globalBtoa(bytesToBinary(u8));
    case "base64url":
      return globalBtoa(bytesToBinary(u8)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    case "latin1":
      return bytesToBinary(u8);
    case "ascii":
      return bytesToBinary(u8.map((b) => b & 0x7f));
    case "utf16le":
      return utf16Decoder.decode(u8.subarray(0, u8.length - (u8.length % 2)));
  }
}

function checkSize(n) {
  if (typeof n !== "number") {
    const e = new TypeError(`The "size" argument must be of type number. Received ${typeof n}`);
    e.code = "ERR_INVALID_ARG_TYPE";
    throw e;
  }
  if (!(n >= 0 && n <= kMaxLength)) {
    const e = new RangeError(`The value of "size" is out of range. Received ${n}`);
    e.code = "ERR_OUT_OF_RANGE";
    throw e;
  }
}

function rangeError(name, value) {
  const e = new RangeError(`The value of "${name}" is out of range. Received ${value}`);
  e.code = "ERR_OUT_OF_RANGE";
  return e;
}

function checkOffset(buf, offset, size) {
  if (offset === undefined) offset = 0;
  if (typeof offset !== "number" || !Number.isInteger(offset)) throw rangeError("offset", offset);
  if (offset < 0 || offset + size > buf.length) throw rangeError("offset", offset);
  return offset;
}

export class Buffer extends Uint8Array {
  constructor(a, b, c) {
    super(a, b, c);
  }

  static get [Symbol.species]() {
    return Buffer;
  }

  static alloc(size, fill, enc) {
    checkSize(size);
    const b = new Buffer(size);
    if (fill !== undefined && fill !== 0) b.fill(fill, 0, size, enc);
    return b;
  }
  static allocUnsafe(size) {
    checkSize(size);
    return new Buffer(size);
  }
  static allocUnsafeSlow(size) {
    return Buffer.allocUnsafe(size);
  }

  static from(value, a, b) {
    if (typeof value === "string") {
      const bytes = encode(value, a);
      const out = new Buffer(bytes.length);
      out.set(bytes);
      return out;
    }
    if (value instanceof ArrayBuffer || (typeof SharedArrayBuffer !== "undefined" && value instanceof SharedArrayBuffer)) {
      const off = a === undefined ? 0 : a;
      return new Buffer(value, off, b === undefined ? value.byteLength - off : b);
    }
    if (ArrayBuffer.isView(value)) {
      const out = new Buffer(value.byteLength);
      out.set(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
      return out;
    }
    if (Array.isArray(value)) {
      const out = new Buffer(value.length);
      for (let i = 0; i < value.length; i++) out[i] = value[i] & 0xff;
      return out;
    }
    if (value !== null && typeof value === "object") {
      if (value.type === "Buffer" && Array.isArray(value.data)) return Buffer.from(value.data);
      if (typeof value.length === "number") return Buffer.from(Array.from(value));
      const prim = typeof value.valueOf === "function" ? value.valueOf() : value;
      if (prim !== value && prim != null) return Buffer.from(prim, a, b);
    }
    const e = new TypeError(
      "The first argument must be of type string or an instance of Buffer, ArrayBuffer, or Array or an Array-like Object.",
    );
    e.code = "ERR_INVALID_ARG_TYPE";
    throw e;
  }

  static isBuffer(b) {
    return b instanceof Buffer;
  }
  static isEncoding(enc) {
    try {
      normEnc(enc);
      return typeof enc === "string";
    } catch {
      return false;
    }
  }

  static byteLength(value, enc) {
    if (typeof value === "string") return encode(value, enc).length;
    if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) return value.byteLength;
    const e = new TypeError("The first argument must be of type string or an instance of Buffer or ArrayBuffer.");
    e.code = "ERR_INVALID_ARG_TYPE";
    throw e;
  }

  static concat(list, totalLength) {
    if (!Array.isArray(list)) {
      const e = new TypeError('The "list" argument must be an instance of Array.');
      e.code = "ERR_INVALID_ARG_TYPE";
      throw e;
    }
    if (totalLength === undefined) totalLength = list.reduce((n, b) => n + b.length, 0);
    const out = Buffer.alloc(totalLength);
    let pos = 0;
    for (const b of list) {
      if (pos >= totalLength) break;
      const chunk = b.length > totalLength - pos ? b.subarray(0, totalLength - pos) : b;
      out.set(chunk, pos);
      pos += chunk.length;
    }
    return out;
  }

  static compare(a, b) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i] ? -1 : 1;
    }
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
  }

  get parent() {
    return this.buffer;
  }
  get offset() {
    return this.byteOffset;
  }

  toString(enc, start = 0, end = this.length) {
    start = Math.max(0, start | 0);
    end = Math.min(this.length, end);
    if (end <= start) return "";
    return decode(start === 0 && end === this.length ? this : this.subarray(start, end), enc);
  }
  toLocaleString(enc, s, e) {
    return this.toString(enc, s, e);
  }

  toJSON() {
    return { type: "Buffer", data: Array.from(this) };
  }

  equals(other) {
    if (!(other instanceof Uint8Array)) {
      const e = new TypeError('The "otherBuffer" argument must be an instance of Buffer or Uint8Array.');
      e.code = "ERR_INVALID_ARG_TYPE";
      throw e;
    }
    return Buffer.compare(this, other) === 0;
  }

  compare(other, ts = 0, te = other.length, ss = 0, se = this.length) {
    return Buffer.compare(this.subarray(ss, se), other.subarray(ts, te));
  }

  copy(target, targetStart = 0, sourceStart = 0, sourceEnd = this.length) {
    sourceEnd = Math.min(sourceEnd, this.length);
    const n = Math.max(0, Math.min(sourceEnd - sourceStart, target.length - targetStart));
    if (n > 0) target.set(this.subarray(sourceStart, sourceStart + n), targetStart);
    return n;
  }

  slice(start, end) {
    return this.subarray(start, end);
  }

  fill(value, start = 0, end = this.length, enc) {
    if (typeof start === "string") {
      enc = start;
      start = 0;
      end = this.length;
    } else if (typeof end === "string") {
      enc = end;
      end = this.length;
    }
    if (typeof value === "string") {
      const bytes = encode(value, enc);
      if (bytes.length === 0) return super.fill(0, start, end);
      for (let i = start, j = 0; i < end; i++, j++) this[i] = bytes[j % bytes.length];
      return this;
    }
    if (value instanceof Uint8Array) {
      for (let i = start, j = 0; i < end; i++, j++) this[i] = value[j % value.length];
      return this;
    }
    return super.fill(value & 0xff, start, end);
  }

  write(str, offset = 0, length, enc) {
    if (typeof offset === "string") {
      enc = offset;
      offset = 0;
      length = undefined;
    } else if (typeof length === "string") {
      enc = length;
      length = undefined;
    }
    const bytes = encode(str, enc);
    const n = Math.min(bytes.length, this.length - offset, length === undefined ? Infinity : length);
    this.set(bytes.subarray(0, n), offset);
    return n;
  }

  indexOf(value, byteOffset = 0, enc) {
    if (typeof byteOffset === "string") {
      enc = byteOffset;
      byteOffset = 0;
    }
    if (byteOffset < 0) byteOffset = Math.max(0, this.length + byteOffset);
    if (typeof value === "number") return super.indexOf(value & 0xff, byteOffset);
    const needle = typeof value === "string" ? encode(value, enc) : value;
    if (needle.length === 0) return Math.min(byteOffset, this.length);
    outer: for (let i = byteOffset; i <= this.length - needle.length; i++) {
      for (let j = 0; j < needle.length; j++) if (this[i + j] !== needle[j]) continue outer;
      return i;
    }
    return -1;
  }
  lastIndexOf(value, byteOffset = this.length, enc) {
    if (typeof value === "number") return super.lastIndexOf(value & 0xff, byteOffset);
    const needle = typeof value === "string" ? encode(value, enc) : value;
    for (let i = Math.min(byteOffset, this.length - needle.length); i >= 0; i--) {
      let ok = true;
      for (let j = 0; j < needle.length; j++) {
        if (this[i + j] !== needle[j]) {
          ok = false;
          break;
        }
      }
      if (ok) return i;
    }
    return -1;
  }
  includes(value, byteOffset, enc) {
    return this.indexOf(value, byteOffset, enc) !== -1;
  }

  swap16() {
    if (this.length % 2) throw new RangeError("Buffer size must be a multiple of 16-bits");
    for (let i = 0; i < this.length; i += 2) [this[i], this[i + 1]] = [this[i + 1], this[i]];
    return this;
  }
  swap32() {
    if (this.length % 4) throw new RangeError("Buffer size must be a multiple of 32-bits");
    for (let i = 0; i < this.length; i += 4) {
      [this[i], this[i + 3]] = [this[i + 3], this[i]];
      [this[i + 1], this[i + 2]] = [this[i + 2], this[i + 1]];
    }
    return this;
  }

  _view() {
    return new DataView(this.buffer, this.byteOffset, this.byteLength);
  }
}

// Numeric readers and writers: name, DataView method, byte size.
const NUMERIC = [
  ["UInt8", "Uint8", 1],
  ["Int8", "Int8", 1],
  ["UInt16", "Uint16", 2],
  ["Int16", "Int16", 2],
  ["UInt32", "Uint32", 4],
  ["Int32", "Int32", 4],
  ["Float", "Float32", 4],
  ["Double", "Float64", 8],
  ["BigUInt64", "BigUint64", 8],
  ["BigInt64", "BigInt64", 8],
];
for (const [name, dv, size] of NUMERIC) {
  const ends = size === 1 ? [""] : ["LE", "BE"];
  for (const end of ends) {
    const little = end === "LE";
    const read = function (offset) {
      offset = checkOffset(this, offset, size);
      return this._view()[`get${dv}`](offset, little);
    };
    const write = function (value, offset) {
      offset = checkOffset(this, offset, size);
      this._view()[`set${dv}`](offset, value, little);
      return offset + size;
    };
    Buffer.prototype[`read${name}${end}`] = read;
    Buffer.prototype[`write${name}${end}`] = write;
    if (name.includes("UInt")) {
      Buffer.prototype[`read${name.replace("UInt", "Uint")}${end}`] = read;
      Buffer.prototype[`write${name.replace("UInt", "Uint")}${end}`] = write;
    }
  }
}

Buffer.poolSize = 8192;

export const SlowBuffer = Buffer;
export function isUtf8(input) {
  try {
    new TextDecoder("utf-8", { fatal: true }).decode(input);
    return true;
  } catch {
    return false;
  }
}
export function isAscii(input) {
  return input.every((b) => b < 0x80);
}
export function transcode(source, from, to) {
  return Buffer.from(decode(source, from), to);
}
export const Blob = globalThis.Blob;
export const File = globalThis.File;
const globalAtob = globalThis.atob;
const globalBtoa = globalThis.btoa;
export { globalAtob as atob, globalBtoa as btoa };

export default { Buffer, SlowBuffer, kMaxLength, constants, INSPECT_MAX_BYTES, isUtf8, isAscii, transcode, Blob, atob: globalAtob, btoa: globalBtoa };
