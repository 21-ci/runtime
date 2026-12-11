// node:crypto — a subset over WebCrypto: random values, synchronous hashes (md5, sha1, sha256,
// sha384, sha512 — computed in JS because `crypto.subtle.digest` is asynchronous), HMAC,
// `timingSafeEqual`, `pbkdf2`/`hkdf`/`webcrypto`. Ciphers, signing keys and `KeyObject` are not
// provided; use `crypto.subtle` for those.

import { Buffer } from "node:buffer";

const wc = globalThis.crypto;
export const webcrypto = wc;
export const subtle = wc.subtle;

function err(code, msg, Ctor = Error) {
  const e = new Ctor(msg);
  e.code = code;
  return e;
}

export function getRandomValues(a) {
  return wc.getRandomValues(a);
}
export function randomUUID() {
  return wc.randomUUID();
}
export function randomBytes(size, cb) {
  if (typeof size !== "number" || size < 0 || size > 2 ** 31 - 1) {
    throw err("ERR_OUT_OF_RANGE", `The value of "size" is out of range. Received ${size}`, RangeError);
  }
  const out = Buffer.alloc(size);
  for (let i = 0; i < size; i += 65536) wc.getRandomValues(out.subarray(i, Math.min(size, i + 65536)));
  if (typeof cb === "function") {
    queueMicrotask(() => cb(null, out));
    return undefined;
  }
  return out;
}
export function randomFillSync(buf, offset = 0, size) {
  const view = new Uint8Array(buf.buffer ?? buf, (buf.byteOffset ?? 0) + offset, size ?? (buf.byteLength ?? buf.length) - offset);
  for (let i = 0; i < view.length; i += 65536) wc.getRandomValues(view.subarray(i, Math.min(view.length, i + 65536)));
  return buf;
}
export function randomFill(buf, offset, size, cb) {
  if (typeof offset === "function") {
    cb = offset;
    offset = 0;
    size = undefined;
  } else if (typeof size === "function") {
    cb = size;
    size = undefined;
  }
  randomFillSync(buf, offset, size);
  queueMicrotask(() => cb(null, buf));
}
export function randomInt(min, max, cb) {
  if (max === undefined || typeof max === "function") {
    cb = max;
    max = min;
    min = 0;
  }
  if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || max <= min) {
    throw err("ERR_OUT_OF_RANGE", `The value of "max" is out of range. Received ${max}`, RangeError);
  }
  const range = max - min;
  const limit = Math.floor(2 ** 48 / range) * range;
  let n;
  const b = new Uint8Array(6);
  do {
    wc.getRandomValues(b);
    n = 0;
    for (const x of b) n = n * 256 + x;
  } while (n >= limit);
  const v = min + (n % range);
  if (typeof cb === "function") {
    queueMicrotask(() => cb(null, v));
    return undefined;
  }
  return v;
}

export function timingSafeEqual(a, b) {
  if (a.byteLength !== b.byteLength) {
    throw err("ERR_CRYPTO_TIMING_SAFE_EQUAL_LENGTH", "Input buffers must have the same byte length", RangeError);
  }
  const x = new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
  const y = new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
  let d = 0;
  for (let i = 0; i < x.length; i++) d |= x[i] ^ y[i];
  return d === 0;
}

// ---- hashes ------------------------------------------------------------------------------------

const rotl = (x, n) => (x << n) | (x >>> (32 - n));
const rotr = (x, n) => (x >>> n) | (x << (32 - n));

/** Streaming base: buffers input and processes it in `block`-byte blocks. */
class BlockHash {
  constructor(block) {
    this.block = block;
    this.buf = new Uint8Array(block);
    this.fill = 0;
    this.total = 0;
  }
  update(data) {
    const n = data.length;
    this.total += n;
    let i = 0;
    if (this.fill > 0) {
      const take = Math.min(this.block - this.fill, n);
      this.buf.set(data.subarray(0, take), this.fill);
      this.fill += take;
      i = take;
      if (this.fill === this.block) {
        this.process(this.buf, 0);
        this.fill = 0;
      }
    }
    for (; i + this.block <= n; i += this.block) this.process(data, i);
    if (i < n) {
      this.buf.set(data.subarray(i), 0);
      this.fill = n - i;
    }
  }
  /** Pads with 0x80, zeros and the bit length (`lenBytes` wide), big or little endian. */
  finish(lenBytes, little) {
    const padLen = (this.block - ((this.total + 1 + lenBytes) % this.block)) % this.block;
    const tail = new Uint8Array(1 + padLen + lenBytes);
    tail[0] = 0x80;
    const bits = BigInt(this.total) * 8n;
    for (let i = 0; i < 8; i++) {
      const byte = Number((bits >> BigInt(8 * i)) & 0xffn);
      if (little) tail[tail.length - lenBytes + i] = byte;
      else tail[tail.length - 1 - i] = byte;
    }
    const total = this.total;
    this.update(tail);
    this.total = total;
  }
}

class Md5 extends BlockHash {
  static S = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21];
  static K = Array.from({ length: 64 }, (_, i) => Math.floor(Math.abs(Math.sin(i + 1)) * 2 ** 32) >>> 0);
  constructor() {
    super(64);
    this.h = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
  }
  process(d, o) {
    const m = new Uint32Array(16);
    for (let i = 0; i < 16; i++) m[i] = d[o + i * 4] | (d[o + i * 4 + 1] << 8) | (d[o + i * 4 + 2] << 16) | (d[o + i * 4 + 3] << 24);
    let [a, b, c, dd] = this.h;
    for (let i = 0; i < 64; i++) {
      let f, g;
      if (i < 16) {
        f = (b & c) | (~b & dd);
        g = i;
      } else if (i < 32) {
        f = (dd & b) | (~dd & c);
        g = (5 * i + 1) % 16;
      } else if (i < 48) {
        f = b ^ c ^ dd;
        g = (3 * i + 5) % 16;
      } else {
        f = c ^ (b | ~dd);
        g = (7 * i) % 16;
      }
      const t = dd;
      dd = c;
      c = b;
      b = (b + rotl((a + f + Md5.K[i] + m[g]) | 0, Md5.S[(i >> 4) * 4 + (i % 4)])) | 0;
      a = t;
    }
    this.h = [(this.h[0] + a) | 0, (this.h[1] + b) | 0, (this.h[2] + c) | 0, (this.h[3] + dd) | 0];
  }
  digest() {
    this.finish(8, true);
    const out = new Uint8Array(16);
    this.h.forEach((v, i) => {
      for (let j = 0; j < 4; j++) out[i * 4 + j] = (v >>> (8 * j)) & 0xff;
    });
    return out;
  }
}

class Sha1 extends BlockHash {
  constructor() {
    super(64);
    this.h = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
  }
  process(d, o) {
    const w = new Uint32Array(80);
    for (let i = 0; i < 16; i++) w[i] = (d[o + i * 4] << 24) | (d[o + i * 4 + 1] << 16) | (d[o + i * 4 + 2] << 8) | d[o + i * 4 + 3];
    for (let i = 16; i < 80; i++) w[i] = rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    let [a, b, c, dd, e] = this.h;
    for (let i = 0; i < 80; i++) {
      let f, k;
      if (i < 20) {
        f = (b & c) | (~b & dd);
        k = 0x5a827999;
      } else if (i < 40) {
        f = b ^ c ^ dd;
        k = 0x6ed9eba1;
      } else if (i < 60) {
        f = (b & c) | (b & dd) | (c & dd);
        k = 0x8f1bbcdc;
      } else {
        f = b ^ c ^ dd;
        k = 0xca62c1d6;
      }
      const t = (rotl(a, 5) + f + e + k + w[i]) | 0;
      e = dd;
      dd = c;
      c = rotl(b, 30);
      b = a;
      a = t;
    }
    this.h = [(this.h[0] + a) | 0, (this.h[1] + b) | 0, (this.h[2] + c) | 0, (this.h[3] + dd) | 0, (this.h[4] + e) | 0];
  }
  digest() {
    this.finish(8, false);
    return words32(this.h);
  }
}

function words32(h) {
  const out = new Uint8Array(h.length * 4);
  h.forEach((v, i) => {
    out[i * 4] = v >>> 24;
    out[i * 4 + 1] = (v >>> 16) & 0xff;
    out[i * 4 + 2] = (v >>> 8) & 0xff;
    out[i * 4 + 3] = v & 0xff;
  });
  return out;
}

const K256 = Uint32Array.from(
  "428a2f98 71374491 b5c0fbcf e9b5dba5 3956c25b 59f111f1 923f82a4 ab1c5ed5 d807aa98 12835b01 243185be 550c7dc3 72be5d74 80deb1fe 9bdc06a7 c19bf174 e49b69c1 efbe4786 0fc19dc6 240ca1cc 2de92c6f 4a7484aa 5cb0a9dc 76f988da 983e5152 a831c66d b00327c8 bf597fc7 c6e00bf3 d5a79147 06ca6351 14292967 27b70a85 2e1b2138 4d2c6dfc 53380d13 650a7354 766a0abb 81c2c92e 92722c85 a2bfe8a1 a81a664b c24b8b70 c76c51a3 d192e819 d6990624 f40e3585 106aa070 19a4c116 1e376c08 2748774c 34b0bcb5 391c0cb3 4ed8aa4a 5b9cca4f 682e6ff3 748f82ee 78a5636f 84c87814 8cc70208 90befffa a4506ceb bef9a3f7 c67178f2"
    .split(" ")
    .map((x) => parseInt(x, 16)),
);

class Sha256 extends BlockHash {
  constructor() {
    super(64);
    this.h = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  }
  process(d, o) {
    const w = new Uint32Array(64);
    for (let i = 0; i < 16; i++) w[i] = (d[o + i * 4] << 24) | (d[o + i * 4 + 1] << 16) | (d[o + i * 4 + 2] << 8) | d[o + i * 4 + 3];
    for (let i = 16; i < 64; i++) {
      const s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let [a, b, c, dd, e, f, g, h] = this.h;
    for (let i = 0; i < 64; i++) {
      const S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      const ch = (e & f) ^ (~e & g);
      const t1 = (h + S1 + ch + K256[i] + w[i]) | 0;
      const S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) | 0;
      h = g;
      g = f;
      f = e;
      e = (dd + t1) | 0;
      dd = c;
      c = b;
      b = a;
      a = (t1 + t2) | 0;
    }
    const v = [a, b, c, dd, e, f, g, h];
    this.h = this.h.map((x, i) => (x + v[i]) | 0);
  }
  digest() {
    this.finish(8, false);
    return words32(this.h);
  }
}

const K512 = (
  "428a2f98d728ae22 7137449123ef65cd b5c0fbcfec4d3b2f e9b5dba58189dbbc 3956c25bf348b538 59f111f1b605d019 923f82a4af194f9b ab1c5ed5da6d8118 d807aa98a3030242 12835b0145706fbe 243185be4ee4b28c 550c7dc3d5ffb4e2 72be5d74f27b896f 80deb1fe3b1696b1 9bdc06a725c71235 c19bf174cf692694 e49b69c19ef14ad2 efbe4786384f25e3 0fc19dc68b8cd5b5 240ca1cc77ac9c65 2de92c6f592b0275 4a7484aa6ea6e483 5cb0a9dcbd41fbd4 76f988da831153b5 983e5152ee66dfab a831c66d2db43210 b00327c898fb213f bf597fc7beef0ee4 c6e00bf33da88fc2 d5a79147930aa725 06ca6351e003826f 142929670a0e6e70 27b70a8546d22ffc 2e1b21385c26c926 4d2c6dfc5ac42aed 53380d139d95b3df 650a73548baf63de 766a0abb3c77b2a8 81c2c92e47edaee6 92722c851482353b a2bfe8a14cf10364 a81a664bbc423001 c24b8b70d0f89791 c76c51a30654be30 d192e819d6ef5218 d69906245565a910 f40e35855771202a 106aa07032bbd1b8 19a4c116b8d2d0c8 1e376c085141ab53 2748774cdf8eeb99 34b0bcb5e19b48a8 391c0cb3c5c95a63 4ed8aa4ae3418acb 5b9cca4f7763e373 682e6ff3d6b2b8a3 748f82ee5defb2fc 78a5636f43172f60 84c87814a1f0ab72 8cc702081a6439ec 90befffa23631e28 a4506cebde82bde9 bef9a3f7b2c67915 c67178f2e372532b ca273eceea26619c d186b8c721c0c207 eada7dd6cde0eb1e f57d4f7fee6ed178 06f067aa72176fba 0a637dc5a2c898a6 113f9804bef90dae 1b710b35131c471b 28db77f523047d84 32caab7b40c72493 3c9ebe0a15c9bebc 431d67c49c100d4c 4cc5d4becb3e42b6 597f299cfc657e2a 5fcb6fab3ad6faec 6c44198c4a475817"
)
  .split(" ")
  .map((x) => BigInt(`0x${x}`));

const M64 = (1n << 64n) - 1n;
const rotr64 = (x, n) => ((x >> BigInt(n)) | (x << BigInt(64 - n))) & M64;

class Sha512 extends BlockHash {
  constructor(init, outBytes) {
    super(128);
    this.outBytes = outBytes;
    this.h = init;
  }
  process(d, o) {
    const w = new Array(80);
    for (let i = 0; i < 16; i++) {
      let v = 0n;
      for (let j = 0; j < 8; j++) v = (v << 8n) | BigInt(d[o + i * 8 + j]);
      w[i] = v;
    }
    for (let i = 16; i < 80; i++) {
      const s0 = rotr64(w[i - 15], 1) ^ rotr64(w[i - 15], 8) ^ (w[i - 15] >> 7n);
      const s1 = rotr64(w[i - 2], 19) ^ rotr64(w[i - 2], 61) ^ (w[i - 2] >> 6n);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) & M64;
    }
    let [a, b, c, dd, e, f, g, h] = this.h;
    for (let i = 0; i < 80; i++) {
      const S1 = rotr64(e, 14) ^ rotr64(e, 18) ^ rotr64(e, 41);
      const ch = (e & f) ^ (~e & M64 & g);
      const t1 = (h + S1 + ch + K512[i] + w[i]) & M64;
      const S0 = rotr64(a, 28) ^ rotr64(a, 34) ^ rotr64(a, 39);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) & M64;
      h = g;
      g = f;
      f = e;
      e = (dd + t1) & M64;
      dd = c;
      c = b;
      b = a;
      a = (t1 + t2) & M64;
    }
    const v = [a, b, c, dd, e, f, g, h];
    this.h = this.h.map((x, i) => (x + v[i]) & M64);
  }
  digest() {
    this.finish(16, false);
    const out = new Uint8Array(64);
    this.h.forEach((v, i) => {
      for (let j = 0; j < 8; j++) out[i * 8 + j] = Number((v >> BigInt(56 - 8 * j)) & 0xffn);
    });
    return out.subarray(0, this.outBytes);
  }
}

const ALGOS = {
  md5: { make: () => new Md5(), block: 64, size: 16 },
  sha1: { make: () => new Sha1(), block: 64, size: 20 },
  sha256: { make: () => new Sha256(), block: 64, size: 32 },
  sha384: {
    make: () =>
      new Sha512(
        [0xcbbb9d5dc1059ed8n, 0x629a292a367cd507n, 0x9159015a3070dd17n, 0x152fecd8f70e5939n, 0x67332667ffc00b31n, 0x8eb44a8768581511n, 0xdb0c2e0d64f98fa7n, 0x47b5481dbefa4fa4n],
        48,
      ),
    block: 128,
    size: 48,
  },
  sha512: {
    make: () =>
      new Sha512(
        [0x6a09e667f3bcc908n, 0xbb67ae8584caa73bn, 0x3c6ef372fe94f82bn, 0xa54ff53a5f1d36f1n, 0x510e527fade682d1n, 0x9b05688c2b3e6c1fn, 0x1f83d9abfb41bd6bn, 0x5be0cd19137e2179n],
        64,
      ),
    block: 128,
    size: 64,
  },
};

function algo(name) {
  const key = String(name).toLowerCase().replace("-", "");
  const a = ALGOS[key];
  if (!a) throw err("ERR_CRYPTO_INVALID_DIGEST", `Digest method not supported: ${name}`);
  return a;
}

export function getHashes() {
  return Object.keys(ALGOS);
}

function bytesOf(data, enc) {
  if (typeof data === "string") return Buffer.from(data, enc);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  throw err("ERR_INVALID_ARG_TYPE", 'The "data" argument must be of type string or an instance of Buffer, TypedArray, or DataView.', TypeError);
}

function output(bytes, enc) {
  const b = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return enc === undefined || enc === "buffer" ? Buffer.from(b) : b.toString(enc);
}

export class Hash {
  constructor(algorithm) {
    this._a = algo(algorithm);
    this._h = this._a.make();
    this._done = false;
  }
  update(data, enc) {
    if (this._done) throw err("ERR_CRYPTO_HASH_FINALIZED", "Digest already called");
    this._h.update(bytesOf(data, enc));
    return this;
  }
  digest(enc) {
    if (this._done) throw err("ERR_CRYPTO_HASH_FINALIZED", "Digest already called");
    this._done = true;
    return output(this._h.digest(), enc);
  }
  copy() {
    if (this._done) throw err("ERR_CRYPTO_HASH_FINALIZED", "Digest already called");
    const c = Object.create(Hash.prototype);
    c._a = this._a;
    c._done = false;
    c._h = Object.assign(Object.create(Object.getPrototypeOf(this._h)), this._h, { buf: this._h.buf.slice(), h: this._h.h.slice() });
    return c;
  }
}

export function createHash(algorithm) {
  return new Hash(algorithm);
}

export class Hmac {
  constructor(algorithm, key) {
    const a = algo(algorithm);
    let k = bytesOf(key);
    if (k.length > a.block) {
      const h = a.make();
      h.update(k);
      k = h.digest();
    }
    const kb = new Uint8Array(a.block);
    kb.set(k);
    this._a = a;
    this._opad = kb.map((b) => b ^ 0x5c);
    this._inner = a.make();
    this._inner.update(kb.map((b) => b ^ 0x36));
    this._done = false;
  }
  update(data, enc) {
    if (this._done) throw err("ERR_CRYPTO_HASH_FINALIZED", "Digest already called");
    this._inner.update(bytesOf(data, enc));
    return this;
  }
  digest(enc) {
    if (this._done) throw err("ERR_CRYPTO_HASH_FINALIZED", "Digest already called");
    this._done = true;
    const inner = this._inner.digest();
    const outer = this._a.make();
    outer.update(this._opad);
    outer.update(inner);
    return output(outer.digest(), enc);
  }
}

export function createHmac(algorithm, key) {
  return new Hmac(algorithm, key);
}

export function hash(algorithm, data, enc = "hex") {
  return createHash(algorithm).update(data).digest(enc);
}

// ---- key derivation over WebCrypto -------------------------------------------------------------

const SUBTLE_HASH = { md5: null, sha1: "SHA-1", sha256: "SHA-256", sha384: "SHA-384", sha512: "SHA-512" };

export function pbkdf2(password, salt, iterations, keylen, digest, cb) {
  const name = SUBTLE_HASH[String(digest).toLowerCase().replace("-", "")];
  if (!name) throw err("ERR_CRYPTO_INVALID_DIGEST", `Invalid digest: ${digest}`, TypeError);
  subtle
    .importKey("raw", bytesOf(password), "PBKDF2", false, ["deriveBits"])
    .then((k) => subtle.deriveBits({ name: "PBKDF2", hash: name, salt: bytesOf(salt), iterations }, k, keylen * 8))
    .then(
      (bits) => cb(null, Buffer.from(bits)),
      (e) => cb(e),
    );
}

export function hkdf(digest, ikm, salt, info, keylen, cb) {
  const name = SUBTLE_HASH[String(digest).toLowerCase().replace("-", "")];
  if (!name) throw err("ERR_CRYPTO_INVALID_DIGEST", `Invalid digest: ${digest}`, TypeError);
  subtle
    .importKey("raw", bytesOf(ikm), "HKDF", false, ["deriveBits"])
    .then((k) => subtle.deriveBits({ name: "HKDF", hash: name, salt: bytesOf(salt), info: bytesOf(info) }, k, keylen * 8))
    .then(
      (bits) => cb(null, bits),
      (e) => cb(e),
    );
}

export const constants = {};

export default {
  webcrypto,
  subtle,
  getRandomValues,
  randomUUID,
  randomBytes,
  randomFill,
  randomFillSync,
  randomInt,
  timingSafeEqual,
  getHashes,
  createHash,
  createHmac,
  hash,
  Hash,
  Hmac,
  pbkdf2,
  hkdf,
  constants,
};
