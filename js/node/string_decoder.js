// node:string_decoder — incremental decoding of utf8 (and the single-pass encodings).

import { Buffer } from "node:buffer";

export class StringDecoder {
  constructor(encoding = "utf8") {
    this.encoding = String(encoding).toLowerCase().replace("-", "");
    if (!Buffer.isEncoding(this.encoding)) {
      const e = new TypeError(`Unknown encoding: ${encoding}`);
      e.code = "ERR_UNKNOWN_ENCODING";
      throw e;
    }
    this._dec = this.encoding === "utf8" ? new TextDecoder("utf-8") : null;
  }

  write(chunk) {
    if (typeof chunk === "string") return chunk;
    if (this._dec) return this._dec.decode(chunk, { stream: true });
    return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength).toString(this.encoding);
  }

  end(chunk) {
    let out = chunk === undefined ? "" : this.write(chunk);
    if (this._dec) out += this._dec.decode();
    return out;
  }
}

export default { StringDecoder };
