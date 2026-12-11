// node:zlib — callback and promise-free async gzip/deflate over CompressionStream.
// The synchronous variants (`gzipSync`, ...) are not available.

import { Buffer } from "node:buffer";

const notImpl = (name) => () => {
  const e = new Error(`zlib.${name} is not available on rt; use the async callback form`);
  e.code = "ERR_NOT_IMPLEMENTED";
  throw e;
};

async function run(Stream, format, input) {
  const bytes = typeof input === "string" ? Buffer.from(input) : new Uint8Array(input.buffer ?? input, input.byteOffset ?? 0, input.byteLength);
  const out = new Blob([bytes]).stream().pipeThrough(new Stream(format));
  return Buffer.from(await new Response(out).arrayBuffer());
}

function make(Stream, format) {
  return (input, opts, cb) => {
    if (typeof opts === "function") cb = opts;
    run(Stream, format, input).then(
      (b) => cb(null, b),
      (e) => cb(e),
    );
  };
}

export const gzip = make(CompressionStream, "gzip");
export const gunzip = make(DecompressionStream, "gzip");
export const deflate = make(CompressionStream, "deflate");
export const inflate = make(DecompressionStream, "deflate");
export const deflateRaw = make(CompressionStream, "deflate-raw");
export const inflateRaw = make(DecompressionStream, "deflate-raw");

export const gzipSync = notImpl("gzipSync");
export const gunzipSync = notImpl("gunzipSync");
export const deflateSync = notImpl("deflateSync");
export const inflateSync = notImpl("inflateSync");
export const deflateRawSync = notImpl("deflateRawSync");
export const inflateRawSync = notImpl("inflateRawSync");
export const createGzip = notImpl("createGzip");
export const createGunzip = notImpl("createGunzip");
export const createDeflate = notImpl("createDeflate");
export const createInflate = notImpl("createInflate");

export const constants = {};

export default {
  gzip, gunzip, deflate, inflate, deflateRaw, inflateRaw,
  gzipSync, gunzipSync, deflateSync, inflateSync, deflateRawSync, inflateRawSync,
  createGzip, createGunzip, createDeflate, createInflate, constants,
};
