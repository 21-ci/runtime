// node:stream — a minimal Readable / Writable / Duplex / Transform / PassThrough with `pipe`,
// `pipeline`, `finished`, async iteration, `Readable.from` and the web-stream bridges.
// Object mode and `highWaterMark` backpressure are honoured; `cork`, `compose` and
// `setDefaultEncoding` are not provided.

import { EventEmitter } from "node:events";
import { Buffer } from "node:buffer";

const kDestroyed = Symbol("destroyed");

function toBuf(chunk, encoding) {
  if (typeof chunk === "string") return Buffer.from(chunk, encoding);
  if (chunk instanceof Uint8Array) return chunk;
  const e = new TypeError("The \"chunk\" argument must be of type string or an instance of Buffer or Uint8Array.");
  e.code = "ERR_INVALID_ARG_TYPE";
  throw e;
}

export class Stream extends EventEmitter {
  pipe(dest, opts) {
    return Readable.prototype.pipe.call(this, dest, opts);
  }
}

export class Readable extends Stream {
  constructor(opts = {}) {
    super();
    this._rs = {
      buffer: [],
      length: 0,
      flowing: null,
      ended: false,
      endEmitted: false,
      reading: false,
      objectMode: !!(opts.objectMode ?? opts.readableObjectMode),
      hwm: opts.highWaterMark ?? (opts.objectMode ? 16 : 16384),
      encoding: opts.encoding ?? null,
    };
    this.readable = true;
    this.destroyed = false;
    if (typeof opts.read === "function") this._read = opts.read;
    if (typeof opts.destroy === "function") this._destroy = opts.destroy;
  }

  get readableEnded() {
    return this._rs.endEmitted;
  }
  get readableFlowing() {
    return this._rs.flowing;
  }
  get readableLength() {
    return this._rs.length;
  }
  get readableObjectMode() {
    return this._rs.objectMode;
  }

  _read() {
    const e = new Error("The _read() method is not implemented");
    e.code = "ERR_METHOD_NOT_IMPLEMENTED";
    throw e;
  }

  setEncoding(enc) {
    this._rs.encoding = enc;
    return this;
  }

  push(chunk, encoding) {
    const s = this._rs;
    if (chunk === null) {
      s.ended = true;
      s.reading = false;
      queueMicrotask(() => this._flow());
      return false;
    }
    if (!s.objectMode) {
      chunk = typeof chunk === "string" && !s.encoding ? Buffer.from(chunk, encoding) : chunk;
      if (typeof chunk !== "string" && !(chunk instanceof Uint8Array)) {
        this.destroy(new TypeError("Invalid non-string/buffer chunk"));
        return false;
      }
    }
    s.buffer.push(chunk);
    s.length += s.objectMode ? 1 : chunk.length;
    s.reading = false;
    queueMicrotask(() => this._flow());
    return s.length < s.hwm;
  }

  unshift(chunk) {
    this._rs.buffer.unshift(chunk);
    this._rs.length += this._rs.objectMode ? 1 : chunk.length;
  }

  _take() {
    const s = this._rs;
    if (s.buffer.length === 0) return null;
    let chunk;
    if (s.objectMode) {
      chunk = s.buffer.shift();
      s.length -= 1;
    } else {
      const parts = s.buffer.splice(0);
      s.length = 0;
      chunk = typeof parts[0] === "string" ? parts.join("") : Buffer.concat(parts);
    }
    if (s.encoding && typeof chunk !== "string" && !s.objectMode) chunk = Buffer.from(chunk).toString(s.encoding);
    return chunk;
  }

  read() {
    const s = this._rs;
    const chunk = this._take();
    if (chunk === null) {
      if (s.ended) this._maybeEnd();
      else this._pull();
      return null;
    }
    if (!s.ended) this._pull();
    else this._maybeEnd();
    return chunk;
  }

  _pull() {
    const s = this._rs;
    if (s.reading || s.ended || this.destroyed) return;
    s.reading = true;
    try {
      this._read(s.hwm);
    } catch (e) {
      this.destroy(e);
    }
  }

  _maybeEnd() {
    const s = this._rs;
    if (s.ended && s.buffer.length === 0 && !s.endEmitted) {
      s.endEmitted = true;
      this.readable = false;
      queueMicrotask(() => {
        this.emit("end");
        if (this._autoClose !== false && (this._ws === undefined || this._ws.finished)) this.destroy();
      });
    }
  }

  _flow() {
    const s = this._rs;
    if (this.destroyed) return;
    if (s.flowing) {
      let chunk;
      while (s.flowing && (chunk = this._take()) !== null) this.emit("data", chunk);
      if (s.ended) this._maybeEnd();
      else this._pull();
    } else if (s.flowing === null && this.listenerCount("readable") > 0) {
      this.emit("readable");
    }
  }

  on(type, fn) {
    super.on(type, fn);
    if (type === "data" && this._rs.flowing !== false) this.resume();
    else if (type === "readable") {
      this._rs.flowing = false;
      this._pull();
      queueMicrotask(() => this._flow());
    }
    return this;
  }
  addListener(type, fn) {
    return this.on(type, fn);
  }

  resume() {
    this._rs.flowing = true;
    queueMicrotask(() => this._flow());
    return this;
  }
  pause() {
    this._rs.flowing = false;
    return this;
  }
  isPaused() {
    return this._rs.flowing === false;
  }

  pipe(dest, opts = {}) {
    const src = this;
    src.on("data", (chunk) => {
      if (dest.write(chunk) === false) {
        src.pause();
        dest.once("drain", () => src.resume());
      }
    });
    if (opts.end !== false) src.once("end", () => dest.end());
    src.once("error", () => {});
    dest.emit("pipe", src);
    return dest;
  }

  unpipe() {
    this.removeAllListeners("data");
    return this;
  }

  destroy(err, cb) {
    if (this.destroyed) return this;
    this.destroyed = true;
    this.readable = false;
    const done = (e) => {
      queueMicrotask(() => {
        if (e) this.emit("error", e);
        this.emit("close");
        if (typeof cb === "function") cb(e);
      });
    };
    if (typeof this._destroy === "function") this._destroy(err ?? null, done);
    else done(err);
    return this;
  }

  [Symbol.asyncIterator]() {
    const stream = this;
    const queue = [];
    const waiters = [];
    let finished = false;
    let failure = null;
    stream.on("data", (c) => {
      const w = waiters.shift();
      if (w) w.resolve({ value: c, done: false });
      else queue.push(c);
    });
    stream.on("end", () => {
      finished = true;
      for (const w of waiters.splice(0)) w.resolve({ value: undefined, done: true });
    });
    stream.on("error", (e) => {
      failure = e;
      for (const w of waiters.splice(0)) w.reject(e);
    });
    return {
      next() {
        if (queue.length) return Promise.resolve({ value: queue.shift(), done: false });
        if (failure) return Promise.reject(failure);
        if (finished || stream.destroyed) return Promise.resolve({ value: undefined, done: true });
        return new Promise((resolve, reject) => waiters.push({ resolve, reject }));
      },
      return() {
        stream.destroy();
        return Promise.resolve({ value: undefined, done: true });
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }

  static from(iterable, opts) {
    if (typeof iterable === "string" || iterable instanceof Uint8Array) {
      const r = new Readable({ objectMode: false, ...opts });
      r.push(iterable);
      r.push(null);
      return r;
    }
    const it = iterable[Symbol.asyncIterator] ? iterable[Symbol.asyncIterator]() : iterable[Symbol.iterator]();
    return new Readable({
      objectMode: true,
      ...opts,
      async read() {
        try {
          const { value, done } = await it.next();
          this.push(done ? null : await value);
        } catch (e) {
          this.destroy(e);
        }
      },
    });
  }

  static fromWeb(web, opts) {
    const reader = web.getReader();
    return new Readable({
      ...opts,
      async read() {
        try {
          const { value, done } = await reader.read();
          this.push(done ? null : value);
        } catch (e) {
          this.destroy(e);
        }
      },
      destroy(err, cb) {
        reader.cancel(err).then(() => cb(err), () => cb(err));
      },
    });
  }

  static toWeb(node) {
    return new ReadableStream({
      start(ctrl) {
        node.on("data", (c) => {
          ctrl.enqueue(typeof c === "string" ? new TextEncoder().encode(c) : c);
          if (node.readableLength > 0) node.pause();
        });
        node.on("end", () => ctrl.close());
        node.on("error", (e) => ctrl.error(e));
      },
      pull() {
        node.resume();
      },
      cancel(reason) {
        node.destroy(reason instanceof Error ? reason : undefined);
      },
    });
  }
}

function initWritable(self, opts) {
  self._ws = {
    objectMode: !!(opts.objectMode ?? opts.writableObjectMode),
    hwm: opts.highWaterMark ?? (opts.objectMode ? 16 : 16384),
    decodeStrings: opts.decodeStrings !== false,
    queue: [],
    length: 0,
    writing: false,
    ending: false,
    finished: false,
    needDrain: false,
  };
  self.writable = true;
  if (typeof opts.write === "function") self._write = opts.write;
  if (typeof opts.writev === "function") self._writev = opts.writev;
  if (typeof opts.final === "function") self._final = opts.final;
}

export class Writable extends Stream {
  constructor(opts = {}) {
    super();
    initWritable(this, opts);
    this.destroyed = false;
    if (typeof opts.destroy === "function") this._destroy = opts.destroy;
  }

  get writableEnded() {
    return this._ws.ending;
  }
  get writableFinished() {
    return this._ws.finished;
  }
  get writableLength() {
    return this._ws.length;
  }
  get writableNeedDrain() {
    return this._ws.needDrain;
  }

  _write() {
    const e = new Error("The _write() method is not implemented");
    e.code = "ERR_METHOD_NOT_IMPLEMENTED";
    throw e;
  }

  write(chunk, encoding, cb) {
    const s = this._ws;
    if (typeof encoding === "function") {
      cb = encoding;
      encoding = undefined;
    }
    if (s.ending) {
      const e = new Error("write after end");
      e.code = "ERR_STREAM_WRITE_AFTER_END";
      queueMicrotask(() => {
        cb?.(e);
        this.emit("error", e);
      });
      return false;
    }
    if (!s.objectMode) {
      if (typeof chunk === "string" && s.decodeStrings) {
        chunk = Buffer.from(chunk, encoding);
        encoding = "buffer";
      } else if (typeof chunk !== "string") {
        try {
          chunk = toBuf(chunk, encoding);
        } catch (e) {
          queueMicrotask(() => this.emit("error", e));
          return false;
        }
      }
    }
    s.length += s.objectMode ? 1 : chunk.length;
    s.queue.push({ chunk, encoding, cb });
    const ok = s.length < s.hwm;
    if (!ok) s.needDrain = true;
    if (!s.writing) this._drainQueue();
    return ok;
  }

  _drainQueue() {
    const s = this._ws;
    const item = s.queue.shift();
    if (!item) {
      if (s.needDrain && !s.ending) {
        s.needDrain = false;
        this.emit("drain");
      }
      if (s.ending) this._finish();
      return;
    }
    s.writing = true;
    let called = false;
    this._write(item.chunk, item.encoding ?? "buffer", (err) => {
      if (called) return;
      called = true;
      s.writing = false;
      s.length -= s.objectMode ? 1 : item.chunk.length;
      if (err) {
        item.cb?.(err);
        this.destroy(err);
        return;
      }
      item.cb?.(null);
      queueMicrotask(() => this._drainQueue());
    });
  }

  _finish() {
    const s = this._ws;
    if (s.finished || s.writing || s.queue.length || s.finishing) return;
    s.finishing = true;
    const done = (err) => {
      if (err) {
        this.destroy(err);
        return;
      }
      s.finished = true;
      this.writable = false;
      queueMicrotask(() => {
        this.emit("finish");
        if (this._autoClose !== false && (this._rs === undefined || this._rs.endEmitted)) this.destroy();
      });
    };
    if (typeof this._final === "function") this._final(done);
    else done();
  }

  end(chunk, encoding, cb) {
    if (typeof chunk === "function") {
      cb = chunk;
      chunk = undefined;
    } else if (typeof encoding === "function") {
      cb = encoding;
      encoding = undefined;
    }
    if (chunk !== undefined && chunk !== null) this.write(chunk, encoding);
    const s = this._ws;
    if (!s.ending) {
      s.ending = true;
      if (typeof cb === "function") this.once("finish", cb);
      if (!s.writing) this._drainQueue();
    }
    return this;
  }

  destroy(err, cb) {
    if (this.destroyed) return this;
    this.destroyed = true;
    this.writable = false;
    const done = (e) => {
      queueMicrotask(() => {
        if (e) this.emit("error", e);
        this.emit("close");
        if (typeof cb === "function") cb(e);
      });
    };
    if (typeof this._destroy === "function") this._destroy(err ?? null, done);
    else done(err);
    return this;
  }

  static fromWeb(web, opts) {
    const writer = web.getWriter();
    return new Writable({
      ...opts,
      write(chunk, _enc, cb) {
        writer.write(chunk).then(() => cb(), cb);
      },
      final(cb) {
        writer.close().then(() => cb(), cb);
      },
    });
  }

  static toWeb(node) {
    return new WritableStream({
      write(chunk) {
        return new Promise((resolve, reject) => node.write(chunk, (e) => (e ? reject(e) : resolve())));
      },
      close() {
        return new Promise((resolve) => node.end(resolve));
      },
      abort(reason) {
        node.destroy(reason instanceof Error ? reason : undefined);
      },
    });
  }
}

export class Duplex extends Readable {
  constructor(opts = {}) {
    super(opts);
    initWritable(this, opts);
  }
}
// The writable half is shared with Writable by copying its methods.
for (const n of Object.getOwnPropertyNames(Writable.prototype)) {
  if (n === "constructor" || n === "destroy" || n in Readable.prototype) continue;
  Object.defineProperty(Duplex.prototype, n, Object.getOwnPropertyDescriptor(Writable.prototype, n));
}

export class Transform extends Duplex {
  constructor(opts = {}) {
    super(opts);
    if (typeof opts.transform === "function") this._transform = opts.transform;
    if (typeof opts.flush === "function") this._flush = opts.flush;
  }
  _transform() {
    const e = new Error("The _transform() method is not implemented");
    e.code = "ERR_METHOD_NOT_IMPLEMENTED";
    throw e;
  }
  _write(chunk, encoding, cb) {
    this._transform(chunk, encoding, (err, data) => {
      if (err) return cb(err);
      if (data !== undefined && data !== null) this.push(data);
      cb();
    });
  }
  _final(cb) {
    const end = (err, data) => {
      if (err) return cb(err);
      if (data !== undefined && data !== null) this.push(data);
      this.push(null);
      cb();
    };
    if (typeof this._flush === "function") this._flush(end);
    else end();
  }
  _read() {}
}

export class PassThrough extends Transform {
  _transform(chunk, _enc, cb) {
    cb(null, chunk);
  }
}

/** Calls `cb(err?)` once `stream` has ended, finished or failed. */
export function finished(stream, opts, cb) {
  if (typeof opts === "function") {
    cb = opts;
    opts = {};
  }
  let done = false;
  const call = (e) => {
    if (done) return;
    done = true;
    cb(e);
  };
  const readable = stream instanceof Readable && opts?.readable !== false;
  const writable = stream instanceof Writable || (stream._ws !== undefined);
  let pending = (readable ? 1 : 0) + (writable && opts?.writable !== false ? 1 : 0);
  const step = () => {
    if (--pending <= 0) call();
  };
  if (readable) stream.once("end", step);
  if (writable && opts?.writable !== false) stream.once("finish", step);
  stream.once("error", call);
  stream.once("close", () => call(stream._rs?.endEmitted === false && readable ? Object.assign(new Error("Premature close"), { code: "ERR_STREAM_PREMATURE_CLOSE" }) : undefined));
  if (pending === 0) queueMicrotask(call);
  return () => {};
}

export function pipeline(...streams) {
  const cb = typeof streams[streams.length - 1] === "function" ? streams.pop() : () => {};
  if (streams.length === 1 && Array.isArray(streams[0])) streams = streams[0];
  const nodes = streams.map((s, i) => (i === 0 && !(s instanceof Stream) ? Readable.from(s) : s));
  let failed = false;
  const fail = (e) => {
    if (failed) return;
    failed = true;
    for (const n of nodes) n.destroy?.();
    cb(e);
  };
  nodes.forEach((n) => n.once("error", fail));
  for (let i = 0; i < nodes.length - 1; i++) nodes[i].pipe(nodes[i + 1]);
  const last = nodes[nodes.length - 1];
  finished(last, (e) => (e ? fail(e) : !failed && cb()));
  return last;
}

export const promises = {
  pipeline: (...s) => new Promise((resolve, reject) => pipeline(...s, (e) => (e ? reject(e) : resolve()))),
  finished: (s, o) => new Promise((resolve, reject) => finished(s, o ?? {}, (e) => (e ? reject(e) : resolve()))),
};

export function addAbortSignal(signal, stream) {
  signal.addEventListener("abort", () => stream.destroy(new DOMException("The operation was aborted", "AbortError")), { once: true });
  return stream;
}

Stream.Stream = Stream;
Stream.Readable = Readable;
Stream.Writable = Writable;
Stream.Duplex = Duplex;
Stream.Transform = Transform;
Stream.PassThrough = PassThrough;
Stream.finished = finished;
Stream.pipeline = pipeline;
Stream.promises = promises;
Stream.addAbortSignal = addAbortSignal;

export default Stream;
