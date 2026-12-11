// node:events — EventEmitter (curated subset of Node's API).

export const errorMonitor = Symbol("events.errorMonitor");
export const captureRejectionSymbol = Symbol.for("nodejs.rejection");
export let defaultMaxListeners = 10;

function checkListener(listener) {
  if (typeof listener !== "function") {
    const e = new TypeError(`The "listener" argument must be of type function. Received ${typeof listener}`);
    e.code = "ERR_INVALID_ARG_TYPE";
    throw e;
  }
}

export class EventEmitter {
  constructor() {
    EventEmitter.init.call(this);
  }

  static init() {
    if (this._events === undefined || this._events === Object.getPrototypeOf(this)._events) {
      this._events = Object.create(null);
      this._eventsCount = 0;
    }
    this._maxListeners = this._maxListeners ?? undefined;
  }

  setMaxListeners(n) {
    this._maxListeners = n;
    return this;
  }

  getMaxListeners() {
    return this._maxListeners === undefined ? defaultMaxListeners : this._maxListeners;
  }

  emit(type, ...args) {
    const events = this._events;
    if (type === "error") {
      if (events !== undefined && events[errorMonitor] !== undefined) this.emit(errorMonitor, ...args);
      if (events === undefined || events.error === undefined) {
        const er = args[0];
        if (er instanceof Error) throw er;
        const err = new Error("Unhandled error." + (er === undefined ? "" : ` (${String(er)})`));
        err.context = er;
        err.code = "ERR_UNHANDLED_ERROR";
        throw err;
      }
    }
    const handler = events === undefined ? undefined : events[type];
    if (handler === undefined) return false;
    for (const fn of handler.slice()) fn.apply(this, args);
    return true;
  }

  _add(type, listener, prepend) {
    checkListener(listener);
    if (this._events === undefined) EventEmitter.init.call(this);
    if (this._events.newListener !== undefined) this.emit("newListener", type, listener.listener ?? listener);
    const list = this._events[type];
    if (list === undefined) {
      this._events[type] = [listener];
      this._eventsCount++;
    } else if (prepend) {
      list.unshift(listener);
    } else {
      list.push(listener);
    }
    return this;
  }

  on(type, listener) {
    return this._add(type, listener, false);
  }
  addListener(type, listener) {
    return this._add(type, listener, false);
  }
  prependListener(type, listener) {
    return this._add(type, listener, true);
  }

  _wrapOnce(type, listener) {
    const state = { fired: false, target: this, type, listener };
    const wrapped = function (...args) {
      if (state.fired) return undefined;
      state.target.removeListener(state.type, wrapped);
      state.fired = true;
      return state.listener.apply(state.target, args);
    };
    wrapped.listener = listener;
    return wrapped;
  }

  once(type, listener) {
    checkListener(listener);
    return this.on(type, this._wrapOnce(type, listener));
  }
  prependOnceListener(type, listener) {
    checkListener(listener);
    return this.prependListener(type, this._wrapOnce(type, listener));
  }

  removeListener(type, listener) {
    checkListener(listener);
    const list = this._events === undefined ? undefined : this._events[type];
    if (list === undefined) return this;
    for (let i = list.length - 1; i >= 0; i--) {
      if (list[i] === listener || list[i].listener === listener) {
        list.splice(i, 1);
        if (list.length === 0) {
          delete this._events[type];
          this._eventsCount--;
        }
        if (this._events.removeListener !== undefined) this.emit("removeListener", type, listener);
        break;
      }
    }
    return this;
  }
  off(type, listener) {
    return this.removeListener(type, listener);
  }

  removeAllListeners(type) {
    if (this._events === undefined) return this;
    if (type === undefined) {
      this._events = Object.create(null);
      this._eventsCount = 0;
    } else if (this._events[type] !== undefined) {
      delete this._events[type];
      this._eventsCount--;
    }
    return this;
  }

  listeners(type) {
    const l = this._events?.[type];
    return l === undefined ? [] : l.map((f) => f.listener ?? f);
  }
  rawListeners(type) {
    const l = this._events?.[type];
    return l === undefined ? [] : l.slice();
  }
  listenerCount(type) {
    return this._events?.[type]?.length ?? 0;
  }
  eventNames() {
    return this._events === undefined ? [] : Reflect.ownKeys(this._events);
  }

  static listenerCount(emitter, type) {
    return emitter.listenerCount(type);
  }
}

EventEmitter.prototype._events = undefined;
EventEmitter.prototype._eventsCount = 0;
EventEmitter.prototype._maxListeners = undefined;
EventEmitter.EventEmitter = EventEmitter;
EventEmitter.errorMonitor = errorMonitor;
EventEmitter.captureRejectionSymbol = captureRejectionSymbol;
Object.defineProperty(EventEmitter, "defaultMaxListeners", {
  get: () => defaultMaxListeners,
  set: (v) => {
    defaultMaxListeners = v;
  },
  enumerable: true,
});

/** Resolves with the arguments of the next `name` event; rejects on `error`. */
export function once(emitter, name, options) {
  return new Promise((resolve, reject) => {
    const signal = options?.signal;
    if (signal?.aborted) {
      reject(signal.reason ?? new DOMException("The operation was aborted", "AbortError"));
      return;
    }
    const onAbort = () => {
      cleanup();
      reject(signal.reason ?? new DOMException("The operation was aborted", "AbortError"));
    };
    const onEvent = (...args) => {
      cleanup();
      resolve(args);
    };
    const onError = (err) => {
      cleanup();
      reject(err);
    };
    const cleanup = () => {
      emitter.removeListener(name, onEvent);
      if (name !== "error") emitter.removeListener("error", onError);
      signal?.removeEventListener("abort", onAbort);
    };
    emitter.on(name, onEvent);
    if (name !== "error") emitter.on("error", onError);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** Async iterator over the `name` events of `emitter`. */
export function on(emitter, name) {
  const queue = [];
  const waiting = [];
  let error = null;
  let done = false;
  const handler = (...args) => {
    const w = waiting.shift();
    if (w) w.resolve({ value: args, done: false });
    else queue.push(args);
  };
  const errHandler = (err) => {
    done = true;
    const w = waiting.shift();
    if (w) w.reject(err);
    else error = err;
    iterator.return();
  };
  emitter.on(name, handler);
  if (name !== "error") emitter.on("error", errHandler);
  const iterator = {
    next() {
      if (queue.length) return Promise.resolve({ value: queue.shift(), done: false });
      if (error) {
        const p = Promise.reject(error);
        error = null;
        return p;
      }
      if (done) return Promise.resolve({ value: undefined, done: true });
      return new Promise((resolve, reject) => waiting.push({ resolve, reject }));
    },
    return() {
      emitter.removeListener(name, handler);
      emitter.removeListener("error", errHandler);
      done = true;
      for (const w of waiting) w.resolve({ value: undefined, done: true });
      waiting.length = 0;
      return Promise.resolve({ value: undefined, done: true });
    },
    throw(err) {
      error = err;
      emitter.removeListener(name, handler);
      emitter.removeListener("error", errHandler);
      return Promise.reject(err);
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
  return iterator;
}

EventEmitter.once = once;
EventEmitter.on = on;

export function getEventListeners(emitter, type) {
  return typeof emitter.listeners === "function" ? emitter.listeners(type) : [];
}
EventEmitter.getEventListeners = getEventListeners;

export default EventEmitter;
