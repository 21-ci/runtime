// node:async_hooks — `AsyncLocalStorage` only. The store is visible for the synchronous extent of
// `run`/`enterWith`; it does not follow promise or timer continuations.

export class AsyncLocalStorage {
  #store = undefined;
  #active = false;

  run(store, fn, ...args) {
    const prev = this.#store;
    const prevActive = this.#active;
    this.#store = store;
    this.#active = true;
    try {
      return fn(...args);
    } finally {
      this.#store = prev;
      this.#active = prevActive;
    }
  }

  exit(fn, ...args) {
    const prev = this.#store;
    const prevActive = this.#active;
    this.#store = undefined;
    this.#active = false;
    try {
      return fn(...args);
    } finally {
      this.#store = prev;
      this.#active = prevActive;
    }
  }

  enterWith(store) {
    this.#store = store;
    this.#active = true;
  }

  getStore() {
    return this.#active ? this.#store : undefined;
  }

  disable() {
    this.#store = undefined;
    this.#active = false;
  }
}

export class AsyncResource {
  constructor(type) {
    this.type = type;
  }
  runInAsyncScope(fn, thisArg, ...args) {
    return fn.apply(thisArg, args);
  }
  emitDestroy() {
    return this;
  }
  asyncId() {
    return 1;
  }
  triggerAsyncId() {
    return 0;
  }
  bind(fn) {
    return fn.bind(this);
  }
  static bind(fn) {
    return fn;
  }
}

export const executionAsyncId = () => 1;
export const triggerAsyncId = () => 0;
export const createHook = () => ({ enable() { return this; }, disable() { return this; } });

export default { AsyncLocalStorage, AsyncResource, executionAsyncId, triggerAsyncId, createHook };
