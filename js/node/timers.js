// node:timers — the host timers; `setImmediate` is a zero-delay timeout.

const { setTimeout: st, clearTimeout: ct, setInterval: si, clearInterval: ci } = globalThis;

export const setTimeout = st;
export const clearTimeout = ct;
export const setInterval = si;
export const clearInterval = ci;
export function setImmediate(fn, ...args) {
  return st(fn, 0, ...args);
}
export function clearImmediate(id) {
  ct(id);
}

export const promises = {
  setTimeout: (ms, value) => new Promise((r) => st(r, ms, value)),
  setImmediate: (value) => new Promise((r) => st(r, 0, value)),
  setInterval: async function* (ms, value) {
    for (;;) {
      await new Promise((r) => st(r, ms));
      yield value;
    }
  },
};

export default { setTimeout, clearTimeout, setInterval, clearInterval, setImmediate, clearImmediate, promises };
