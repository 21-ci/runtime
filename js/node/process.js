// node:process — a read-only process object. `env` is the service env + secrets snapshot
// (`Deno.env`, read per access); there is no `exit`, `chdir` or child-process surface.

import { EventEmitter } from "node:events";

const denoEnv = globalThis.Deno?.env;

const readOnly = (what) => {
  const e = new TypeError(`process.${what} is read-only on rt`);
  e.code = "ERR_NOT_SUPPORTED_ON_RT";
  return e;
};

export const env = new Proxy(Object.create(null), {
  get: (_t, k) => (typeof k === "string" ? (denoEnv?.get(k) ?? undefined) : undefined),
  has: (_t, k) => typeof k === "string" && denoEnv?.has(k) === true,
  ownKeys: () => Object.keys(denoEnv?.toObject() ?? {}),
  getOwnPropertyDescriptor: (_t, k) => {
    const v = typeof k === "string" ? denoEnv?.get(k) : undefined;
    return v === undefined || v === null ? undefined : { value: v, enumerable: true, configurable: true, writable: false };
  },
  set: () => {
    throw readOnly("env");
  },
  deleteProperty: () => {
    throw readOnly("env");
  },
  defineProperty: () => {
    throw readOnly("env");
  },
});

const origin = performance.timeOrigin ?? Date.now();

const process = new EventEmitter();
Object.assign(process, {
  env,
  version: "v22.0.0",
  versions: { node: "22.0.0", rt: "1" },
  platform: "linux",
  arch: "x64",
  release: { name: "node" },
  title: "rt",
  pid: 1,
  ppid: 0,
  execPath: "/rt",
  execArgv: [],
  argv: ["/rt", "/rt/main"],
  argv0: "rt",
  exitCode: undefined,
  cwd: () => "/",
  umask: () => 0o22,
  uptime: () => performance.now() / 1000,
  nextTick(fn, ...args) {
    if (typeof fn !== "function") {
      const e = new TypeError(`The "callback" argument must be of type function. Received ${typeof fn}`);
      e.code = "ERR_INVALID_ARG_TYPE";
      throw e;
    }
    queueMicrotask(() => fn(...args));
  },
  hrtime: Object.assign(
    (prev) => {
      const t = performance.now();
      let s = Math.floor(t / 1000);
      let n = Math.floor((t % 1000) * 1e6);
      if (prev) {
        s -= prev[0];
        n -= prev[1];
        if (n < 0) {
          s--;
          n += 1e9;
        }
      }
      return [s, n];
    },
    { bigint: () => BigInt(Math.floor(performance.now() * 1e6)) },
  ),
  memoryUsage: Object.assign(() => ({ rss: 0, heapTotal: 0, heapUsed: 0, external: 0, arrayBuffers: 0 }), { rss: () => 0 }),
  cpuUsage: () => ({ user: 0, system: 0 }),
  emitWarning(w, type) {
    const msg = w instanceof Error ? w.message : String(w);
    console.warn(`${typeof type === "string" ? type : (w?.name ?? "Warning")}: ${msg}`);
  },
  binding() {
    throw readOnly("binding");
  },
  features: {},
  config: { variables: {} },
});
const sink = (log) => ({
  write(chunk, enc, cb) {
    const text = typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk);
    log(text.endsWith("\n") ? text.slice(0, -1) : text);
    const f = typeof enc === "function" ? enc : cb;
    if (typeof f === "function") queueMicrotask(f);
    return true;
  },
  isTTY: false,
  columns: 80,
});
process.stdout = sink((t) => console.log(t));
process.stderr = sink((t) => console.error(t));
process.stdin = undefined;
process.abort = () => {
  throw readOnly("abort");
};
process.kill = () => {
  throw readOnly("kill");
};

export const version = process.version;
export const versions = process.versions;
export const platform = process.platform;
export const arch = process.arch;
export const argv = process.argv;
export const cwd = process.cwd;
export const nextTick = process.nextTick;
export const hrtime = process.hrtime;
export const uptime = process.uptime;
export const emitWarning = process.emitWarning;
export const memoryUsage = process.memoryUsage;
export const stdout = process.stdout;
export const stderr = process.stderr;
export const pid = process.pid;
export const release = process.release;
export const title = process.title;
export { process };
export default process;
