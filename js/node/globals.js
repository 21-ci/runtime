// Internal module prepended to the entry module under nodejs_compat: installs the Node globals.

import { Buffer } from "node:buffer";
import process from "node:process";

if (globalThis.Buffer === undefined) globalThis.Buffer = Buffer;
if (globalThis.process === undefined) globalThis.process = process;
if (globalThis.global === undefined) globalThis.global = globalThis;
if (globalThis.setImmediate === undefined) {
  globalThis.setImmediate = (fn, ...a) => setTimeout(fn, 0, ...a);
  globalThis.clearImmediate = (id) => clearTimeout(id);
}
