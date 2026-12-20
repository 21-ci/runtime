// node:assert — the common assertion functions.

import { deepEqual, inspect } from "node:util";

export class AssertionError extends Error {
  constructor(options) {
    super(options.message ?? `${inspect(options.actual)} ${options.operator} ${inspect(options.expected)}`);
    this.name = "AssertionError";
    this.code = "ERR_ASSERTION";
    this.generatedMessage = options.message === undefined;
    this.actual = options.actual;
    this.expected = options.expected;
    this.operator = options.operator;
  }
}

function fail_(actual, expected, message, operator, defaultMessage) {
  if (message instanceof Error) throw message;
  throw new AssertionError({ message: message ?? defaultMessage, actual, expected, operator });
}

export function fail(message = "Failed") {
  if (message instanceof Error) throw message;
  throw new AssertionError({ message, operator: "fail" });
}

export function ok(value, message) {
  if (!value) {
    fail_(value, true, message, "==", "The expression evaluated to a falsy value:\n\n  assert.ok(" + inspect(value) + ")\n");
  }
}

export function equal(a, b, m) {
  if (!(a == b || (a !== a && b !== b))) fail_(a, b, m, "==", `${inspect(a)} == ${inspect(b)}`);
}
export function notEqual(a, b, m) {
  if (a == b || (a !== a && b !== b)) fail_(a, b, m, "!=", `${inspect(a)} != ${inspect(b)}`);
}
export function strictEqual(a, b, m) {
  if (!Object.is(a, b)) fail_(a, b, m, "strictEqual", `Expected values to be strictly equal:\n\n${inspect(a)} !== ${inspect(b)}\n`);
}
export function notStrictEqual(a, b, m) {
  if (Object.is(a, b)) fail_(a, b, m, "notStrictEqual", `Expected "actual" to be strictly unequal to: ${inspect(b)}`);
}
export function deepEqual_(a, b, m) {
  if (!deepEqual(a, b, false, new Map())) fail_(a, b, m, "deepEqual", `Expected values to be loosely deep-equal:\n\n${inspect(a)}\n\nshould loosely deep-equal\n\n${inspect(b)}`);
}
export function notDeepEqual(a, b, m) {
  if (deepEqual(a, b, false, new Map())) fail_(a, b, m, "notDeepEqual", `Expected "actual" not to be loosely deep-equal to: ${inspect(b)}`);
}
export function deepStrictEqual(a, b, m) {
  if (!deepEqual(a, b, true, new Map())) fail_(a, b, m, "deepStrictEqual", `Expected values to be strictly deep-equal:\n${inspect(a)}\n\nshould equal\n\n${inspect(b)}`);
}
export function notDeepStrictEqual(a, b, m) {
  if (deepEqual(a, b, true, new Map())) fail_(a, b, m, "notDeepStrictEqual", `Expected "actual" not to be strictly deep-equal to: ${inspect(b)}`);
}

function matches(err, expected, message) {
  if (expected === undefined) return;
  if (typeof expected === "function") {
    if (expected.prototype !== undefined && err instanceof expected) return;
    if (Error.isPrototypeOf(expected)) {
      fail_(err, expected, message, "throws", `The error is expected to be an instance of "${expected.name}". Received "${err?.constructor?.name}"`);
    }
    if (expected.call({}, err) === true) return;
    fail_(err, expected, message, "throws", "The validation function is expected to return \"true\".");
  }
  if (expected instanceof RegExp) {
    if (expected.test(String(err))) return;
    fail_(err, expected, message, "throws", `The input did not match the regular expression ${inspect(expected)}. Input:\n\n${inspect(String(err))}\n`);
  }
  if (typeof expected === "object" && expected !== null) {
    for (const k of Object.keys(expected)) {
      const want = expected[k];
      const got = err?.[k];
      const same = want instanceof RegExp && typeof got === "string" ? want.test(got) : deepEqual(got, want, true, new Map());
      if (!same) fail_(err, expected, message, "throws", `Expected values to be strictly deep-equal on "${k}": ${inspect(got)} !== ${inspect(want)}`);
    }
  }
}

export function throws(fn, expected, message) {
  if (typeof expected === "string") {
    message = expected;
    expected = undefined;
  }
  try {
    fn();
  } catch (e) {
    matches(e, expected, message);
    return;
  }
  fail_(undefined, expected, message, "throws", "Missing expected exception.");
}
export function doesNotThrow(fn, _expected, message) {
  try {
    fn();
  } catch (e) {
    fail_(e, undefined, typeof _expected === "string" ? _expected : message, "doesNotThrow", `Got unwanted exception.\nActual message: "${e?.message}"`);
  }
}
export async function rejects(p, expected, message) {
  if (typeof expected === "string") {
    message = expected;
    expected = undefined;
  }
  try {
    await (typeof p === "function" ? p() : p);
  } catch (e) {
    matches(e, expected, message);
    return;
  }
  fail_(undefined, expected, message, "rejects", "Missing expected rejection.");
}
export async function doesNotReject(p, _expected, message) {
  try {
    await (typeof p === "function" ? p() : p);
  } catch (e) {
    fail_(e, undefined, message, "doesNotReject", `Got unwanted rejection.\nActual message: "${e?.message}"`);
  }
}
export function ifError(v) {
  if (v !== null && v !== undefined) throw v instanceof Error ? v : new AssertionError({ message: `ifError got unwanted exception: ${inspect(v)}`, actual: v, operator: "ifError" });
}
export function match(s, re, m) {
  if (typeof s !== "string" || !re.test(s)) fail_(s, re, m, "match", `The input did not match the regular expression ${inspect(re)}. Input:\n\n${inspect(s)}\n`);
}
export function doesNotMatch(s, re, m) {
  if (typeof s === "string" && re.test(s)) fail_(s, re, m, "doesNotMatch", `The input was expected to not match the regular expression ${inspect(re)}. Input:\n\n${inspect(s)}\n`);
}

const assert = (value, message) => ok(value, message);
Object.assign(assert, {
  AssertionError,
  fail,
  ok,
  equal,
  notEqual,
  strictEqual,
  notStrictEqual,
  deepEqual: deepEqual_,
  notDeepEqual,
  deepStrictEqual,
  notDeepStrictEqual,
  throws,
  doesNotThrow,
  rejects,
  doesNotReject,
  ifError,
  match,
  doesNotMatch,
});
const strict = (value, message) => ok(value, message);
Object.assign(strict, assert, { equal: strictEqual, notEqual: notStrictEqual, deepEqual: deepStrictEqual, notDeepEqual: notDeepStrictEqual });
strict.strict = strict;
assert.strict = strict;

export { deepEqual_ as deepEqual, strict };
export default assert;
