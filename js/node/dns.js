// node:dns — the module resolves under nodejs_compat, but raw sockets are only reachable
// through the cloudflare:sockets connect() API; every function here throws.

const notImpl = (name) => () => {
  const e = new Error(`dns.${name} is not available on rt`);
  e.code = "ERR_NOT_IMPLEMENTED";
  throw e;
};

export const lookup = notImpl("lookup");
export const resolve = notImpl("resolve");
export const resolve4 = notImpl("resolve4");
export const resolve6 = notImpl("resolve6");
export const promises = notImpl("promises");

export default { lookup, resolve, resolve4, resolve6, promises };
