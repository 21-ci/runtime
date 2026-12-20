// node:tls — the module resolves under nodejs_compat, but raw sockets are only reachable
// through the cloudflare:sockets connect() API; every function here throws.

const notImpl = (name) => () => {
  const e = new Error(`tls.${name} is not available on rt`);
  e.code = "ERR_NOT_IMPLEMENTED";
  throw e;
};

export const connect = notImpl("connect");
export const createServer = notImpl("createServer");
export const TLSSocket = notImpl("TLSSocket");

export default { connect, createServer, TLSSocket };
