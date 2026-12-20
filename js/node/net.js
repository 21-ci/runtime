// node:net — the module resolves under nodejs_compat, but raw sockets are only reachable
// through the cloudflare:sockets connect() API; every function here throws.

const notImpl = (name) => () => {
  const e = new Error(`net.${name} is not available on rt`);
  e.code = "ERR_NOT_IMPLEMENTED";
  throw e;
};

export const connect = notImpl("connect");
export const createConnection = notImpl("createConnection");
export const createServer = notImpl("createServer");
export const Socket = notImpl("Socket");
export const Server = notImpl("Server");
export const isIP = notImpl("isIP");
export const isIPv4 = notImpl("isIPv4");
export const isIPv6 = notImpl("isIPv6");

export default { connect, createConnection, createServer, Socket, Server, isIP, isIPv4, isIPv6 };
