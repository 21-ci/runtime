// `std:sockets/tcp` -- outbound TCP, the same `connect()` as `cloudflare:sockets`
// (docs/design/project-config.md section 10).
//
//   const s = connect({ hostname, port } | "host:port", { secureTransport: "off" | "on" | "starttls", allowHalfOpen? });
//   await s.opened            { remoteAddress, localAddress }
//   s.readable / s.writable   WHATWG streams of Uint8Array
//   const t = s.startTls()    upgrade a "starttls" socket (SNI = the host passed to connect)
//   await s.close();  await s.closed
//
// Ports are opt-in at node, plan and service (`egress.tcp_ports`); private addresses are refused.
// Errors carry `.code`: egress_denied, egress_port_denied, egress_dns, egress_timeout, egress_quota,
// tcp_disabled, tcp_too_many_sockets, tls_handshake_failed, socket_closed.
// The implementation lives in the base snapshot (js/bootstrap.js); this module only exposes it.
export const connect = globalThis.__rt.tcp.connect;
