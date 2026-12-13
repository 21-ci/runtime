// Matched no-op control: no clock, random, storage or external I/O.
export default { fetch() { return new Response("ok\n", { headers: { "content-type": "text/plain" } }); } };
