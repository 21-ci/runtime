import { EventEmitter } from "node:events";
import { createHash } from "node:crypto";
import path from "node:path";
import { format } from "node:util";

export default {
  async fetch(): Promise<Response> {
    const ee = new EventEmitter();
    let got = "";
    ee.on("x", (v: string) => (got = v));
    ee.emit("x", "ok");
    const body = JSON.stringify({
      ev: got,
      sha256: createHash("sha256").update("abc").digest("hex"),
      b64: Buffer.from("hi").toString("base64"),
      join: path.join("/a", "b", "../c"),
      fmt: format("%s-%d", "n", 3),
    });
    return new Response(body);
  },
};
