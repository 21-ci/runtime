import fs from "node:fs";

export default {
  async fetch(): Promise<Response> {
    return new Response(String(typeof fs));
  },
};
