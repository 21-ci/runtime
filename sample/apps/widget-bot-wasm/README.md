# widget-bot-wasm: @widgetcreatormegabot as a WASI P2 component

This is the Rust (`wasm32-wasip2`) twin of [`../widget-bot-deno`](../widget-bot-deno). It has the
same routes, replies, SQL schema, KV breaker and queue jobs, so the Deno README's tables and
configuration apply here too.

- `src/bot.rs`, `src/telegram.rs`, `src/widgets.rs`, `src/openrouter.rs`: pure logic, unit-tested on
  the host.
- `src/component.rs`: wasi:http in and out, plus `std:host` sql, kv, blob, queue and secrets. The
  queue trigger arrives as `POST /__rt/queue`. A retryable OpenRouter failure is answered with
  `x-rt-queue-retry: <id>;delay=<s>`.
- `wit/rt-host.wit`: a vendored copy of `../../../wit/rt-host.wit`. `build.sh` warns if it drifts.

```sh
./build.sh --test        # cargo test on the host, then the release component (CARGO_TARGET_DIR honoured)
RT_API=… RT_INVOKE=… RT_KEY=… STUB=http://<ip>:18990 ./smoke.sh      # the shared smoke, against the .wasm
SOURCE=$PWD/target/wasm32-wasip2/release/widget_bot_wasm.wasm ../widget-bot-deno/go-live.sh   # go live
```
