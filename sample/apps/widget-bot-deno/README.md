# widget-bot-deno: @widgetcreatormegabot

A Telegram bot (webhook mode) that turns a prompt into a Telegram Mini App widget with OpenRouter,
keeps every widget in the user's library and serves it at `/w/<id>`. The Rust/WASM twin is
[`../widget-bot-wasm`](../widget-bot-wasm); both pass the same `smoke.sh`.

| Chat | Effect |
| --- | --- |
| `/new <prompt>` or plain text (private chat) | queued generation, then "Your widget is ready" with an Open button |
| `/save Name` + HTML (or as a reply to the HTML, or a pasted page) | saved without the AI |
| `/library [page]`, `/open <id or name>`, `/delete <id>` | the user's own widgets only |

| HTTP | |
| --- | --- |
| `POST /webhook` | Telegram updates; `X-Telegram-Bot-Api-Secret-Token` checked, update ids deduplicated |
| `GET /w/<id>` | widget page, sandboxed by CSP (`connect-src 'none'`) |
| `GET /` | which settings are present (never their values) |
| `POST /setup`, `GET /status`, `POST /admin/resume` | admin (`Authorization: Bearer $ADMIN_TOKEN`) |

OpenRouter is optional. Out of credit (402), a key limit or a refused key (401/403) pauses generation
for 15 minutes behind a KV breaker. While it is paused, prompts are kept (`waiting_credit`) and the
user gets a polite message. `/admin/resume` re-queues the prompts it held. A 429 or 5xx is retried up
to three times. `/save` and `/library` never touch the AI.

## Configuration

Secrets: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_WEBHOOK_SECRET` (16-256 of `A-Za-z0-9_-`), `ADMIN_TOKEN`,
`OPENROUTER_API_KEY`.
Env: `PUBLIC_URL` (`https://<host>/s/<slug>`), `OPENROUTER_MODEL` (default `openai/gpt-4o-mini`),
`DAILY_GEN_LIMIT` (20), `ADMIN_CHAT_ID` (alerts), `TELEGRAM_API_BASE` / `OPENROUTER_BASE_URL` (stubs).

## Test

```sh
node --test test/*.test.ts                       # parsing, library rules, AI failure matrix
STUB_PORT=18990 node stub/stub-server.mjs &      # fake Telegram + OpenRouter, on a host the node reaches
RT_API=… RT_INVOKE=… RT_KEY=… STUB=http://<ip>:18990 ./smoke.sh
```

## Go live

Once the public domain serves TLS:

```sh
RT_API=… RT_KEY=… PUBLIC_BASE=https://fsn1-1.env.uz ./go-live.sh
# the WASM version: SOURCE=../widget-bot-wasm/target/wasm32-wasip2/release/widget_bot_wasm.wasm
```

It reads `TG_WIDGET_BOT_TOKEN` (and `OPENROUTER_API_KEY`) from `~/.config/21cloud/secrets.env`
without printing them. It deploys the slug `widget-bot`, sets the secrets and a random webhook
secret, and calls `/setup` (setWebhook + setMyCommands). Then it prints `getWebhookInfo`. The admin
token goes to `.admin-token`.
