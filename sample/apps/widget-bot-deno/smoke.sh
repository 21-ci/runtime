#!/usr/bin/env bash
# Smoke test for @widgetcreatormegabot (both versions) against a running node. Telegram and
# OpenRouter are replaced by stub/stub-server.mjs, so nothing reaches real Telegram users:
#
#   STUB_PORT=18990 node stub/stub-server.mjs &          # on a host the node can reach publicly
#   RT_API=… RT_INVOKE=… RT_KEY=… STUB=http://<public-ip>:18990 ./smoke.sh
#
# Env: SLUG (default widget-bot-deno-smoke), SOURCE (default ./src; the WASM version passes its
#      .wasm), TELEGRAM_BOT_TOKEN (optional; stored only as the service secret), REAL_OPENROUTER=1
#      also checks that the real openrouter.ai answering 401 to a dummy key ends politely,
#      SMOKE_CLEANUP=1 deletes the service at the end. RT_KEY needs queue:write.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/smoke.sh
source "$HERE/../lib/smoke.sh"

: "${STUB:?set STUB to the stub server base URL, e.g. http://203.0.113.5:18990}"
SLUG="${SLUG:-widget-bot-deno-smoke}"
SOURCE="${SOURCE:-$HERE/src}"
ADMIN="adm_$(rand_hex 16)"
SECRET="whs_$(rand_hex 20)"
BASE_CHAT=$(( 100000000 + RANDOM * 1000 + RANDOM % 1000 ))
UPDATE_ID=$(( $(date +%s) * 1000 ))
PUBLIC="https://bot.example.test/s/$SLUG"

bot_env() { # [OPENROUTER_BASE_URL]
  jq -nc --arg u "$PUBLIC" --arg tg "$STUB/tg" --arg or "${1-}" \
    '{PUBLIC_URL: $u, TELEGRAM_API_BASE: $tg} + (if $or == "" then {} else {OPENROUTER_BASE_URL: $or} end)'
}

step "deploy $SLUG (fresh: a previous run's KV and SQL go with the old service)"
delete_service "$SLUG"
deploy "$SOURCE" "$SLUG"
set_env "$SLUG" "$(bot_env "$STUB/or")"
set_secret "$SLUG" ADMIN_TOKEN "$ADMIN"
set_secret "$SLUG" TELEGRAM_WEBHOOK_SECRET "$SECRET"
set_secret "$SLUG" TELEGRAM_BOT_TOKEN "${TELEGRAM_BOT_TOKEN:-123456:smoke-token}"
set_secret "$SLUG" OPENROUTER_API_KEY "sk-or-v1-dummy-$(rand_hex 8)"

CHAT=$BASE_CHAT
tg_raw() { # JSON
  inv "$SLUG" POST /webhook "$1" "X-Telegram-Bot-Api-Secret-Token: $SECRET"
}
tg() { # TEXT [REPLY_TO_TEXT]: a private-chat text message from $CHAT as a new update
  UPDATE_ID=$((UPDATE_ID + 1))
  LAST_UPDATE="$(jq -nc --argjson u "$UPDATE_ID" --argjson c "$CHAT" --arg t "$1" --arg r "${2-}" \
    '{update_id: $u, message: ({message_id: $u, date: 0, chat: {id: $c, type: "private"}, from: {id: $c, is_bot: false, first_name: "Smoke"}, text: $t}
      + (if $r == "" then {} else {reply_to_message: {message_id: 1, date: 0, chat: {id: $c, type: "private"}, text: $r}} end))}')"
  tg_raw "$LAST_UPDATE"
}
stub_calls() { # sendMessage calls to $CHAT, newest first, into $BODY
  _request GET "$STUB/calls?chat_id=$CHAT" ""
}
sent_count() { stub_calls; jget '[.calls[] | select(.method == "sendMessage")] | length'; }
last_reply() { stub_calls; jget '[.calls[] | select(.method == "sendMessage")][0].params.text // ""' | tr "\n" " " | sed "s/ $//"; } # one line, for grep
all_replies() { stub_calls; jget '[.calls[] | select(.method == "sendMessage") | .params.text] | join(" ")' | tr "\n" " "; }
or_count() { _request GET "$STUB/or-count" ""; jget .count; }
reply_matches() { last_reply | grep -Eq -- "$1"; }
expect_reply() { # PATTERN LABEL
  local text
  text="$(last_reply)"
  if printf '%s' "$text" | grep -Eq -- "$1"; then ok "$2"; else fail "$2: reply was: $(printf '%s' "$text" | head -c 300)"; fi
}
wait_reply() { # SECONDS PATTERN LABEL: the queue answers asynchronously
  if retry_until "$1" reply_matches "$2"; then ok "$3"; else fail "$3: reply was: $(last_reply | head -c 300)"; fi
}
reply_id() { last_reply | grep -oE '<code>[A-Za-z0-9_-]{22}</code>' | head -1 | sed -E 's/<\/?code>//g'; }
new_chat() { CHAT=$((CHAT + 1)); }

step "health and admin"
inv "$SLUG" GET /
expect_code 200 "GET /"
expect_jq '.configured | .botToken and .webhookSecret and .adminToken and .openRouterKey and .publicUrl' "settings present"
inv "$SLUG" POST /setup
expect_code 401 "setup without the admin token"
inv "$SLUG" POST /setup "" "Authorization: Bearer $ADMIN"
expect_code 200 "setup"
expect_jq ".webhook == \"$PUBLIC/webhook\" and .bot == \"widgetcreatormegabot\"" "webhook URL from PUBLIC_URL, getMe answered"
_request GET "$STUB/calls" ""
expect_jq "[.calls[] | select(.method == \"setWebhook\" and .params.url == \"$PUBLIC/webhook\")][0].params | .secret_token == \"$SECRET\" and .allowed_updates == [\"message\"]" "setWebhook carries the secret token"
expect_jq '[.calls[] | select(.method == "setMyCommands")][0].params.commands | map(.command) | index("new") != null and index("library") != null' "setMyCommands sent"
inv "$SLUG" GET /status "" "Authorization: Bearer $ADMIN"
expect_code 200 "status"
expect_jq '.counts.widgets >= 0 and .webhook != null' "status has counters"

step "webhook authentication and dedupe"
inv "$SLUG" POST /webhook '{"update_id": 1}'
expect_code 401 "no secret header"
inv "$SLUG" POST /webhook '{"update_id": 1}' "X-Telegram-Bot-Api-Secret-Token: wrong_secret_value_123"
expect_code 401 "wrong secret"
tg_raw '{"update_id": "x"}'
expect_code 400 "malformed update"
new_chat
tg "/start"
expect_code 200 "/start"
expect_reply "I build small Telegram Mini App widgets" "help text sent"
before="$(sent_count)"
tg_raw "$LAST_UPDATE"
expect_jq '.duplicate == true' "repeated update_id is a duplicate"
[[ "$(sent_count)" == "$before" ]] && ok "no second reply for the duplicate" || fail "duplicate update answered twice"

step "manual library: save, list, open, serve, delete"
new_chat
tg $'/save Smoke Clock\n<!doctype html><html><head><title>t</title></head><body><h1>12:00</h1></body></html>'
expect_reply "Saved to your library:.*Smoke Clock" "/save with inline HTML"
stub_calls
expect_jq "[.calls[] | select(.method == \"sendMessage\")][0].params.reply_markup.inline_keyboard[0][0].web_app.url | startswith(\"$PUBLIC/w/\")" "Open is a Mini App button"
WID="$(reply_id)"
[[ -n "$WID" ]] && ok "widget id $WID" || fail "no widget id in the reply"
inv "$SLUG" GET "/w/$WID"
expect_code 200 "GET /w/<id>"
[[ "$(resp_header content-security-policy)" == "sandbox allow-scripts allow-forms allow-popups; default-src 'none';"* ]] && ok "CSP sandbox header" || fail "CSP: $(resp_header content-security-policy)"
[[ "$(resp_header x-content-type-options)" == "nosniff" && "$(resp_header content-type)" == text/html* ]] && ok "nosniff, text/html" || fail "widget headers"
grep -q '<h1>12:00</h1>' "$BODY" && grep -q 'telegram-web-app.js' "$BODY" && ok "body is the saved page plus the Mini App script" || fail "widget body"
tg "/save Replied" "<div>from a reply</div>"
expect_reply "Saved to your library:.*Replied" "/save as a reply"
tg "<!doctype html><html><head><title>Pasted Page</title></head><body>p</body></html>"
expect_reply "Saved to your library:.*Pasted Page" "pasted HTML is saved under its <title>"
tg "/library"
expect_reply "Your widgets:" "/library"
last_reply | grep -q "Smoke Clock" && last_reply | grep -q "Pasted Page" && ok "library lists all three" || fail "library content"
tg "/open smoke clock"
expect_reply "Here it is:.*$WID" "/open by name (case-insensitive)"
tg "/open $WID"
expect_reply "Here it is:" "/open by id"
tg "/delete $WID"
expect_reply "^Deleted\\.$" "/delete"
inv "$SLUG" GET "/w/$WID"
expect_code 404 "deleted widget is gone"
new_chat
tg "/open Smoke Clock"
expect_reply "No widget" "another user cannot open it"
tg "/delete $WID"
expect_reply "No such widget" "or delete it"

step "AI generation (queue) and its failures"
new_chat
n0="$(or_count)"
tg "MOCK_OK a clock"
all_replies | grep -q "Generating your widget" && ok "prompt acknowledged by the webhook" || fail "no Generating… reply"
wait_reply 40 "Your widget is ready" "generated widget delivered"
GID="$(reply_id)"
inv "$SLUG" GET "/w/$GID"
expect_code 200 "generated widget served"
grep -q "Mock clock" "$BODY" && ok "generated page stored" || fail "generated body"
tg "/library"
expect_reply "Mock clock" "generated widget in /library"

new_chat
n1="$(or_count)"
tg "MOCK_429 a timer"
wait_reply 60 "busy or unreachable.*/save" "429 retried, then a polite answer"
[[ "$(( $(or_count) - n1 ))" == 3 ]] && ok "3 attempts for 429" || fail "429 attempts: $(( $(or_count) - n1 ))"

new_chat
tg "/new MOCK_200ERR a counter"
wait_reply 40 "not with a usable widget.*/save" "200 with an error body"

_request POST "$STUB/topup?on=0" ""
new_chat
tg "MOCK_402 a dice"
wait_reply 40 "credit is used up.*kept" "402 opens the breaker, prompt kept"
n2="$(or_count)"
tg "MOCK_OK held prompt"
expect_reply "paused.*kept" "next prompt is held without calling OpenRouter"
[[ "$(or_count)" == "$n2" ]] && ok "no OpenRouter call while paused" || fail "OpenRouter was called while paused"
tg $'/save During Outage\n<p>still works</p>'
expect_reply "Saved to your library:.*During Outage" "/save works while AI is paused"
tg "/library"
expect_reply "During Outage" "/library works while AI is paused"
inv "$SLUG" GET /status "" "Authorization: Bearer $ADMIN"
expect_jq '.breaker.reason == "credits" and .counts.waiting_credit >= 2' "status shows the breaker and held prompts"
_request POST "$STUB/topup" ""
inv "$SLUG" POST /admin/resume "" "Authorization: Bearer $ADMIN"
expect_jq '.requeued >= 2' "resume re-queues held prompts"
wait_reply 40 "Your widget is ready" "held prompts generated after top-up + resume"

new_chat
tg "a bad key please"
wait_reply 40 "refused our key.*kept" "401 from OpenRouter ends politely, prompt kept"
inv "$SLUG" GET /status "" "Authorization: Bearer $ADMIN"
expect_jq '.breaker.reason == "auth"' "401 pauses generation"

if [[ "${REAL_OPENROUTER:-0}" == 1 ]]; then
  step "real openrouter.ai with a dummy key"
  set_env "$SLUG" "$(bot_env)"
  before="$(sent_count)"
  inv "$SLUG" POST /admin/resume "" "Authorization: Bearer $ADMIN"
  expect_jq '.requeued == 1' "held prompt re-queued"
  more_replies() { [[ "$(sent_count)" -gt "$before" ]]; }
  if retry_until 40 more_replies; then expect_reply "refused our key.*/save" "real openrouter.ai 401 ends politely"; else fail "no reply after resume"; fi
fi

[[ "${SMOKE_CLEANUP:-0}" == 1 ]] && delete_service "$SLUG"
finish
