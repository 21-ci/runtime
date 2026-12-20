#!/usr/bin/env bash
# Puts @widgetcreatormegabot live once the public domain serves TLS. Secret values are read from
# SECRETS_FILE and are never printed.
#
#   RT_API=… RT_KEY=… PUBLIC_BASE=https://fsn1-1.env.uz ./go-live.sh
#
# Env: SLUG (default widget-bot), SECRETS_FILE (default ~/.config/21cloud/secrets.env, needs
#      TG_WIDGET_BOT_TOKEN, optional OPENROUTER_API_KEY), SOURCE (default ./src, or a .wasm),
#      ADMIN_CHAT_ID (optional Telegram chat for OpenRouter alerts).
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/smoke.sh
source "$HERE/../lib/smoke.sh"
: "${PUBLIC_BASE:?set PUBLIC_BASE, e.g. https://fsn1-1.env.uz}"
SLUG="${SLUG:-widget-bot}"
SECRETS_FILE="${SECRETS_FILE:-$HOME/.config/21cloud/secrets.env}"
secret_from_file() { grep -E "^(export )?$1=" "$SECRETS_FILE" | head -1 | sed -E "s/^(export )?$1=//; s/^[\"']//; s/[\"']\$//"; }

TOKEN="$(secret_from_file TG_WIDGET_BOT_TOKEN)"
[[ -n "$TOKEN" ]] || die "TG_WIDGET_BOT_TOKEN missing in $SECRETS_FILE"
ADMIN="adm_$(rand_hex 16)"
PUBLIC="${PUBLIC_URL_OVERRIDE:-$PUBLIC_BASE/s/$SLUG}"

deploy "${SOURCE:-$HERE/src}" "$SLUG"
set_env "$SLUG" "$(jq -nc --arg u "$PUBLIC" --arg a "${ADMIN_CHAT_ID:-}" '{PUBLIC_URL: $u} + (if $a == "" then {} else {ADMIN_CHAT_ID: $a} end)')"
set_secret "$SLUG" TELEGRAM_BOT_TOKEN "$TOKEN"
set_secret "$SLUG" TELEGRAM_WEBHOOK_SECRET "whs_$(rand_hex 24)"
set_secret "$SLUG" ADMIN_TOKEN "$ADMIN"
OR_KEY="$(secret_from_file OPENROUTER_API_KEY || true)"
[[ -n "$OR_KEY" ]] && set_secret "$SLUG" OPENROUTER_API_KEY "$OR_KEY"

_request POST "$PUBLIC/setup" "" "Authorization: Bearer $ADMIN"
expect_code 200 "setWebhook + setMyCommands via $PUBLIC/setup"
_request GET "$PUBLIC/status" "" "Authorization: Bearer $ADMIN"
jq '{webhook: .webhook | {url, pending_update_count, last_error_message}, counts}' "$BODY"
umask 077; printf '%s\n' "$ADMIN" > "$HERE/.admin-token"
echo "admin token saved to $HERE/.admin-token (not printed)"
finish
