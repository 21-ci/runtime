#!/usr/bin/env bash
# Unauthenticated probe of every /v1 route in openapi.json against a running rt-server.
# Usage: security_probe.sh <base_url> [openapi.json] [peer_host:port]
set -u
BASE=${1:?base url}; SPEC=${2:-openapi/openapi.json}; PEER=${3:-}
fail=0
while read -r m p; do
  url="$BASE$(echo "$p" | sed -E 's/\{[^}]+\}/x/g')"
  code=$(curl -s -o /dev/null -w '%{http_code}' -X "${m^^}" -H 'content-type: application/json' -d '{}' "$url")
  case "$code" in 401|403) s=ok;; *) s=OPEN; fail=1;; esac
  printf '%s %s %s %s\n' "$s" "$code" "${m^^}" "$p"
done < <(jq -r '.paths|to_entries[]|select(.key|startswith("/v1"))|.key as $p|.value|keys[]|select(test("get|post|put|patch|delete"))|"\(.) \($p)"' "$SPEC")
echo "--- heartbeat anonymous:"; curl -s "$BASE/v1/heartbeat"; echo
echo "--- healthz:"; curl -s "$BASE/healthz"; echo
if [ -n "$PEER" ]; then
  echo "--- peer port without client cert:"
  curl -sk -m5 -o /dev/null -w 'https=%{http_code}\n' "https://$PEER/" ; echo "curl_exit=$?"
  curl -s -m5 -o /dev/null -w 'http=%{http_code}\n' "http://$PEER/" ; echo "curl_exit=$?"
fi
exit $fail
