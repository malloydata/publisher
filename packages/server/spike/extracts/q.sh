#!/bin/bash
# SPIKE: run one Malloy query against a spike package over REST; print status + result or error.
#   q.sh <package> <model> '<malloy>'
PKG="$1"; MODEL="$2"; Q="$3"
BODY=$(jq -n --arg q "$Q" '{query: $q, compactJson: true}')
OUT=$(curl -s -w '\n%{http_code}' -X POST \
  "http://127.0.0.1:47100/api/v0/environments/spike/packages/$PKG/models/$MODEL/query" \
  -H 'content-type: application/json' -d "$BODY")
CODE=$(echo "$OUT" | tail -1)
JSON=$(echo "$OUT" | sed '$d')
echo "--- $PKG: $Q"
echo "HTTP $CODE"
if [ "$CODE" = 200 ]; then
  echo "$JSON" | jq -r '.result' | jq -c '.'
  echo "$JSON" | jq -c '{path: (.queryPath // .path // null)}' 2>/dev/null | head -c 600; echo
else
  echo "$JSON" | jq -c '{code, message}' 2>/dev/null || echo "$JSON"
fi
