#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# The image installs only what the server bundle loads at run time, so a missing
# module shows only when its code runs: start a configured image and run a query.
#
#   scripts/docker-smoke-query.sh malloy-publisher:smoke-test

set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE="${1:-malloy-publisher:smoke-test}"
NAME=malloy-publisher-smoke-query
PORT=4001
URL="http://localhost:$PORT/api/v0/environments/examples/packages/storefront/models/storefront.malloy/query"

work=$(mktemp -d)
cleanup() {
   docker rm -f "$NAME" >/dev/null 2>&1 || true
   rm -rf "$work"
}
trap cleanup EXIT

fail() {
   echo "✗ $*"
   docker logs "$NAME" 2>&1 | tail -60 || true
   exit 1
}

echo '{"environments":[{"name":"examples","packages":[{"name":"storefront","location":"/examples/storefront"}]}]}' >"$work/publisher.config.json"
chmod 644 "$work/publisher.config.json" # the server reads it as uid 1000

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" -p "127.0.0.1:$PORT:4000" \
   -v "$PWD/examples:/examples:ro" \
   -v "$work/publisher.config.json:/publisher/publisher.config.json:ro" \
   "$IMAGE" >/dev/null

# grep stops reading at the first match; timeout bounds a server that prints neither line.
line=$(grep -m1 -E 'PUBLISHER_READY|PUBLISHER_INIT_FAILED' < <(timeout 180 docker logs -f "$NAME" 2>&1)) || true
case "$line" in
   PUBLISHER_READY*load_errors=0*) echo "✓ the server reached serving with no load errors" ;;
   *) fail "the server did not become ready cleanly: ${line:-no ready line (the container exited, or 180s passed)}" ;;
esac

response=$(curl -sS --max-time 60 -X POST "$URL" -H 'content-type: application/json' \
   -d '{"query":"run: order_items -> by_category","compactJson":true}') \
   || fail "the query request failed"
echo "$response" | jq -e '(.result|fromjson) as $r | ($r|length) > 0 and ($r[0]|has("category"))' >/dev/null \
   || fail "the storefront query did not return category rows: $response"
echo "✓ the storefront query returned category rows"
