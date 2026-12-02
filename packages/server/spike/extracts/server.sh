#!/bin/bash
# SPIKE: start this tree's server on a fresh root, one load worker, in the foreground.
#   server.sh <run-dir> [extra env assignments...]
set -euo pipefail
RUN="$1"; shift
HERE="$(cd "$(dirname "$0")" && pwd)"
rm -rf "$RUN"; mkdir -p "$RUN"
cd "$RUN"
exec env \
  PUBLISHER_ROOT="$RUN" \
  PUBLISHER_CONFIG="${SPIKE_CONFIG:-$HERE/publisher.config.json}" \
  PUBLISHER_PORT=47100 \
  PUBLISHER_HOST=127.0.0.1 \
  PUBLISHER_MCP_PORT=47140 \
  PUBLISHER_ADMIN_PORT=47160 \
  PUBLISHER_MCP_CONFIG_FILE_ENABLED=false \
  PUBLISHER_PACKAGE_LOAD_WORKERS=1 \
  SPIKE_EXTRACT_LOG="$RUN/extract-events.jsonl" \
  NODE_ENV=production \
  "$@" \
  bun run "$HERE/../../dist/server.mjs"
