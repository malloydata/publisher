#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Makes a fresh git worktree (or clone) ready to run specs: checks Bun against
# package.json's `engines.bun`, installs dependencies, and generates the API
# types the server, SDK and CLI specs import. A worktree without them fails on
# "Cannot find module", which reads as a broken change and is not one.
#
#   scripts/dev/worktree-bootstrap.sh            install + generated types
#   scripts/dev/worktree-bootstrap.sh --build    also `bun run build` (the built
#                                                SDK, server bundle and DuckDB
#                                                extensions: Console, e2e and
#                                                integration specs need it)
#   scripts/dev/worktree-bootstrap.sh --pre-push opt this worktree in to the
#                                                pre-push checks
#                                                (install-pre-push.sh)
#
# It installs no git hook unless asked: --pre-push opts this worktree alone in
# (a worktree-level core.hooksPath), never the clone's shared hooks directory.
#
# Idempotent. A stamp in node_modules records what the last run saw (bun.lock,
# package.json, the OpenAPI specs, the Bun version); when none changed it does
# nothing and returns in under a second. Run it from anywhere in the worktree.
#
# BOOTSTRAP_ALLOW_OLD_BUN=1 turns the Bun version failure into a warning.

set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"

want_build=0
want_hook=0
for arg in "$@"; do
  case "$arg" in
    --build) want_build=1 ;;
    --pre-push) want_hook=1 ;;
    -h | --help) sed -n '/^# Makes/,/^set /{/^set /!p;}' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "worktree-bootstrap: unknown argument $arg" >&2; exit 2 ;;
  esac
done

if ! command -v bun > /dev/null; then
  echo "worktree-bootstrap: bun is not on PATH; install it from https://bun.sh" >&2
  exit 1
fi

# `engines.bun` is a floor such as ">=1.4.4".
required=$(sed -n 's/^[[:space:]]*"bun":[[:space:]]*">=\{0,1\}\([0-9][0-9.]*\)".*/\1/p' package.json | head -n 1)
have=$(bun --version)
if [ -n "$required" ] && [ "$(printf '%s\n%s\n' "$required" "$have" | sort -V | head -n 1)" != "$required" ]; then
  msg="bun $have is older than the $required package.json requires (engines.bun); upgrade with 'bun upgrade'"
  if [ "${BOOTSTRAP_ALLOW_OLD_BUN:-}" = "1" ]; then
    echo "worktree-bootstrap: warning: $msg" >&2
  else
    echo "worktree-bootstrap: $msg (BOOTSTRAP_ALLOW_OLD_BUN=1 to go on anyway)" >&2
    exit 1
  fi
fi

hash_of() { if command -v shasum > /dev/null; then shasum -a 256; else sha256sum; fi | cut -d' ' -f1; }
fingerprint() {
  # The inputs of install and type generation, and the Bun that ran them.
  { echo "bun $have"; cat bun.lock package.json packages/*/package.json api-doc.yaml scripts/generate-api-client.mjs scripts/add-license-headers.mjs packages/sdk/openapitools.json 2> /dev/null; } | hash_of
}

stamp=node_modules/.worktree-bootstrap
now=$(fingerprint)
generated=(packages/server/src/api.ts packages/sdk/src/client/api.ts packages/cli/src/api/generated/index.ts)

fresh=1
[ -d node_modules ] && [ "$(cat "$stamp" 2> /dev/null)" = "$now" ] || fresh=0
for f in "${generated[@]}"; do [ -f "$f" ] || fresh=0; done

if [ "$fresh" = 1 ]; then
  echo "worktree-bootstrap: dependencies and generated types are current"
else
  echo "worktree-bootstrap: bun install"
  bun install
  # The SDK client comes from openapi-generator-cli (Java); about a minute.
  echo "worktree-bootstrap: bun run generate-api-types (sdk, server, cli)"
  bun run generate-api-types
  bun run generate-api-types:cli
  echo "$now" > "$stamp"
fi

if [ "$want_build" = 1 ]; then
  # `bun run build` is incremental enough to rerun; it is only skipped above
  # when the caller did not ask for it.
  echo "worktree-bootstrap: bun run build"
  bun run build
fi

if [ "$want_hook" = 1 ]; then
  scripts/dev/install-pre-push.sh || echo "worktree-bootstrap: warning: the pre-push hook was not installed" >&2
fi

echo "worktree-bootstrap: ready (bun $have). Run specs with a path filter, e.g. bun test ./scripts"
