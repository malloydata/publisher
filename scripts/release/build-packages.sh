#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# Build the workspace packages a release or prerelease publishes, in dependency
# order, at the versions their package.json files already declare.
#
#   scripts/release/build-packages.sh <package dir>...
#
# The scaffolder is pinned to this checkout's server version first, and its
# pack contents and built bin are checked before anything publishes it. With
# PIN_EXAMPLES_TAG set (a release), the server's bundled examples are pinned
# to that tag.

set -euo pipefail

want() {
  local dir
  for dir in "${DIRS[@]}"; do
    [ "$dir" = "$1" ] && return 0
  done
  return 1
}

DIRS=("$@")

# A release serves the bundled examples at its own tag; the caller names it.
if [ -n "${PIN_EXAMPLES_TAG:-}" ] && want packages/server; then
  node scripts/release/pin-examples.mjs "$PIN_EXAMPLES_TAG"
fi

for dir in packages/sdk packages/app packages/cli packages/server; do
  if want "$dir"; then
    echo "::group::build $dir"
    (cd "$dir" && NODE_ENV=production bun run build)
    echo "::endgroup::"
  fi
done

if want packages/skills || want packages/create-malloy-package; then
  echo "::group::build packages/skills"
  bun run --cwd packages/skills build
  bun run --cwd packages/skills check-pack
  echo "::endgroup::"
fi

if want packages/create-malloy-package; then
  echo "::group::build packages/create-malloy-package"
  pinned="$(node scripts/release/pin-scaffolder.mjs)"
  echo "scaffolder pins @malloy-publisher/server@${pinned}"
  bun run --cwd packages/create-malloy-package build
  bun run --cwd packages/create-malloy-package check-pack
  BIN="$PWD/packages/create-malloy-package/dist/index.js"
  SMOKE_DIR="$(mktemp -d)"
  (
    cd "$SMOKE_DIR"
    CREATE_MALLOY_PACKAGE_NO_UPDATE_CHECK=1 "$BIN" --version
    CREATE_MALLOY_PACKAGE_NO_UPDATE_CHECK=1 "$BIN" smoke
    test -f smoke/publisher.json
    test -f publisher.config.json
    test -f .claude/skills/malloy-getting-started/SKILL.md
  )
  echo "::endgroup::"
fi
