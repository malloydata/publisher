#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# The image installs only the packages in packages/server/externals.ts, pruned. Import
# each one inside the image so a driver the prune broke fails here, not on first use.
# This covers each package's top-level import graph, not a require made lazily inside a function.
# @malloydata/render is only resolved: importing it needs a browser (window).
#
#   scripts/docker-smoke-externals.sh malloy-publisher:smoke-test

set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE="${1:-malloy-publisher:smoke-test}"

# externals.ts is not in the image, so read it here. pg-native is listed but never installed.
entries=$(bun -e 'import { EXTERNALS } from "./packages/server/externals.ts"; console.log(EXTERNALS.filter((e) => e !== "pg-native").join(" "))')
[ -n "$entries" ] || { echo "✗ no entries read from packages/server/externals.ts"; exit 1; }

# shellcheck disable=SC2086 # entries is a space-separated list of package names
docker run --rm --entrypoint bun -w /publisher/packages/server "$IMAGE" -e '
const failed = [];
for (const entry of process.argv.slice(1)) {
  try {
    if (entry === "@malloydata/render") import.meta.resolve(entry); else await import(entry);
    console.log("✓ " + entry);
  }
  catch (e) { failed.push(entry); console.log("✗ " + entry + ": " + (e instanceof Error ? e.message : e)); }
}
if (failed.length) { console.log("✗ not importable from the image: " + failed.join(", ")); process.exit(1); }
' $entries
