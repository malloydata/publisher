#!/bin/bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

if [ $# -gt 1 ]; then
  echo "Usage: $0 [NEW_VERSION]"
  echo "If NEW_VERSION is omitted, the latest version from npm is used."
  exit 1
fi

if [ $# -eq 1 ]; then
  NEW_VERSION=$1
else
  NEW_VERSION=$(npm view @malloydata/malloy version 2>/dev/null)
  if [ -z "$NEW_VERSION" ]; then
    echo "Failed to fetch latest version from npm"
    exit 1
  fi
  echo "Latest @malloydata/malloy from npm: $NEW_VERSION"
fi

# @malloydata/malloy-explorer is not always published for every @malloydata/malloy release;
# when missing, use the current latest on npm.
set_malloy_explorer_version_spec() {
  local published
  if published=$(npm view "@malloydata/malloy-explorer@${NEW_VERSION}" version 2>/dev/null) && [ -n "$published" ]; then
    MALLOY_EXPLORER_VERSION_SPEC="^${NEW_VERSION}"
    echo "  malloy-explorer: $MALLOY_EXPLORER_VERSION_SPEC (published for $NEW_VERSION)"
  else
    MALLOY_EXPLORER_VERSION=$(npm view @malloydata/malloy-explorer version 2>/dev/null)
    if [ -z "$MALLOY_EXPLORER_VERSION" ]; then
      echo "Failed to fetch @malloydata/malloy-explorer version from npm" >&2
      exit 1
    fi
    MALLOY_EXPLORER_VERSION_SPEC="${MALLOY_EXPLORER_VERSION}"
    echo "  malloy-explorer: $MALLOY_EXPLORER_VERSION_SPEC (no ${NEW_VERSION} on npm; using latest published)"
  fi
}

set_malloy_explorer_version_spec

# Point every @malloydata dependency and resolution at the new version. A
# patchedDependencies entry is carried to the new version (key and patch file
# renamed) rather than rewritten as a version spec, which would break
# `bun install`; its warning is repeated at the end, past the install output.
REWRITE_OUTPUT=$(node scripts/rewrite-malloy-versions.mjs "$NEW_VERSION" "$MALLOY_EXPLORER_VERSION_SPEC" 2>&1) || {
  echo "$REWRITE_OUTPUT" >&2
  exit 1
}
echo "$REWRITE_OUTPUT"
PATCH_WARNINGS=$(echo "$REWRITE_OUTPUT" | grep '^WARNING:' || true)

echo "Updated all @malloydata/* packages to ^$NEW_VERSION (except @malloydata/malloy-explorer; see above)."

# Pull the new versions so bun.lock records the @duckdb/node-api version the
# new Malloy resolves to, then align the DuckDB build-time knobs (CLI install,
# Dockerfile) to it. A Malloy bump can move that engine to a new DuckDB
# version; syncing here keeps the baked CLI/extensions on the same version the
# runtime reads, with no manual follow-up step.
echo "Pulling new versions with 'bun install'..."
bun install

#
# DuckDB is held at 2.0.1 on purpose, and this script does not move it. The
# root package.json "resolutions" pin @duckdb/node-api and
# @duckdb/node-bindings to 2.0.1-r.1, so the install above resolves Malloy's
# DuckDB connector to that version whatever the connector itself asks for
# (0.0.443 asks for an older one), and the sync below then finds nothing to
# change. Leave those two resolution lines alone in a Malloy upgrade: without
# them the sync would pin the server and the Dockerfile to the connector's own
# DuckDB version, a downgrade. Moving DuckDB is a change of its own: edit the
# two resolutions, then run sync-duckdb-version.js --write.
echo "Syncing DuckDB build version to the @duckdb/node-api engine the install resolved..."
echo "  (DuckDB is held by the root package.json resolutions; a Malloy upgrade does not move it.)"
bun scripts/sync-duckdb-version.js --write

# Keep the root "pg" resolution, and packages/server's direct pg dependency,
# equal to what @malloydata/db-postgres declares, so the server's own pg calls
# run the same driver the connector is built and tested against.
# sync-pg-version.js rewrites both to match; the install below applies them to
# bun.lock.
echo "Syncing the pg pins to @malloydata/db-postgres..."
bun scripts/sync-pg-version.js --write
bun install

# The storefront example's page loads a committed browser copy of
# @malloydata/malloy-filter, and test:examples fails until that copy's banner
# names the installed version. Regenerate it from what bun just installed.
echo "Re-vendoring @malloydata/malloy-filter for the storefront example..."
node scripts/vendor-malloy-filter.mjs

echo
echo "Saved models: run packages/server/src/service/address/compiler_output.spec.ts"
echo "and write the values it shows into compiler_output.json beside it."

# Every place Publisher keeps its own copy of compiler knowledge carries a
# MALLOY-GAP marker. List them, so the upgrade can delete any whose Malloy API
# has now landed.
echo
echo "MALLOY-GAP markers (delete a site whose Malloy API this version adds):"
node scripts/malloy-gaps.mjs --summary

if [ -n "$PATCH_WARNINGS" ]; then
  echo
  echo "$PATCH_WARNINGS" >&2
fi
