#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Keep the root `pg` resolution equal to the version @malloydata/db-postgres
 * declares, so Publisher runs the exact Postgres driver Malloy's connector is
 * built and tested against.
 *
 * `pg` comes in through @malloydata/db-postgres, which declares its own pg
 * (`^8.23.1` as of 0.0.441), and is also a direct dependency of packages/server.
 * Publisher does use pg's own API beside Malloy's connector: connection.ts
 * builds the PoolConfig the connector hands `new Pool(...)` and wraps a
 * PoolClient as the connector's Client, postgres_conninfo.ts opens its own
 * Client (connectPgClient, e.g. for a load's advisory lock), and
 * catalog_admin.ts opens Clients for DuckLake catalog administration. Those calls must run
 * against the same driver the connector is built and tested against, so the
 * root `resolutions.pg` forces one pg for both. PR #786 added that resolution
 * (8.16.3), riding in with the theming family bump; this script keeps it in
 * lockstep with the connector instead of leaving it a hand-maintained
 * constant, mirroring scripts/sync-duckdb-version.js.
 *
 * packages/server/package.json declares the same version as its direct `pg`
 * dependency, and this script checks and rewrites that entry with the
 * resolution: the resolution forces the installed driver either way, but a
 * stale direct pin (8.7.3 beside a resolution of 8.23.1, found in #2052)
 * misstates which pg the server is written against.
 *
 * Policy: PLAIN-TRACK. The resolution is set to exactly what
 * @malloydata/db-postgres declares. To move Publisher's pg, bump pg upstream in
 * @malloydata/db-postgres; the next Malloy bump carries Publisher along.
 *
 * The source of truth is the version @malloydata/db-postgres declares in
 * bun.lock, NOT the top-level `pg` entry -- that is our own resolution reflected
 * back at us. This mirrors duckdb-version.js reading the nested
 * @malloydata/db-duckdb entry rather than the top-level one.
 *
 * Usage:
 *   bun scripts/sync-pg-version.js            # check; exit 1 on drift
 *   bun scripts/sync-pg-version.js --write    # rewrite both pins to match
 *   bun scripts/sync-pg-version.js --print    # print the bare target version
 *
 * `--root=<dir>` reads and writes the repository at <dir> instead (for tests).
 */

import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

const ROOT_ARG = process.argv.find((arg) => arg.startsWith("--root="));
const REPO_ROOT = ROOT_ARG
  ? path.resolve(ROOT_ARG.slice("--root=".length))
  : path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SERVER_PACKAGE = "packages/server/package.json";

/** Each pin: its prefix, version and suffix as three groups. */
const RESOLUTION_PG = /("resolutions":\s*\{[^}]*?"pg":\s*")([^"]+)(")/;
const SERVER_PG = /("dependencies":\s*\{[^}]*?"pg":\s*")([^"]+)(")/;

const WRITE = process.argv.includes("--write");
const PRINT = process.argv.includes("--print");

function fail(message) {
  console.error(`✗ ${message}`);
  process.exit(1);
}

function read(relPath) {
  const abs = path.join(REPO_ROOT, relPath);
  if (!fs.existsSync(abs)) {
    fail(`Expected file not found: ${relPath}`);
  }
  return fs.readFileSync(abs, "utf8");
}

/**
 * Parse a version spec to [major, minor, patch], stripping any range operator
 * (^, ~, >=) and pre-release/build suffix, then re-join to an exact
 * major.minor.patch pin. Mirrors duckdb-version.js's toReleaseVersion regex
 * approach (no semver dependency).
 */
function normalizeVersion(raw) {
  const m = String(raw).match(/(\d+)\.(\d+)\.(\d+)/);
  if (!m) {
    fail(`Could not parse a version from "${raw}".`);
  }
  return `${m[1]}.${m[2]}.${m[3]}`;
}

/**
 * The pg version @malloydata/db-postgres declares in bun.lock -- "what the
 * connector uses". Reads the nested dependency, not the top-level `pg` entry
 * (which is our resolution). bun.lock is JSONC; match the spec directly.
 */
function connectorPgSpec() {
  const lock = read("bun.lock");
  const m = lock.match(
    /"@malloydata\/db-postgres":\s*\[[^\]]*?"dependencies":\s*\{[^}]*?"pg":\s*"([^"]+)"/,
  );
  if (!m) {
    fail(
      "@malloydata/db-postgres pg dependency not found in bun.lock. Run " +
        '"bun install" first, or confirm @malloydata/db-postgres is a dependency.',
    );
  }
  return m[1];
}

/** A pin's version literal, or null if the file does not declare it. */
function pinned(text, pattern) {
  const m = text.match(pattern);
  return m ? m[2] : null;
}

function main() {
  const connector = connectorPgSpec();
  const pkgText = read("package.json");
  const current = pinned(pkgText, RESOLUTION_PG);

  // Plain-track: pin the resolution to exactly what the connector declares.
  const target = normalizeVersion(connector);

  if (PRINT) {
    process.stdout.write(target);
    return;
  }

  console.log(
    `pg (via @malloydata/db-postgres): connector declares ${connector}, ` +
      `target ${target}\n`,
  );

  if (current === null) {
    fail(
      "root resolutions.pg is not set. It pins pg to the connector's version " +
        "so Publisher and Malloy stay on the same driver; re-add it, or drop " +
        "this sync if pg should track the connector without a resolution.",
    );
  }

  const serverText = read(SERVER_PACKAGE);
  const serverPg = pinned(serverText, SERVER_PG);
  if (serverPg === null) {
    fail(
      `${SERVER_PACKAGE} declares no "pg" dependency. The server calls pg ` +
        "directly, so it declares the driver it is written against; re-add " +
        "it, or update scripts/sync-pg-version.js if that changed.",
    );
  }

  const pins = [
    {
      label: "root resolutions.pg",
      file: "package.json",
      text: pkgText,
      current,
      pattern: RESOLUTION_PG,
    },
    {
      label: `${SERVER_PACKAGE} dependencies.pg`,
      file: SERVER_PACKAGE,
      text: serverText,
      current: serverPg,
      pattern: SERVER_PG,
    },
  ];
  for (const pin of pins) {
    const ok = pin.current === target;
    console.log(`  ${ok ? "✓" : "✗"} ${pin.label}: ${pin.current}`);
  }
  const drifted = pins.filter((pin) => pin.current !== target);

  if (drifted.length === 0) {
    console.log("\n✓ pg pins already match the connector-synced target.");
    return;
  }

  if (WRITE) {
    for (const pin of drifted) {
      const updated = pin.text.replace(pin.pattern, `$1${target}$3`);
      fs.writeFileSync(path.join(REPO_ROOT, pin.file), updated);
      console.log(`      -> rewrote ${pin.label} to ${target}`);
    }
    console.log(
      "\npg pins rewritten. Run `bun install` to apply them to bun.lock.",
    );
    return;
  }

  const found = drifted
    .map((pin) => `${pin.label} is ${pin.current}`)
    .join(", ");
  fail(
    `pg drift: ${found}, but @malloydata/db-postgres wants ${target}. Run ` +
      "`bun scripts/sync-pg-version.js --write` (then `bun install`) to " +
      "adopt it.",
  );
}

main();
