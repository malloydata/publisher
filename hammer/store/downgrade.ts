#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The downgrade check (publisher-v1.md, step 3: "the previous release still
// opens this release's store"): this checkout writes a store, then the
// previous release starts on the same root without re-initializing and must
// serve what this checkout served; then this checkout starts on it again and
// must apply no migration and serve the same.
//
//   bun hammer/store/downgrade.ts               # to npm's `latest`
//   bun hammer/store/downgrade.ts --to 0.18.10  # to a given release
//   bun hammer/store/downgrade.ts --built       # this checkout's dist/ build, not its sources
//
// The store holds what stores.ts populates: a configured environment and
// package, an API-created environment, connection and package, both packages
// at 1.0.0, and one materialization run. No Docker and no warehouse. Before a
// release older than 0.31.0 opens it, cfgpkg also gets a stored binding, which
// this checkout must then find outdated and delete (storage/store_mark.ts).
//
// Exits 1, naming each failed check, when the release does not reach ready,
// lists or serves anything differently, or this checkout re-migrates the
// store on the way back. Writes downgrade-report.json to HAMMER_LOG_DIR.

import { DuckDBInstance } from "@duckdb/node-api";
import fs from "fs";
import path from "path";
import {
   brief,
   type Build,
   dumpStore,
   ensureRelease,
   http,
   latestRelease,
   startServer,
   workDir,
   writeResult,
} from "./lib";
import { layout, populate, readBack } from "./stores";

function parseArgs(argv: string[]): { to?: string; built: boolean } {
   const out: { to?: string; built: boolean } = { built: false };
   for (let i = 0; i < argv.length; i++) {
      if (argv[i] === "--to") out.to = argv[++i];
      else if (argv[i] === "--built") out.built = true;
      else {
         console.error(
            "Usage: bun hammer/store/downgrade.ts [--to <version>] [--built]",
         );
         process.exit(2);
      }
   }
   return out;
}

const args = parseArgs(process.argv.slice(2));
const to = args.to ?? latestRelease();
ensureRelease(to);
const self: Build = args.built ? { kind: "main" } : { kind: "main-src" };

const dir = workDir("downgrade");
fs.mkdirSync(path.join(dir, "root"), { recursive: true });
const l = layout(dir, "environments", true);
const failures: string[] = [];
const report: Record<string, unknown> = { to, dir };

const written = await populate(l, self, "this-checkout");
report.thisCheckout = written;
const expected = written.read as Record<string, unknown>;
if ((written.boot as { state?: string })?.state !== "ready") {
   failures.push(
      `this checkout did not reach ready: ${JSON.stringify(written.boot)}`,
   );
}

const [major, minor] = to.split(".").map(Number);
/** Whether `to` ignores version_bindings, so what it leaves there is outdated. */
const ignoresBindings = major === 0 && minor < 31;
const store = path.join(l.root, "publisher.db");

/** Give cfgpkg a stored binding, in the stopped store. */
async function storeBinding(): Promise<void> {
   const instance = await DuckDBInstance.create(store);
   const connection = await instance.connect();
   try {
      await connection.run(
         `INSERT OR REPLACE INTO version_bindings
             (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding)
          SELECT environment_id, package_name, version_id, content_hash, manifest_path, NULL, '{}'
          FROM versions WHERE package_name = 'cfgpkg'`,
      );
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

/** How many stored bindings and marks the stopped store holds. */
async function bindingsAndMarks() {
   const dump = await dumpStore(store);
   if (typeof dump === "string") return dump;
   return {
      bindings: dump.version_bindings?.length,
      marks: dump.syncs?.filter((row) =>
         String(row.environment_id).startsWith("publisher:store-mark"),
      ).length,
   };
}

/** Fail unless the stopped store holds these. */
async function expectBindings(when: string, bindings: number, marks: number) {
   const held = await bindingsAndMarks();
   report[`bindings ${when}`] = held;
   if (JSON.stringify(held) !== JSON.stringify({ bindings, marks })) {
      failures.push(
         `${when}, the store holds ${JSON.stringify(held)}, expected ${JSON.stringify({ bindings, marks })}`,
      );
   }
}

if (ignoresBindings) {
   await storeBinding();
   await expectBindings("before the downgrade", 1, 1);
}

/** Start `build` on the store without init, and read what it serves. */
async function reopen(build: Build, label: string) {
   const s = await startServer({
      build,
      root: l.root,
      config: l.config,
      init: false,
      label,
      logDir: dir,
   });
   try {
      const boot = await s.settle(120_000);
      const read =
         boot.state === "ready" ? await readBack(s, "environments") : {};
      const versions = brief(
         await http(
            s.base,
            "GET",
            "/api/v0/environments/cfg/packages/cfgpkg/versions",
         ),
         300,
      );
      return { boot, read, versions, output: s.output() };
   } finally {
      await s.stop();
   }
}

/** Each key `expected` reads that `actual` reads differently. */
function differences(who: string, actual: Record<string, unknown>): string[] {
   return Object.keys(expected)
      .filter(
         (key) => JSON.stringify(actual[key]) !== JSON.stringify(expected[key]),
      )
      .map(
         (key) =>
            `${who} reads ${key} as ${JSON.stringify(actual[key])}, this checkout wrote ${JSON.stringify(expected[key])}`,
      );
}

const previous = await reopen(
   { kind: "release", version: to },
   `release-${to}`,
);
report.previousRelease = {
   boot: previous.boot,
   read: previous.read,
   versions: previous.versions,
};
if (previous.boot.state !== "ready") {
   failures.push(
      `v${to} did not reach ready on this checkout's store: ${JSON.stringify(previous.boot)}`,
   );
} else {
   failures.push(...differences(`v${to}`, previous.read));
}

if (ignoresBindings) await expectBindings(`after v${to} ran`, 1, 0);

const back = await reopen(self, "this-checkout-again");
if (ignoresBindings) await expectBindings("after this checkout's return", 0, 1);
report.thisCheckoutAgain = { boot: back.boot, read: back.read };
if (back.boot.state !== "ready") {
   failures.push(
      `this checkout did not reach ready after v${to} ran: ${JSON.stringify(back.boot)}`,
   );
} else {
   failures.push(...differences("this checkout, again", back.read));
   const remigrated = back.output.match(/applied \d+ migration\(s\)[^\n"]*/);
   if (remigrated) {
      failures.push(
         `this checkout re-migrated the store after v${to} ran: ${remigrated[0]}`,
      );
   }
}

report.failures = failures;
console.error(`wrote ${writeResult("downgrade-report", report)}`);
if (failures.length > 0) {
   console.error(`downgrade to v${to}: ${failures.length} failure(s)`);
   for (const f of failures) console.error(`  - ${f}`);
   process.exit(1);
}
console.error(
   `downgrade to v${to}: the release served this checkout's store, and this checkout reopened it unchanged`,
);
process.exit(0);
