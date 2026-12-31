#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The downgrade check (publisher-v1.md, step 3: "the previous release still
// opens this release's store"): this checkout writes a store with
// `store.secretsKey` set, then the previous release starts on the same root
// and key without re-initializing and must serve what this checkout served;
// then this checkout starts on it again and must apply no migration and serve
// the same.
//
//   bun hammer/store/downgrade.ts                   # to npm's `latest`
//   bun hammer/store/downgrade.ts --to 0.31.3       # to a given release
//   bun hammer/store/downgrade.ts --must-refuse     # each release below the rollback floor
//   bun hammer/store/downgrade.ts --store postgres  # the store in Postgres (needs Docker)
//   bun hammer/store/downgrade.ts --built           # this checkout's dist/ build, not its sources
//
// The store holds what stores.ts populates: a configured environment and
// package, an API-created environment, connection and package, both packages
// at 1.0.0, and one materialization run. No warehouse. The previous release
// must find no entry stored as two copies that differ, and its start must
// leave every secret encrypted. It then writes a connection, which this
// checkout must serve, and encrypt.
//
// `--must-refuse` starts, on one store, every published release that cannot
// roll back to: each 0.31.x before 0.31.3, the last 0.30.x and the last
// 0.29.x. Each must refuse the store and leave it as this checkout wrote it.
//
// Exits 1, naming each failed check. Writes a downgrade-report-*.json for the
// store and mode to HAMMER_LOG_DIR.

import fs from "fs";
import path from "path";
import {
   brief,
   type Build,
   dumpStore,
   ensureRelease,
   http,
   latestRelease,
   postgres,
   publishedReleases,
   startServer,
   workDir,
   writeResult,
} from "./lib";
import { layout, PASSWORD, pgConnection, populate, readBack } from "./stores";

interface Args {
   to?: string;
   built: boolean;
   mustRefuse: boolean;
   store: "duckdb" | "postgres";
}

function parseArgs(argv: string[]): Args {
   const out: Args = { built: false, mustRefuse: false, store: "duckdb" };
   for (let i = 0; i < argv.length; i++) {
      if (argv[i] === "--to") out.to = argv[++i];
      else if (argv[i] === "--built") out.built = true;
      else if (argv[i] === "--must-refuse") out.mustRefuse = true;
      else if (argv[i] === "--store" && /^(duckdb|postgres)$/.test(argv[i + 1]))
         out.store = argv[++i] as Args["store"];
      else {
         console.error(
            "Usage: bun hammer/store/downgrade.ts [--to <version> | --must-refuse] [--store duckdb|postgres] [--built]",
         );
         process.exit(2);
      }
   }
   return out;
}

/** The oldest release that opens a store of this checkout (docs/migrations.md, "Rolling back a release"). */
const FLOOR = [0, 31, 3] as const;

/** Every published release of the floor's minor below it, and the last of each of the two minors before. */
function belowFloor(): { version: string; code: string }[] {
   const patches = (minor: number) =>
      publishedReleases()
         .map((v) => v.split(".").map(Number))
         .filter(([major, m]) => major === FLOOR[0] && m === minor)
         .map(([, , patch]) => patch)
         .sort((a, b) => a - b);
   return [
      ...patches(FLOOR[1])
         .filter((patch) => patch < FLOOR[2])
         .map((patch) => ({
            version: `${FLOOR[0]}.${FLOOR[1]}.${patch}`,
            code: "PUBLISHER_STORE_SCHEMA_MISMATCH",
         })),
      ...[FLOOR[1] - 1, FLOOR[1] - 2].map((minor) => ({
         version: `${FLOOR[0]}.${minor}.${patches(minor).at(-1)}`,
         code: "PUBLISHER_STORE_TOO_NEW",
      })),
   ];
}

const args = parseArgs(process.argv.slice(2));
const older = args.mustRefuse
   ? belowFloor()
   : [{ version: args.to ?? latestRelease(), code: "" }];
for (const { version } of older) ensureRelease(version);
const self: Build = args.built ? { kind: "main" } : { kind: "main-src" };

const dir = workDir(`downgrade-${args.store}`);
fs.mkdirSync(path.join(dir, "root"), { recursive: true });
const l = layout(dir, "environments", true);
const failures: string[] = [];
const report: Record<string, unknown> = { older, store: args.store, dir };

const pg = args.store === "postgres" ? await postgres() : undefined;
await pg?.resetDb("store");
const env: Record<string, string> = {
   PUBLISHER_STORE_SECRETS_KEY: Buffer.from(
      crypto.getRandomValues(new Uint8Array(32)),
   ).toString("base64"),
   ...(pg && {
      PUBLISHER_STORE_BACKEND: "postgres",
      PUBLISHER_STORE_POSTGRES_URL: `postgres://${pg.user}:${pg.password}@${pg.host}:${pg.hostPort}/store`,
   }),
};

/** Fail when the stopped store holds the connections' password as plaintext. */
async function expectEncrypted(when: string): Promise<void> {
   const held = pg
      ? await Promise.all(
           ["connections", "storage_destinations", "secrets"].map((table) =>
              pg.query(
                 "store",
                 `SELECT to_jsonb(t)::text AS row FROM ${table} t`,
              ),
           ),
        )
      : await dumpStore(path.join(l.root, "publisher.db"));
   const text = JSON.stringify(held);
   // An encrypted value names its format, so finding none means none was read.
   if (!text.includes("$pubsec$")) {
      failures.push(`${when}, the store holds no encrypted secret`);
   }
   if (text.includes(PASSWORD)) {
      failures.push(`${when}, the store holds a secret as plaintext`);
   }
}

/** Start `build` on the store without init, read what it serves, and run `then` on it. */
async function reopen(
   build: Build,
   label: string,
   then?: (base: string) => Promise<void>,
) {
   const s = await startServer({
      build,
      root: l.root,
      config: l.config,
      init: false,
      env,
      label,
      logDir: dir,
   });
   try {
      const boot = await s.settle(120_000);
      const ready = boot.state === "ready";
      const read = ready ? await readBack(s, "environments") : {};
      if (ready) await then?.(s.base);
      return { boot, read, output: s.output() };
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
            `${who} reads ${key} as ${JSON.stringify(actual[key])}, expected ${JSON.stringify(expected[key])}`,
      );
}

const written = await populate(l, self, "this-checkout", env);
report.thisCheckout = written;
const expected = written.read as Record<string, unknown>;
if ((written.boot as { state?: string })?.state !== "ready") {
   failures.push(
      `this checkout did not reach ready: ${JSON.stringify(written.boot)}`,
   );
}
// Else a comparison of fields that no one answers would pass.
const runs = (expected?.runControlFields ?? []) as unknown[][];
if (runs.length === 0 || runs.some(([, , , version]) => version !== "1.0.0")) {
   failures.push(
      `this checkout does not answer version 1.0.0 for its runs: ${JSON.stringify(runs)}`,
   );
}
const contracts = Object.entries(
   (expected?.contracts ?? {}) as Record<string, unknown[]>,
);
if (
   contracts.length === 0 ||
   contracts.some(([, [status, , hash]]) => status !== 200 || !hash)
) {
   failures.push(
      `this checkout does not answer each version's contract: ${JSON.stringify(contracts)}`,
   );
}
await expectEncrypted("after this checkout wrote it");

if (args.mustRefuse) {
   for (const { version, code } of older) {
      const refused = await reopen(
         { kind: "release", version },
         `release-${version}`,
      );
      report[`v${version}`] = refused.boot;
      if (refused.boot.state === "ready" || !refused.output.includes(code)) {
         failures.push(
            `v${version} did not refuse the store with ${code}: ${JSON.stringify(refused.boot)}`,
         );
      }
   }
} else {
   const [{ version }] = older;
   const who = `v${version}`;
   const release: Build = { kind: "release", version };
   const previous = await reopen(release, `release-${version}`);
   report.previousRelease = { boot: previous.boot, read: previous.read };
   if (previous.boot.state !== "ready") {
      failures.push(
         `${who} did not reach ready on this checkout's store: ${JSON.stringify(previous.boot)}`,
      );
   } else {
      failures.push(...differences(who, previous.read));
      if (previous.output.includes("two copies that differ")) {
         failures.push(`${who} warns of an entry stored as two copies`);
      }
      await expectEncrypted(`after ${who} started`);
      await reopen(release, `release-${version}-writes`, async (base) => {
         const reply = await http(
            base,
            "POST",
            "/api/v0/environments/apienv/connections/fromolder",
            pgConnection("fromolder"),
         );
         report.wrote = brief(reply, 200);
         if (reply.status >= 300) {
            failures.push(`${who} answers ${reply.status} to a new connection`);
         }
      });
      const api = expected.apienv as { connections: string[] };
      api.connections = [...api.connections, "fromolder"].sort();
   }
}

const back = await reopen(self, "this-checkout-again");
report.thisCheckoutAgain = { boot: back.boot, read: back.read };
if (back.boot.state !== "ready") {
   failures.push(
      `this checkout did not reach ready afterwards: ${JSON.stringify(back.boot)}`,
   );
} else {
   failures.push(...differences("this checkout, again,", back.read));
   const remigrated = back.output.match(/applied \d+ migration\(s\)[^\n"]*/);
   if (remigrated) {
      failures.push(`this checkout re-migrated the store: ${remigrated[0]}`);
   }
   const unsettled = back.output.match(/store_entry_\w+/);
   if (unsettled) {
      failures.push(`this checkout warns ${unsettled[0]} afterwards`);
   }
   await expectEncrypted("after this checkout started again");
}
await pg?.stop();

report.failures = failures;
console.error(
   `wrote ${writeResult(`downgrade-report-${args.store}${args.mustRefuse ? "-must-refuse" : ""}`, report)}`,
);
const what = `${args.mustRefuse ? "refused by" : "downgrade to"} ${older.map((o) => `v${o.version}`).join(", ")} (${args.store})`;
if (failures.length > 0) {
   console.error(`${what}: ${failures.length} failure(s)`);
   for (const f of failures) console.error(`  - ${f}`);
   process.exit(1);
}
console.error(
   `${what}: as expected, and this checkout reopened its store unchanged`,
);
process.exit(0);
