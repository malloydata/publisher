#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Builds the release store fixtures,
// packages/server/tests/fixtures/stores/publisher-<v>.db.gz:
// each is the publisher.db a released server wrote, populated through its
// own API (stores.ts: a configured environment and package, an API-created
// environment, connection and package, and one materialization run), then
// stopped, checkpointed and gzipped (a store is mostly empty blocks: 5-7 MB
// raw, 13-21 KB gzipped). store_upgrade.integration.spec.ts migrates a copy
// of each and reads every row back.
//
//   bun hammer/store/build_fixtures.ts [version ...]
//
// Each release is installed from npm under HAMMER_STORE_RELEASES_DIR the
// first time. No Docker and no warehouse: the connections are Postgres rows
// that are never dialled. Run it with HAMMER_STORE_WORK_DIR under /tmp: the
// store records the absolute paths of its packages, and the fixture is
// committed.
//
// The fixtures are committed; rebuild one only to add a release. 0.10.7 is
// the last release before native versions, 0.17.1 the first with versioning
// on by default, and 0.18.10 the last release before the migration ledger.

import fs from "fs";
import path from "path";
import { ensureRelease, RELEASES, REPO, workDir } from "./lib";
import { layout, populate } from "./stores";

const VERSIONS = process.argv.slice(2).length
   ? process.argv.slice(2)
   : ["0.10.7", "0.17.1", "0.18.10"];
const OUT = path.join(
   REPO,
   "packages",
   "server",
   "tests",
   "fixtures",
   "stores",
);

function versioned(version: string): boolean {
   const [maj, min] = version.split(".").map(Number);
   return maj > 0 || min >= 11;
}

for (const version of VERSIONS) {
   ensureRelease(version);
   const dir = workDir(`fixture-${version}`);
   fs.mkdirSync(path.join(dir, "root"), { recursive: true });
   const l = layout(dir, "environments", versioned(version));
   const result = await populate(l, { kind: "release", version }, version);
   const db = path.join(l.root, "publisher.db");
   // A release stops without a checkpoint, so its last writes sit in the
   // WAL. Fold them in so the fixture is one file, with the release's own
   // DuckDB: this checkout's may be a newer engine.
   const checkpoint = Bun.spawnSync(
      [
         "node",
         "-e",
         `(async () => {
            const { DuckDBInstance } = require("@duckdb/node-api");
            const instance = await DuckDBInstance.create(process.argv[1]);
            const connection = await instance.connect();
            await connection.run("CHECKPOINT");
            connection.closeSync();
            instance.closeSync();
         })();`,
         db,
      ],
      { cwd: path.join(RELEASES, version), stderr: "inherit" },
   );
   if (checkpoint.exitCode !== 0) {
      throw new Error(`${version}: the checkpoint failed`);
   }
   if (fs.existsSync(`${db}.wal`) && fs.statSync(`${db}.wal`).size > 0) {
      throw new Error(`${version}: the WAL survived a checkpoint`);
   }
   fs.writeFileSync(
      path.join(OUT, `publisher-${version}.db.gz`),
      Bun.gzipSync(fs.readFileSync(db), { level: 9 }),
   );
   fs.writeFileSync(
      path.join(OUT, `publisher-${version}.json`),
      `${JSON.stringify({ release: version, builtAt: new Date().toISOString().slice(0, 10), served: result }, null, 2)}\n`,
   );
   console.log(
      `publisher-${version}.db: ${fs.statSync(db).size} bytes (${dir})`,
   );
}
