// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row cor-wal, its loss case (#2345): nothing checkpoints
 * publisher.db, not even a clean stop, so every commit lives only in
 * publisher.db.wal and the main file stays a header. A boot whose WAL is
 * missing (a backup or copy that took publisher.db alone) applies the
 * migrations again and reaches ready on an empty store; one whose WAL is torn
 * replays only the entries before the tear. Neither refuses or warns.
 *
 * The test asserts the fix for the case a fix fully covers: a clean stop
 * checkpoints the store, so deleting the WAL afterwards loses nothing. It is a
 * known failure, skipped unless DURABILITY_KNOWN_FAILURES=1.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { tempDir } from "../../harness/spawn_server";
import { boot, get, post, settle, stopCleanly, writeFiles } from "./helpers";

const ENV = "env1";
const PKG = "walpkg";
const packageApi = `/api/v0/environments/${ENV}/packages`;

const knownFailure =
   process.env.DURABILITY_KNOWN_FAILURES === "1" ? it : it.skip;

// A clean stop is SIGTERM, which Windows has no graceful form of.
describe.skipIf(process.platform === "win32")(
   "cor-wal-loss: a store whose WAL is missing after a clean stop",
   () => {
      const scratch = tempDir("durability-wal-loss-");
      const root = path.join(scratch.dir, "root");
      const db = path.join(root, "publisher.db");
      const wal = `${db}.wal`;
      let source = "";

      beforeAll(() => {
         fs.mkdirSync(root);
         source = writeFiles(path.join(scratch.dir, "src"), {
            "publisher.json": JSON.stringify({ name: PKG, version: "1.0.0" }),
            "model.malloy": 'source: base is duckdb.sql("SELECT 7 as n")\n',
         });
      });
      afterAll(() => scratch.cleanup());

      knownFailure(
         "cor-wal-loss (known failure, #2345): a clean stop checkpoints publisher.db, so the store survives without its WAL",
         async () => {
            const first = await boot(root, { init: true });
            try {
               expect((await settle(first)).state).toBe("ready");
               const created = await post(first, "/api/v0/environments", {
                  name: ENV,
                  packages: [],
                  connections: [],
               });
               expect(created.status).toBeLessThan(300);
               const published = await post(first, packageApi, {
                  name: PKG,
                  location: source,
               });
               expect(published.status).toBeLessThan(300);
               // A clean stop (SIGTERM, drained and closed), never a kill.
               await stopCleanly(first);
            } finally {
               await first.stop();
            }

            // What a copy that takes publisher.db alone restores.
            fs.rmSync(wal, { force: true });
            expect(fs.existsSync(wal)).toBe(false);

            const second = await boot(root);
            try {
               expect((await settle(second)).state).toBe("ready");
               const versions = await get(
                  second,
                  `${packageApi}/${PKG}/versions`,
               );
               expect(versions.status).toBe(200);
               expect(versions.body).toEqual([
                  expect.objectContaining({ id: "1.0.0", latest: true }),
               ]);
            } finally {
               await second.stop();
            }
         },
         200_000,
      );
   },
);
