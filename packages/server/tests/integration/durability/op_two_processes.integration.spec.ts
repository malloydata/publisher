// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row op-two-processes: a second server on a server root
 * another server is running on.
 *
 * Server A runs on the root with a published package. Server B is started on
 * the same root, once plain, once with `--initialize-storage` (which would
 * empty the store if B got in) and once with `store.onUnusable: quarantine`
 * (which would move A's store aside if a lock counted as an unusable store). DuckDB's file lock keeps B out: B answers
 * PUBLISHER_INIT_FAILED naming the lock conflict, is never ready, and stays
 * up. A keeps serving, and what A has on disk (publisher.db and
 * publisher_data) is untouched by any B, and nothing is quarantined.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { type SpawnedServer, tempDir } from "../../harness/spawn_server";
import {
   boot,
   get,
   post,
   query,
   settle,
   sha,
   snapshot,
   writeFiles,
} from "./helpers";

const ENV = "env1";
const PKG = "held";
const packageApi = `/api/v0/environments/${ENV}/packages`;
const LOCK =
   /Could not set lock on file .*publisher\.db.*Conflicting lock is held/;

// DuckDB's lock refusal names the holder's PID with fcntl's wording on POSIX; on
// Windows it is a sharing violation with other words, so this runs off Windows.
describe.skipIf(process.platform === "win32")(
   "op-two-processes: a second server on a root in use",
   () => {
      const scratch = tempDir("durability-two-procs-");
      const root = path.join(scratch.dir, "root");
      let a: SpawnedServer;

      const answerOfA = () =>
         query(a, ENV, PKG, "model.malloy", "run: base -> { select: n }");
      const listingOfA = async () =>
         (await get(a, `${packageApi}`)).body.map(
            (p: { name: string }) => p.name,
         );
      /** What A's root holds that a second server could damage. */
      const onDisk = () => ({
         store: sha(path.join(root, "publisher.db")),
         data: snapshot(path.join(root, "publisher_data")),
      });

      beforeAll(async () => {
         fs.mkdirSync(root);
         const source = writeFiles(path.join(scratch.dir, "src"), {
            "publisher.json": JSON.stringify({ name: PKG, version: "1.0.0" }),
            "model.malloy": 'source: base is duckdb.sql("SELECT 5 as n")\n',
         });
         a = await boot(root, { init: true });
         expect((await settle(a)).state).toBe("ready");
         expect(
            (
               await post(a, "/api/v0/environments", {
                  name: ENV,
                  packages: [],
                  connections: [],
               })
            ).status,
         ).toBeLessThan(300);
         expect(
            (await post(a, packageApi, { name: PKG, location: source })).status,
         ).toBeLessThan(300);
         // Control: A answers before any B exists.
         expect((await answerOfA()).body).toEqual([{ n: 5 }]);
      }, 200_000);

      afterAll(async () => {
         await a?.stop();
         scratch.cleanup();
      });

      const variants = [
         { name: "without --initialize-storage", init: false },
         { name: "with --initialize-storage", init: true },
         {
            name: "with store.onUnusable=quarantine",
            init: false,
            env: { PUBLISHER_STORE_ON_UNUSABLE: "quarantine" },
         },
      ];
      for (const { name, init, env } of variants) {
         it(`B ${name} is refused on the lock and A is untouched`, async () => {
            const listingBefore = await listingOfA();
            expect(listingBefore).toEqual([PKG]);
            const before = onDisk();

            const b = await boot(root, { init, env });
            try {
               const outcome = await settle(b);
               expect(outcome.state).toBe("init-failed");
               const line = (outcome as { line: string }).line;
               expect(line).toMatch(LOCK);

               const status = await get(b, "/api/v0/status");
               expect(status.body.initError).toMatch(LOCK);
               // The holder DuckDB names is A.
               expect(status.body.initError).toContain(`PID ${a.proc.pid}`);
               expect((await get(b, "/health/readiness")).status).toBe(503);
               expect((await get(b, "/health/liveness")).status).toBe(200);
               expect(b.exited()).toBe(false);
               // A is the process holding the lock.
               expect(a.exited()).toBe(false);
            } finally {
               await b.stop();
            }

            expect((await get(a, "/health/readiness")).status).toBe(200);
            expect(await listingOfA()).toEqual(listingBefore);
            expect((await answerOfA()).body).toEqual([{ n: 5 }]);
            expect(onDisk()).toEqual(before);
            expect(fs.existsSync(path.join(root, ".quarantine"))).toBe(false);
         }, 200_000);
      }
   },
);
