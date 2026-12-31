// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row op-two-processes: a second server on a server root
 * another server is running on.
 *
 * Server A runs on the root with a published package. Server B is started on
 * the same root, once plain, once with `--initialize-storage` (which would
 * empty the store if B got in) and once with `store.onUnusable: recreate`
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
// The lock is on publisher.db, so it follows the file: with `store.directory`
// set, a second server is refused the same way whether it shares A's root or
// has a root of its own and only names A's store directory.
const layouts = [
   {
      title: "a second server on a root in use",
      directory: false,
      ownRoot: false,
   },
   {
      title: "a second server on a root in use, with the store in a directory of its own",
      directory: true,
      ownRoot: false,
   },
   {
      title: "a second server with its own root, on a store directory in use",
      directory: true,
      ownRoot: true,
   },
];
for (const layout of layouts) {
   describe.skipIf(process.platform === "win32")(
      `op-two-processes: ${layout.title}`,
      () => {
         const scratch = tempDir("durability-two-procs-");
         const root = path.join(scratch.dir, "root");
         const storeDirectory = layout.directory
            ? path.join(scratch.dir, "store")
            : root;
         const rootOfB = layout.ownRoot
            ? path.join(scratch.dir, "root-b")
            : root;
         const storeEnv: Record<string, string> = layout.directory
            ? { PUBLISHER_STORE_DIRECTORY: storeDirectory }
            : {};
         let a: SpawnedServer;

         const answerOfA = () =>
            query(a, ENV, PKG, "model.malloy", "run: base -> { select: n }");
         const listingOfA = async () =>
            (await get(a, `${packageApi}`)).body.map(
               (p: { name: string }) => p.name,
            );
         /** What A's root holds that a second server could damage. */
         const onDisk = () => ({
            store: sha(path.join(storeDirectory, "publisher.db")),
            data: snapshot(path.join(root, "publisher_data")),
         });

         beforeAll(async () => {
            fs.mkdirSync(root);
            if (layout.ownRoot) fs.mkdirSync(rootOfB);
            const source = writeFiles(path.join(scratch.dir, "src"), {
               "publisher.json": JSON.stringify({
                  name: PKG,
                  version: "1.0.0",
               }),
               "model.malloy": 'source: base is duckdb.sql("SELECT 5 as n")\n',
            });
            a = await boot(root, { init: true, env: storeEnv });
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
               (await post(a, packageApi, { name: PKG, location: source }))
                  .status,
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
               name: "with store.onUnusable=recreate",
               init: false,
               env: { PUBLISHER_STORE_ON_UNUSABLE: "recreate" },
            },
         ];
         for (const { name, init, env } of variants) {
            it(`B ${name} is refused on the lock and A is untouched`, async () => {
               const listingBefore = await listingOfA();
               expect(listingBefore).toEqual([PKG]);
               const before = onDisk();

               const b = await boot(rootOfB, {
                  init,
                  env: { ...storeEnv, ...env },
               });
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
               expect(
                  fs.existsSync(path.join(storeDirectory, ".unusable")),
               ).toBe(false);
               if (layout.directory) {
                  // The store is in its directory alone: neither root got one.
                  expect(fs.existsSync(path.join(root, "publisher.db"))).toBe(
                     false,
                  );
                  expect(
                     fs.existsSync(path.join(rootOfB, "publisher.db")),
                  ).toBe(false);
               }
            }, 200_000);
         }
      },
   );
}
