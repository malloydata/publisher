// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row cor-wal, its loss case (#2345): a clean stop closes
 * publisher.db, which checkpoints it, so the main file holds every commit and
 * the WAL is gone. A copy or backup that takes publisher.db alone then loses
 * nothing. Before the fix nothing checkpointed the store, not even a clean
 * stop, so every commit lived only in publisher.db.wal and a boot without it
 * reached ready on an empty store.
 *
 * A crash (SIGKILL) still leaves a WAL that the next boot replays; that boot
 * says so (`store_not_closed`, `publisher_store_opens_total{previous_close=
 * "unclean"}`).
 *
 * A crash whose WAL is then lost (a copy or restore that takes publisher.db
 * alone) still loses what only the WAL held. That boot is refused (#2345,
 * 0.27.0): it finds package folders under publisher_data/ with no rows, logs
 * `store_rows_missing` at error level, prints PUBLISHER_INIT_FAILED naming
 * the folders and the fix, and exits non-zero, before the crash cleanup could
 * remove them. It closes the store as it goes, so the next boot is refused
 * again rather than read as one after a crash. Moving the folders aside, the
 * documented fix, lets the server start.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { tempDir } from "../../harness/spawn_server";
import {
   boot,
   crash,
   get,
   post,
   settle,
   stopCleanly,
   writeFiles,
} from "./helpers";

const ENV = "env1";
const PKG = "walpkg";
const packageApi = `/api/v0/environments/${ENV}/packages`;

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

      it("cor-wal-loss: a clean stop checkpoints publisher.db, so the store survives without its WAL", async () => {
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

         // A clean stop left no log to replay.
         expect(fs.existsSync(wal)).toBe(false);
         // What a copy that takes publisher.db alone restores.
         fs.rmSync(wal, { force: true });

         const second = await boot(root);
         try {
            expect((await settle(second)).state).toBe("ready");
            const versions = await get(second, `${packageApi}/${PKG}/versions`);
            expect(versions.status).toBe(200);
            expect(versions.body).toEqual([
               expect.objectContaining({ id: "1.0.0", latest: true }),
            ]);
         } finally {
            await second.stop();
         }
      }, 200_000);
   },
);

/**
 * Boot `root` and expect the refusal: PUBLISHER_INIT_FAILED naming each of
 * `folders` (`<env>/<pkg>`) and the fix, the error-level log code, and a
 * non-zero exit.
 */
async function expectRefused(root: string, folders: string[]): Promise<void> {
   const server = await boot(root);
   try {
      const settled = await settle(server);
      expect(settled.state).toBe("init-failed");
      if (settled.state !== "init-failed") return;
      for (const folder of folders) {
         expect(settled.line).toContain(`publisher_data/${folder}`);
      }
      expect(settled.line).toContain("startup is refused");
      expect(settled.line).toContain("publisher.db.wal");
      expect(settled.line).toContain("--initialize-storage");
      expect(server.output()).toContain("store_rows_missing");
      expect(server.output()).not.toContain("PUBLISHER_READY");
      expect(await server.waitForExit(60_000)).toBe(1);
   } finally {
      await server.stop();
   }
}

describe.skipIf(process.platform === "win32")(
   "cor-wal-loss (#2345): a crash whose WAL is then lost",
   () => {
      const scratch = tempDir("durability-wal-crash-loss-");
      let source = "";

      beforeAll(() => {
         source = writeFiles(path.join(scratch.dir, "src"), {
            "publisher.json": JSON.stringify({ name: PKG, version: "1.0.0" }),
            "model.malloy": 'source: base is duckdb.sql("SELECT 7 as n")\n',
         });
      });
      afterAll(() => scratch.cleanup());

      it("refuses the boot when the store lost the environment and package it held, and keeps their files", async () => {
         const root = path.join(scratch.dir, "lost-all");
         fs.mkdirSync(root);
         const first = await boot(root, { init: true });
         try {
            expect((await settle(first)).state).toBe("ready");
            expect(
               (
                  await post(first, "/api/v0/environments", {
                     name: ENV,
                     packages: [],
                     connections: [],
                  })
               ).status,
            ).toBeLessThan(300);
            expect(
               (await post(first, packageApi, { name: PKG, location: source }))
                  .status,
            ).toBeLessThan(300);
            await crash(first);
         } finally {
            await first.stop();
         }
         const db = path.join(root, "publisher.db");
         expect(fs.existsSync(`${db}.wal`)).toBe(true);
         fs.rmSync(`${db}.wal`);

         const versionDir = path.join(
            root,
            "publisher_data",
            ENV,
            PKG,
            "1.0.0",
         );
         expect(fs.existsSync(versionDir)).toBe(true);

         await expectRefused(root, [`${ENV}/${PKG}`]);
         // The package's files are still there to publish again.
         expect(fs.existsSync(versionDir)).toBe(true);
         // The refusal closed the store: no log for the next boot to read as
         // a crash, and that boot is refused again.
         expect(fs.existsSync(`${db}.wal`)).toBe(false);
         await expectRefused(root, [`${ENV}/${PKG}`]);
         expect(fs.existsSync(versionDir)).toBe(true);
      }, 200_000);

      it("refuses the boot when the store lost a package of an environment it still has, and boots once the folder is moved aside", async () => {
         const root = path.join(scratch.dir, "lost-package");
         fs.mkdirSync(root);
         // The environment's row reaches the main file with a clean stop.
         const first = await boot(root, { init: true });
         try {
            expect((await settle(first)).state).toBe("ready");
            expect(
               (
                  await post(first, "/api/v0/environments", {
                     name: ENV,
                     packages: [],
                     connections: [],
                  })
               ).status,
            ).toBeLessThan(300);
            await stopCleanly(first);
         } finally {
            await first.stop();
         }
         // The package's rows only reach the WAL, which is then lost.
         const second = await boot(root);
         try {
            expect((await settle(second)).state).toBe("ready");
            expect(
               (await post(second, packageApi, { name: PKG, location: source }))
                  .status,
            ).toBeLessThan(300);
            await crash(second);
         } finally {
            await second.stop();
         }
         const db = path.join(root, "publisher.db");
         fs.rmSync(`${db}.wal`, { force: true });
         const packageDir = path.join(root, "publisher_data", ENV, PKG);
         const before = fs.readdirSync(packageDir);
         expect(before.length).toBeGreaterThan(0);

         await expectRefused(root, [`${ENV}/${PKG}`]);
         expect(fs.readdirSync(packageDir)).toEqual(before);

         // The documented fix: move the folder out, start, publish again.
         const moved = path.join(scratch.dir, "moved-aside");
         fs.renameSync(packageDir, moved);
         const fourth = await boot(root);
         try {
            expect((await settle(fourth)).state).toBe("ready");
            const envs = await get(fourth, "/api/v0/environments");
            expect(
               (envs.body as { name: string }[]).map((e) => e.name),
            ).toContain(ENV);
            expect(
               (
                  await post(fourth, packageApi, {
                     name: PKG,
                     location: path.join(moved, "1.0.0"),
                  })
               ).status,
            ).toBeLessThan(300);
         } finally {
            await fourth.stop();
         }
      }, 200_000);

      it("boots past the folder a deleted package that failed to load leaves, after a clean stop", async () => {
         const root = path.join(scratch.dir, "kept-by-delete");
         fs.mkdirSync(root);
         const first = await boot(root, { init: true });
         try {
            expect((await settle(first)).state).toBe("ready");
            expect(
               (
                  await post(first, "/api/v0/environments", {
                     name: ENV,
                     packages: [],
                     connections: [],
                  })
               ).status,
            ).toBeLessThan(300);
            await stopCleanly(first);
         } finally {
            await first.stop();
         }
         // What that delete keeps: the package's own folder, in the layout
         // before versions, with no row, and the store's log checkpointed.
         writeFiles(path.join(root, "publisher_data", ENV, "legacy"), {
            "publisher.json": JSON.stringify({ name: "legacy" }),
            "model.malloy": "source: broken is nope\n",
         });
         expect(fs.existsSync(path.join(root, "publisher.db.wal"))).toBe(false);

         const second = await boot(root);
         try {
            const settled = await settle(second);
            expect(settled.state).toBe("ready");
            expect(second.output()).not.toContain("store_rows_missing");
         } finally {
            await second.stop();
         }
      }, 200_000);
   },
);
