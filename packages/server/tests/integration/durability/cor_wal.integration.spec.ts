// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row cor-wal: SIGKILL after a publish commit whose only
 * record is the un-checkpointed WAL of publisher.db.
 *
 * A package version is published over the API. Once the publish answers, the
 * commit is in publisher.db.wal and the main file has not grown. The process
 * is killed with SIGKILL, so nothing is flushed or checkpointed, and a restart
 * without `--initialize-storage` must replay the WAL: the version is listed as
 * the latest, a query on it answers, and publishing the same version again is
 * a successful no-op.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { tempDir } from "../../harness/spawn_server";
import { boot, crash, get, post, query, settle, writeFiles } from "./helpers";

const ENV = "env1";
const PKG = "walpkg";
const packageApi = `/api/v0/environments/${ENV}/packages`;

describe("cor-wal: a publish that only the WAL holds survives SIGKILL", () => {
   const scratch = tempDir("durability-wal-");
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

   it("replays the WAL: the version is latest, answers a query, and a re-publish is a no-op", async () => {
      const first = await boot(root, { init: true });
      try {
         expect((await settle(first)).state).toBe("ready");
         const created = await post(first, "/api/v0/environments", {
            name: ENV,
            packages: [],
            connections: [],
         });
         expect(created.status).toBeLessThan(300);

         const mainBefore = fs.statSync(db).size;
         const published = await post(first, packageApi, {
            name: PKG,
            location: source,
         });
         expect(published.status).toBeLessThan(300);

         // The commit is in the WAL and nowhere else.
         expect(fs.existsSync(wal)).toBe(true);
         expect(fs.statSync(wal).size).toBeGreaterThan(0);
         expect(fs.statSync(db).size).toBe(mainBefore);

         await crash(first);
      } finally {
         await first.stop();
      }
      // The kill left the WAL behind: this restart is a recovery, not a clean open.
      expect(fs.statSync(wal).size).toBeGreaterThan(0);

      const second = await boot(root);
      try {
         const outcome = await settle(second);
         expect(outcome.state).toBe("ready");

         const versions = await get(second, `${packageApi}/${PKG}/versions`);
         expect(versions.status).toBe(200);
         expect(versions.body).toEqual([
            expect.objectContaining({ id: "1.0.0", latest: true }),
         ]);

         const answer = await query(
            second,
            ENV,
            PKG,
            "model.malloy",
            "run: base -> { select: n }",
         );
         expect(answer.status).toBe(200);
         expect(answer.body).toEqual([{ n: 7 }]);

         const again = await post(second, packageApi, {
            name: PKG,
            location: source,
         });
         expect(again.status).toBeLessThan(300);
         const after = await get(second, `${packageApi}/${PKG}/versions`);
         expect(after.body).toEqual(versions.body);
      } finally {
         await second.stop();
      }
   }, 200_000);
});
