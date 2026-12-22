// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A catalog's snapshot expiry by id and by cut-off (storage_admin.ts
 * `cleanupStorageFiles`) over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts): what each expires and keeps, and when a
 * dropped table's files go. A catalog's snapshots are catalog-wide, so a
 * dropped table's files stay while any surviving snapshot falls between the
 * table's creation and its drop, whoever committed it.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { logger } from "../../../logger";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { tagCommitSql } from "../domain/extract_snapshots";
import {
   cleanupStorageFiles,
   dropStorageTable,
   type AdminListener,
} from "./storage_admin";
import { IsolatedSessionConnection } from "./materialization_build_session";

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

/** Commit `sql` as generation `generation` of `address`; its snapshot. */
async function commit(
   address: string,
   generation: number,
   sql: string,
): Promise<number> {
   const [row] = await lake.query(
      "CALL lake.set_option('data_inlining_row_limit', 0)",
      "BEGIN TRANSACTION",
      sql,
      tagCommitSql("lake", address, generation),
      "COMMIT",
      "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
   );
   return Number(row.s);
}

const create = (table: string, id: number) =>
   `CREATE TABLE lake.main.${table} AS SELECT ${id}::BIGINT AS id`;

/** The data files of `table` on disk. */
function files(table: string): string[] {
   try {
      return readdirSync(join(lake.environmentPath, "data", "main", table));
   } catch {
      return [];
   }
}

async function snapshots(): Promise<number[]> {
   const [row] = await lake.query(
      "SELECT list(snapshot_id::BIGINT ORDER BY snapshot_id) AS l FROM ducklake_snapshots('lake')",
   );
   return (row.l as unknown[]).map(Number);
}

/** The rows of `table` as of `snapshot`. */
async function rowsAt(table: string, snapshot: number): Promise<number[]> {
   const rows = await lake.query(
      `SELECT id FROM lake.main.${table} AT (VERSION => ${snapshot}) ORDER BY id`,
   );
   return rows.map((r) => Number(r.id));
}

const drop = (physicalTableName: string) =>
   dropStorageTable({
      destinationName: "lake",
      destinationConnection: lake.destination,
      physicalTableName,
      environmentPath: lake.environmentPath,
   });

/** Every retired file is past its grace. */
const later = () => new Date(Date.now() + 86_400_000);

const expireIds = (ids: number[], listener: AdminListener) =>
   cleanupStorageFiles({
      destinationName: "lake",
      destinationConnection: lake.destination,
      snapshots: ids,
      listener,
      filesOlderThan: later(),
   });

const expireOlderThan = (snapshotsOlderThan: Date) =>
   cleanupStorageFiles({
      destinationName: "lake",
      destinationConnection: lake.destination,
      snapshotsOlderThan,
      filesOlderThan: later(),
   });

/** A commit no build tagged; its snapshot. */
async function untagged(sql: string): Promise<number> {
   const [row] = await lake.query(
      "CALL lake.set_option('data_inlining_row_limit', 0)",
      sql,
      "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
   );
   return Number(row.s);
}

const generation = (snapshotId: number) => ({
   snapshotId,
   reason: "EXTRACT_GENERATION" as const,
});
const latest = (snapshotId: number) => ({
   snapshotId,
   reason: "LATEST" as const,
});

describe("a dropped table's files", () => {
   it("stay while a later live snapshot from its lifetime survives, and go once none does", async () => {
      const s1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const s2 = await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      await drop("a__x0123456789abcdef__g1");

      const first = await expireIds([s1], "admin-only");
      expect(first.expired).toEqual([s1]);
      expect(first.deletedFiles).toBe(0);
      expect(files("a__x0123456789abcdef__g1")).toHaveLength(1);
      expect(await rowsAt("a__x0123456789abcdef__g2", s2)).toEqual([2]);

      const s3 = await commit("a", 3, create("a__x0123456789abcdef__g3", 3));
      await drop("a__x0123456789abcdef__g2");
      const listed = (await snapshots()).filter((s) => s !== s3);
      const second = await expireIds(listed, "admin-only");
      // All but the drop's own commit, which is the catalog's head.
      expect(second.expired).toEqual(listed.slice(0, -1));
      expect(files("a__x0123456789abcdef__g1")).toHaveLength(0);
      // Pinned in turn by the live generation's commit, in g2's lifetime.
      expect(files("a__x0123456789abcdef__g2")).toHaveLength(1);
      expect(await rowsAt("a__x0123456789abcdef__g3", s3)).toEqual([3]);
   });

   it("stay while another extract of the catalog committed during its lifetime, until that snapshot goes", async () => {
      const a1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const b1 = await commit("b", 1, create("b__x0123456789abcdef__g1", 10));
      const a2 = await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      await drop("a__x0123456789abcdef__g1");
      const a3 = await commit("a", 3, create("a__x0123456789abcdef__g3", 3));
      await drop("a__x0123456789abcdef__g2");

      // Only b's live generation is left in g1's lifetime.
      const first = await expireIds([a1, b1, a2], "admin-only");
      expect(first.expired).toEqual([a1, a2]);
      expect(first.kept).toEqual([generation(b1)]);
      expect(files("a__x0123456789abcdef__g1")).toHaveLength(1);

      // b's next refresh, and the reclaim of the generation it superseded.
      const b2 = await commit("b", 2, create("b__x0123456789abcdef__g2", 11));
      await drop("b__x0123456789abcdef__g1");
      expect((await expireIds([b1], "admin-only")).expired).toEqual([b1]);
      expect(files("a__x0123456789abcdef__g1")).toHaveLength(0);
      expect(await rowsAt("a__x0123456789abcdef__g3", a3)).toEqual([3]);
      expect(await rowsAt("b__x0123456789abcdef__g2", b2)).toEqual([11]);
   });

   it("of an incremental table: only those no kept snapshot reads go", async () => {
      const table = "i__x0123456789abcdef__g1";
      const into = (id: number) =>
         `INSERT INTO lake.main.${table} VALUES (${id})`;
      const g1 = await commit("i", 1, create(table, 1));
      const g2 = await commit("i", 2, into(2));
      await commit("i", 3, `DELETE FROM lake.main.${table} WHERE id = 1`);
      const g4 = await commit("i", 4, into(3));
      await lake.query(
         "CALL ducklake_rewrite_data_files('lake', delete_threshold => 0)",
      );
      const g5 = await commit("i", 5, into(4));
      const before = files(table).length;

      const done = await expireIds(await snapshots(), "admin-only");

      expect(done.expired).toEqual(expect.arrayContaining([g1, g2, g4]));
      expect(files(table).length).toBeLessThan(before);
      expect(await rowsAt(table, g5)).toEqual([2, 3, 4]);
   });
});

describe("an expiry by id on a serving listener", () => {
   it("keeps every tagged snapshot, expires untagged ones but the latest, and returns missing ids apart", async () => {
      const s1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const s2 = await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      // Named by no manifest, and no table's newest once g1 is gone.
      await drop("a__x0123456789abcdef__g1");
      const plain = await untagged(
         "CREATE TABLE lake.main.t AS SELECT 1 AS id",
      );
      const head = await untagged("INSERT INTO lake.main.t VALUES (2)");
      const missing = head + 100;

      const done = await expireIds([missing, head, plain, s2, s1], "serving");

      expect(done.expired).toEqual([plain]);
      expect(done.kept).toEqual([latest(head), generation(s2), generation(s1)]);
      expect(done.notFound).toEqual([missing]);
      expect(await snapshots()).not.toContain(plain);
      expect(await snapshots()).toEqual(expect.arrayContaining([s1, s2, head]));
   });

   it("says LATEST of a tagged latest", async () => {
      const head = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const done = await expireIds([head], "serving");
      expect([done.expired, done.kept]).toEqual([[], [latest(head)]]);
   });
});

describe("an expiry by id on an admin-only listener", () => {
   it("expires what is listed, but the latest and each live generation table's newest tagged snapshot", async () => {
      await lake.query('CREATE SCHEMA lake."my-extracts"');
      const old = "a__x0123456789abcdef__g1";
      const s1 = await commit("a", 1, create(old, 1));
      const s2 = await commit(
         "a",
         2,
         `INSERT INTO lake.main.${old} VALUES (2)`,
      );
      // A commit no build tagged does not replace the table's newest.
      const rewrite = await untagged(`INSERT INTO lake.main.${old} VALUES (3)`);
      // In a schema DuckLake quotes, and empty: named only by its creation.
      const empty = await commit(
         "b",
         1,
         'CREATE TABLE lake."my-extracts".b__x0123456789abcdef__g1 AS SELECT 1::BIGINT AS id WHERE false',
      );
      // A head table is no generation's: its commit's table is dropped.
      const gone = await commit("c", 1, create("c__x0123456789abcdef__g1", 1));
      await drop("c__x0123456789abcdef__g1");
      const head = await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const missing = head + 100;

      const done = await expireIds(
         [s1, s2, rewrite, empty, gone, head, missing],
         "admin-only",
      );

      expect(done.expired).toEqual([s1, rewrite, gone]);
      expect(done.kept).toEqual([
         generation(s2),
         generation(empty),
         latest(head),
      ]);
      expect(done.notFound).toEqual([missing]);
      expect(await rowsAt(old, s2)).toEqual([1, 2]);
   });

   it("expires nothing when the catalog's tables cannot be read", async () => {
      lake.restore();
      lake = await fileLake("lake", { configured: "absent" });
      const s1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      await expect(expireIds([s1], "admin-only")).rejects.toThrow();
      expect(await snapshots()).toContain(s1);
   });
});

describe("an expiry whose file cleanup fails after it committed", () => {
   const failCleanup = () => {
      const run = IsolatedSessionConnection.prototype.runSQL;
      return spyOn(
         IsolatedSessionConnection.prototype,
         "runSQL",
      ).mockImplementation(async function (
         this: IsolatedSessionConnection,
         ...args: Parameters<typeof run>
      ) {
         if (args[0].includes("ducklake_cleanup_old_files")) {
            throw new Error("the bucket refused the delete");
         }
         return run.apply(this, args);
      });
   };

   it("logs what was expired and still answers it", async () => {
      await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const old = await untagged("INSERT INTO lake.main.t VALUES (2)");
      await untagged("INSERT INTO lake.main.t VALUES (3)");
      const cleanup = failCleanup();
      const info = spyOn(logger, "info");
      try {
         const done = await expireIds([old], "serving");
         expect([done.expired, done.deletedFiles]).toEqual([[old], 0]);
         expect(info.mock.calls).toContainEqual([
            "Expired a catalog's snapshots",
            { destination: "lake", snapshots: [old] },
         ] as never);
      } finally {
         cleanup.mockRestore();
         info.mockRestore();
      }
      expect(await snapshots()).not.toContain(old);
   });

   it("fails as it did when nothing was expired", async () => {
      const head = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const cleanup = failCleanup();
      try {
         await expect(expireIds([head], "serving")).rejects.toThrow(
            "the bucket refused the delete",
         );
      } finally {
         cleanup.mockRestore();
      }
   });
});

describe("an expiry by cut-off", () => {
   it("spares every tagged snapshot and the head, and lists only the latest as kept when it is older", async () => {
      const s1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const head = await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      const done = await expireOlderThan(later());
      expect(done.expired).toContain(0);
      expect(done.expired).not.toContain(s1);
      expect([done.kept, done.notFound]).toEqual([[latest(head)], []]);
      expect(await snapshots()).toEqual([s1, head]);
   });

   it("keeps nothing to report when the latest is newer than the cut-off", async () => {
      await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const done = await expireOlderThan(new Date(0));
      expect(done).toMatchObject({ expired: [], kept: [], notFound: [] });
   });
});
