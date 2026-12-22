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

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { logger } from "../../../logger";
import { spyOnDuckDB } from "../../../test_helpers/duckdb_prototype_spy";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { withRolledBackTransaction } from "../../../test_helpers/rolled_back_transaction";
import { tagCommitSql } from "../domain/extract_snapshots";
import { liveTables } from "./ducklake_metadata";
import {
   cleanupStorageFiles,
   dropStorageTable,
   expireSnapshotsSql,
   type AdminListener,
} from "./storage_admin";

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
   await lake.query("CALL lake.set_option('data_inlining_row_limit', 0)");
   return lake.commit(address, generation, sql);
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
const serving = (snapshotId: number) => ({
   snapshotId,
   reason: "SERVING_LISTENER" as const,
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
      expect(done.kept).toEqual([latest(head), serving(s2), serving(s1)]);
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

   it("does not count a head table's commit as a generation table's", async () => {
      const table = "a__x0123456789abcdef__g1";
      const headTable = "lake.main.a__x0123456789abcdef__head";
      await untagged(`CREATE TABLE ${headTable} AS SELECT 0 AS generation`);
      const build = await commit(
         "a",
         1,
         `${create(table, 1)}; UPDATE ${headTable} SET generation = 1`,
      );
      await drop(table);
      await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const done = await expireIds([build], "admin-only");
      expect([done.expired, done.kept]).toEqual([[build], []]);
   });

   it("expires nothing when the catalog's tables cannot be read", async () => {
      lake.restore();
      lake = await fileLake("lake", { configured: "absent" });
      const s1 = await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      await commit("a", 2, create("a__x0123456789abcdef__g2", 2));
      await expect(expireIds([s1], "admin-only")).rejects.toThrow();
      expect(await snapshots()).toContain(s1);
   });

   it("expires nothing when the catalog answers it in a form it cannot read", async () => {
      const table = "a__x0123456789abcdef__g1";
      const s1 = await commit("a", 1, create(table, 1));
      const s2 = await commit(
         "a",
         2,
         `INSERT INTO lake.main.${table} VALUES (2)`,
      );
      await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const before = await snapshots();
      const byId = (listener: AdminListener) => () =>
         expireIds([s1, s2], listener);
      const run = DuckDBConnection.prototype.runSQL;
      for (const [marker, expire] of [
         ["'i': commit_extra_info", byId("serving")],
         ["'i': commit_extra_info", byId("admin-only")],
         [
            "'i': commit_extra_info",
            () => expireOlderThan(new Date("2999-01-01")),
         ],
         ["map_entries(changes)", byId("admin-only")],
         ["max(snapshot_id) AS head", byId("serving")],
         [
            "max(snapshot_id) AS head",
            () => expireOlderThan(new Date("2999-01-01")),
         ],
      ] as const) {
         for (const rows of [
            [],
            [{}],
            [{ l: ["1"] }],
            [{ head: 3, l: "[1]", m: "[1]" }],
         ]) {
            let misread = 0;
            const ran: string[] = [];
            const spy = spyOnDuckDB("runSQL").mockImplementation(
               async function (
                  this: DuckDBConnection,
                  ...args: Parameters<typeof run>
               ) {
                  ran.push(args[0]);
                  if (!args[0].includes(marker)) return run.apply(this, args);
                  misread += 1;
                  return { rows, totalRows: rows.length };
               },
            );
            try {
               await expect(expire()).rejects.toThrow("could not be read");
            } finally {
               spy.mockRestore();
            }
            expect(misread).toBe(1);
            expect(
               ran.filter((sql) => sql.includes("ducklake_expire_snapshots")),
            ).toEqual([]);
         }
      }
      expect(await snapshots()).toEqual(before);
   });

   it("takes no tables only from SQL NULL, and refuses a live-table answer it cannot read", async () => {
      expect(await liveTables(lake.query, "lake", undefined, "duckdb")).toEqual(
         [],
      );
      const read = (answer: Record<string, unknown>[]) =>
         liveTables(
            async (sql) => (sql.includes("array_agg") ? answer : []),
            "lake",
            undefined,
            "duckdb",
         );
      const one = { ids: [1], names: ["t"], schemas: ["main"] };
      expect(await read([one])).toEqual([
         { schema: "main", table: "t", id: 1 },
      ]);
      for (const answer of [
         [],
         [{}],
         [{ ...one, ids: "{1}" }],
         [{ ...one, names: null }],
         [{ ...one, schemas: [] }],
         [{ ...one, ids: [null, 2] }],
         [{ ...one, ids: ["one"] }],
      ]) {
         await expect(read(answer)).rejects.toThrow("live tables");
      }
   });
});

/** Run `hook` once, on the expiry's own session, before or after its statement holding `marker`. */
function around(
   marker: string,
   when: "before" | "after",
   hook: (run: (sql: string) => Promise<unknown>) => Promise<void>,
) {
   const run = DuckDBConnection.prototype.runSQL;
   let fired = false;
   return spyOnDuckDB("runSQL").mockImplementation(async function (
      this: DuckDBConnection,
      ...args: Parameters<typeof run>
   ) {
      const fire = !fired && args[0].includes(marker);
      fired ||= fire;
      const other = () => hook((sql) => run.call(this, sql));
      if (fire && when === "before") await other();
      const result = await run.apply(this, args);
      if (fire && when === "after") await other();
      return result;
   });
}

describe("an expiry by id while others write the catalog", () => {
   it("returns as not found an id another expiry removed after the listing", async () => {
      const a = await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const b = await untagged("INSERT INTO lake.main.t VALUES (2)");
      const head = await untagged("INSERT INTO lake.main.t VALUES (3)");
      const other = around(
         "ducklake_expire_snapshots",
         "before",
         async (run) => {
            await run(expireSnapshotsSql("lake", [a])!);
         },
      );
      try {
         const done = await expireIds([a, b, head], "serving");
         expect(done.expired).toEqual([b]);
         expect(done.kept).toEqual([latest(head)]);
         expect(done.notFound).toEqual([a]);
      } finally {
         other.mockRestore();
      }
   });

   it("keeps a table's newest listed snapshot when a commit lands after the listing", async () => {
      const table = "a__x0123456789abcdef__g1";
      const s1 = await commit("a", 1, create(table, 1));
      const s2 = await commit(
         "a",
         2,
         `INSERT INTO lake.main.${table} VALUES (2)`,
      );
      const head = await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const build = around("max(snapshot_id) AS head", "after", (run) =>
         withRolledBackTransaction(
            run,
            async () => {
               await run(`INSERT INTO lake.main.${table} VALUES (3)`);
               await run(tagCommitSql("lake", "a", 3));
            },
            { commit: true },
         ),
      );
      try {
         const done = await expireIds([s1, s2, head], "admin-only");
         expect(done.expired).toEqual([s1]);
         expect(done.kept).toEqual([generation(s2), latest(head)]);
      } finally {
         build.mockRestore();
      }
      // The late commit landed, and is what is now newest.
      expect((await snapshots()).at(-1)).toBeGreaterThan(head);
   });
});

describe("an expiry whose file cleanup fails after it committed", () => {
   const failCleanup = () =>
      around("ducklake_cleanup_old_files", "before", async () => {
         throw new Error("the bucket refused the delete: password=hunter2");
      });

   it("logs what was expired and still answers it", async () => {
      await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      const old = await untagged("INSERT INTO lake.main.t VALUES (2)");
      await untagged("INSERT INTO lake.main.t VALUES (3)");
      const cleanup = failCleanup();
      const info = spyOn(logger, "info");
      try {
         const done = await expireIds([old], "serving");
         expect([done.expired, done.deletedFiles]).toEqual([[old], 0]);
         // Fixed text and a code: none of the driver's.
         expect(done.fileCleanupError).toEqual({
            reason: "FILE_CLEANUP_FAILED",
            message:
               "The snapshots were expired, but deleting retired files failed (Error). A later expiry deletes them.",
         });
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

   it("logs how many it expired and their range, not every id", async () => {
      await untagged("CREATE TABLE lake.main.t AS SELECT 1 AS id");
      await untagged("INSERT INTO lake.main.t VALUES (2)");
      const info = spyOn(logger, "info");
      try {
         const { expired } = await expireOlderThan(later());
         expect(expired.length).toBeGreaterThan(1);
         expect(info.mock.calls).toContainEqual([
            "Expired a catalog's snapshots",
            {
               destination: "lake",
               count: expired.length,
               lowest: expired[0],
               highest: expired.at(-1),
            },
         ] as never);
      } finally {
         info.mockRestore();
      }
   });

   it("keeps nothing to report when the latest is newer than the cut-off", async () => {
      await commit("a", 1, create("a__x0123456789abcdef__g1", 1));
      const done = await expireOlderThan(new Date(0));
      expect(done).toMatchObject({ expired: [], kept: [], notFound: [] });
      expect(done).not.toHaveProperty("fileCleanupError");
   });
});
