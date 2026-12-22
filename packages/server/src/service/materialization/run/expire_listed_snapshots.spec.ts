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

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { tagCommitSql } from "../domain/extract_snapshots";
import {
   cleanupStorageFiles,
   dropStorageTable,
   type SnapshotHold,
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

/** Expire `ids`, with `held` held by this server. */
const expireIds = (
   ids: number[],
   held: [number, SnapshotHold][] = [],
   onHold?: () => void,
) =>
   cleanupStorageFiles({
      destinationName: "lake",
      destinationConnection: lake.destination,
      snapshots: ids,
      filesOlderThan: later(),
      holding: async (fn) => {
         onHold?.();
         return fn(new Map(held));
      },
   });

const expireOlderThan = (snapshotsOlderThan: Date) =>
   cleanupStorageFiles({
      destinationName: "lake",
      destinationConnection: lake.destination,
      snapshotsOlderThan,
      filesOlderThan: later(),
   });

describe("a dropped table's files", () => {
   it("stay while a later live snapshot from its lifetime survives, and go once none does", async () => {
      const s1 = await commit("a", 1, create("a__g1", 1));
      const s2 = await commit("a", 2, create("a__g2", 2));
      await drop("a__g1");

      const first = await expireIds([s1], [[s2, "stored"]]);
      expect(first.expired).toEqual([s1]);
      expect(first.deletedFiles).toBe(0);
      expect(files("a__g1")).toHaveLength(1);
      expect(await rowsAt("a__g2", s2)).toEqual([2]);

      const s3 = await commit("a", 3, create("a__g3", 3));
      await drop("a__g2");
      const unheld = (await snapshots()).filter((s) => s !== s3);
      const second = await expireIds(unheld, [[s3, "stored"]]);
      // All but the drop's own commit, which is the catalog's head.
      expect(second.expired).toEqual(unheld.slice(0, -1));
      expect(files("a__g1")).toHaveLength(0);
      // Pinned in turn by the live generation's commit, in g2's lifetime.
      expect(files("a__g2")).toHaveLength(1);
      expect(await rowsAt("a__g3", s3)).toEqual([3]);
   });

   it("stay while another extract of the catalog committed during its lifetime, until that snapshot goes", async () => {
      const a1 = await commit("a", 1, create("a__g1", 1));
      const b1 = await commit("b", 1, create("b__g1", 10));
      const a2 = await commit("a", 2, create("a__g2", 2));
      await drop("a__g1");
      const a3 = await commit("a", 3, create("a__g3", 3));

      // Only b's live generation is left in a__g1's lifetime.
      await expireIds(
         [a1, a2],
         [
            [a3, "stored"],
            [b1, "bound"],
         ],
      );
      expect(files("a__g1")).toHaveLength(1);
      expect(await rowsAt("b__g1", b1)).toEqual([10]);
      expect(await rowsAt("a__g3", a3)).toEqual([3]);

      // b's next refresh leaves b1 unheld.
      const b2 = await commit("b", 2, create("b__g2", 11));
      await expireIds(
         [b1],
         [
            [a3, "stored"],
            [b2, "bound"],
         ],
      );
      expect(files("a__g1")).toHaveLength(0);
      expect(await rowsAt("a__g3", a3)).toEqual([3]);
      expect(await rowsAt("b__g2", b2)).toEqual([11]);
   });

   it("of an incremental table: only those no live generation reads go", async () => {
      const g1 = await commit("i", 1, create("i__g1", 1));
      const g2 = await commit("i", 2, "INSERT INTO lake.main.i__g1 VALUES (2)");
      await commit("i", 3, "DELETE FROM lake.main.i__g1 WHERE id = 1");
      const g4 = await commit("i", 4, "INSERT INTO lake.main.i__g1 VALUES (3)");
      await lake.query(
         "CALL ducklake_rewrite_data_files('lake', delete_threshold => 0)",
      );
      const g5 = await commit("i", 5, "INSERT INTO lake.main.i__g1 VALUES (4)");
      const before = files("i__g1").length;

      const held: [number, SnapshotHold][] = [
         [g4, "bound"],
         [g5, "stored"],
      ];
      const done = await expireIds(await snapshots(), held);

      expect(done.expired).toContain(g1);
      expect(done.expired).toContain(g2);
      expect(files("i__g1").length).toBeLessThanOrEqual(before);
      expect(await rowsAt("i__g1", g4)).toEqual([2, 3]);
      expect(await rowsAt("i__g1", g5)).toEqual([2, 3, 4]);
   });
});

describe("an expiry by id", () => {
   it("keeps each listed id that is bound, stored, the head or absent, says why, and expires the rest", async () => {
      const s1 = await commit("a", 1, create("a__g1", 1));
      const s2 = await commit("a", 2, create("a__g2", 2));
      const s3 = await commit("a", 3, create("a__g3", 3));
      const head = await commit("a", 4, create("a__g4", 4));
      const absent = head + 100;

      const done = await expireIds(
         [absent, head, s3, s2, s1],
         [
            [s2, "bound"],
            [s3, "stored"],
            [head, "stored"],
         ],
      );

      expect(done.expired).toEqual([s1]);
      expect(done.expiredSnapshots).toBe(1);
      expect(done.kept).toEqual([
         { snapshotId: absent, reason: "not-found" },
         { snapshotId: head, reason: "latest" },
         { snapshotId: s3, reason: "stored" },
         { snapshotId: s2, reason: "bound" },
      ]);
      expect(await snapshots()).not.toContain(s1);
      expect(await snapshots()).toEqual(expect.arrayContaining([s2, s3, head]));
   });

   it("expires a tagged snapshot nothing holds, and asks what is held once", async () => {
      const s1 = await commit("a", 1, create("a__g1", 1));
      await commit("a", 2, create("a__g2", 2));
      let asked = 0;
      const done = await expireIds([s1], [], () => asked++);
      expect(done.expired).toEqual([s1]);
      expect(asked).toBe(1);
   });

   it("expires nothing when what is held cannot be read", async () => {
      const s1 = await commit("a", 1, create("a__g1", 1));
      await commit("a", 2, create("a__g2", 2));
      await expect(
         cleanupStorageFiles({
            destinationName: "lake",
            destinationConnection: lake.destination,
            snapshots: [s1],
            filesOlderThan: later(),
            holding: async () => {
               throw new Error("unreadable");
            },
         }),
      ).rejects.toThrow("unreadable");
      expect(await snapshots()).toContain(s1);
   });
});

describe("an expiry by cut-off", () => {
   it("spares every tagged snapshot and the head, and lists only the latest as kept when it is older", async () => {
      const s1 = await commit("a", 1, create("a__g1", 1));
      const head = await commit("a", 2, create("a__g2", 2));
      const done = await expireOlderThan(later());
      expect(done.expired).toContain(0);
      expect(done.expired).not.toContain(s1);
      expect(done.kept).toEqual([{ snapshotId: head, reason: "latest" }]);
      expect(await snapshots()).toEqual([s1, head]);
   });

   it("keeps nothing to report when the latest is newer than the cut-off", async () => {
      await commit("a", 1, create("a__g1", 1));
      const done = await expireOlderThan(new Date(0));
      expect(done).toMatchObject({ expired: [], kept: [] });
   });
});
