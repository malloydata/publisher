// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's generations as DuckLake snapshots, over a real DuckLake
 * catalog (a DuckDB file) on the pinned engine: a pinned read answers the
 * generation's rows whatever was committed after it, a generation's snapshot
 * is found by its tag, and expiry spares every snapshot it is told to keep.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   expirableSnapshots,
   expireSnapshotsSql,
   pinSnapshots,
   readSnapshotTag,
   snapshotTag,
   tagCommitSql,
   taggedSnapshots,
} from "./extract_snapshots";

describe("pinning a generation's table to its snapshot", () => {
   const pins = new Map([["orders__x0123456789abcdef__g1", 7]]);

   it("replaces the qualified path with a subquery read at the snapshot, keeping Malloy's alias", () => {
      expect(
         pinSnapshots(
            'SELECT base."id" FROM "xsnaplake"."extracts"."orders__x0123456789abcdef__g1" as base',
            pins,
         ),
      ).toBe(
         'SELECT base."id" FROM (SELECT * FROM "xsnaplake"."extracts"."orders__x0123456789abcdef__g1" AT (VERSION => 7)) as base',
      );
      expect(
         pinSnapshots(
            "SELECT 1 FROM xsnaplake.extracts.ORDERS__X0123456789ABCDEF__G1 b JOIN xsnaplake.extracts.orders__x0123456789abcdef__g1 c ON true",
            pins,
         ),
      ).toBe(
         "SELECT 1 FROM (SELECT * FROM xsnaplake.extracts.ORDERS__X0123456789ABCDEF__G1 AT (VERSION => 7)) b JOIN (SELECT * FROM xsnaplake.extracts.orders__x0123456789abcdef__g1 AT (VERSION => 7)) c ON true",
      );
   });

   it("leaves a bare name, a column path, a string and a comment as written", () => {
      for (const sql of [
         "SELECT orders__x0123456789abcdef__g1 FROM t",
         "SELECT a.orders__x0123456789abcdef__g1.x FROM t a",
         "SELECT 'xsnaplake.extracts.orders__x0123456789abcdef__g1' FROM t",
         "SELECT 1 -- xsnaplake.extracts.orders__x0123456789abcdef__g1\nFROM t",
         "SELECT 1 /* xsnaplake.extracts.orders__x0123456789abcdef__g1 */ FROM t",
         "SELECT E'\\' xsnaplake.extracts.orders__x0123456789abcdef__g1' FROM t",
      ]) {
         expect(pinSnapshots(sql, pins)).toBe(sql);
      }
   });
});

describe("a snapshot's tag", () => {
   it("reads back the address and generation it names, and nothing else", () => {
      expect(readSnapshotTag(snapshotTag("a__x0000000000000001", 3))).toEqual({
         address: "a__x0000000000000001",
         generation: 3,
      });
      for (const bad of [
         undefined,
         "",
         "{",
         "{}",
         '{"publisherExtract":{"address":"a","generation":0}}',
         '{"publisherExtract":{"address":"a","generation":"1"}}',
         '{"publisherExtract":{"generation":1}}',
      ]) {
         expect(readSnapshotTag(bad)).toBeUndefined();
      }
   });
});

describe("expiring snapshots", () => {
   it("names every snapshot but the head and those kept, as an explicit list", () => {
      expect(expirableSnapshots([0, 1, 2, 3, 4, 5], new Set([2, 4]))).toEqual([
         0, 1, 3,
      ]);
      expect(expirableSnapshots([], new Set())).toEqual([]);
      expect(expireSnapshotsSql("xsnaplake", [])).toBeUndefined();
      expect(expireSnapshotsSql("xsnaplake", [0, 3])).toBe(
         "CALL ducklake_expire_snapshots('xsnaplake', versions => [0, 3])",
      );
      expect(() => expireSnapshotsSql("xsnaplake", [1.5])).toThrow();
   });
});

describe("generations as snapshots of a DuckLake catalog", () => {
   const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-snapshots-"));
   let lake: DuckDBConnection;
   const rows = async (sql: string) =>
      (await lake.runSQL(sql)).rows as Record<string, unknown>[];
   const address = "orders__x0123456789abcdef";
   const table = `xsnaplake.extracts.${address}__g1`;
   const snapshots: Record<number, number> = {};

   beforeAll(async () => {
      lake = new DuckDBConnection("lake_spec", ":memory:");
      await lake.runSQL("INSTALL ducklake");
      await lake.runSQL("LOAD ducklake");
      await lake.runSQL(
         `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS xsnaplake (DATA_PATH '${path.join(tmp, "data")}/')`,
      );
      await lake.runSQL("CREATE SCHEMA xsnaplake.extracts");
      // Generation 1, full; an unrelated commit; generations 2 and 3, each
      // a delta on generation 1's table in one tagged transaction.
      const commit = async (generation: number, body: string[]) => {
         await lake.runSQL("BEGIN TRANSACTION");
         for (const sql of body) await lake.runSQL(sql);
         await lake.runSQL(tagCommitSql("xsnaplake", address, generation));
         await lake.runSQL("COMMIT");
      };
      await commit(1, [`CREATE TABLE ${table} AS SELECT * FROM range(3) r(i)`]);
      await lake.runSQL(
         "CREATE TABLE xsnaplake.extracts.other AS SELECT 1 AS a",
      );
      await commit(2, [
         `DELETE FROM ${table} WHERE i = 0`,
         `INSERT INTO ${table} SELECT * FROM range(10, 12)`,
      ]);
      await commit(3, [`INSERT INTO ${table} VALUES (99)`]);
      for (const t of await taggedSnapshots(rows, "xsnaplake", [address])) {
         snapshots[t.generation] = t.snapshot;
      }
   });

   afterAll(async () => {
      await lake?.close();
      fs.rmSync(tmp, { recursive: true, force: true });
   });

   const read = async (generation: number) =>
      (
         await rows(
            pinSnapshots(
               `SELECT list(b.i::INTEGER ORDER BY b.i) AS l FROM ${table} AS b`,
               new Map([[`${address}__g1`, snapshots[generation]]]),
            ),
         )
      )[0]?.l;

   it("finds each generation's snapshot by its tag, and no one else's", async () => {
      expect(Object.keys(snapshots).map(Number)).toEqual([1, 2, 3]);
      expect(
         await taggedSnapshots(rows, "xsnaplake", ["other__x0000000000000000"]),
      ).toEqual([]);
   });

   it("reads each generation's rows at its snapshot, whatever was committed on its table after it", async () => {
      expect((await read(1)) as unknown[]).toEqual([0, 1, 2]);
      expect((await read(2)) as unknown[]).toEqual([1, 2, 10, 11]);
      expect((await read(3)) as unknown[]).toEqual([1, 2, 10, 11, 99]);
   });

   it("expires only the snapshots it lists, so a kept generation still reads after its files are cleaned up", async () => {
      const all = (
         await rows("SELECT snapshot_id FROM xsnaplake.snapshots() ORDER BY 1")
      ).map((r) => Number(r.snapshot_id));
      const keep = new Set([snapshots[1], snapshots[3]]);
      await lake.runSQL(
         expireSnapshotsSql("xsnaplake", expirableSnapshots(all, keep))!,
      );
      await lake.runSQL(
         "CALL ducklake_cleanup_old_files('xsnaplake', cleanup_all => true)",
      );
      expect((await read(1)) as unknown[]).toEqual([0, 1, 2]);
      expect((await read(3)) as unknown[]).toEqual([1, 2, 10, 11, 99]);
      await expect(read(2)).rejects.toThrow(/No snapshot found/);
   });
});
