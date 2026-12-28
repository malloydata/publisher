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
   commitNonce,
   readSnapshotTag,
   snapshotTag,
   tagCommitSql,
   taggedSnapshots,
} from "./extract_snapshots";
import { isBuildConflict } from "../run/extract_build_errors";
import { expirableSnapshots, expireSnapshotsSql } from "../run/storage_admin";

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
         null,
         "null",
         '"text"',
         '{"publisherExtract":{"address":"a","generation":0}}',
         // No served generation is fractional, so the binding never
         // matched such a tag either.
         '{"publisherExtract":{"address":"a","generation":1.5}}',
         '{"publisherExtract":{"address":"a","generation":"1"}}',
         '{"publisherExtract":{"generation":1}}',
      ]) {
         expect(readSnapshotTag(bad)).toBeUndefined();
      }
   });
});

describe("the place in a snapshot's tag", () => {
   it("reads back, and is absent from a tag that names none", () => {
      const tag = snapshotTag("a", 2, null, undefined, "d1");
      expect(readSnapshotTag(tag)).toEqual({
         address: "a",
         generation: 2,
         boundary: null,
         place: "d1",
      });
      expect(readSnapshotTag(snapshotTag("a", 2))).not.toHaveProperty("place");
      expect(readSnapshotTag(tag.replace('"d1"', "7"))).not.toHaveProperty(
         "place",
      );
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

   it("names them at any count, past the arguments a call may take", () => {
      const all = Array.from({ length: 1_000_000 }, (_, i) => i);
      const expire = expirableSnapshots(all, new Set([7]));
      expect(expire).toHaveLength(all.length - 2);
      expect(expire[0]).toBe(0);
      expect(expire.at(-1)).toBe(all.length - 2);
      expect(expire.includes(7)).toBe(false);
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
            `SELECT list(b.i::INTEGER ORDER BY b.i) AS l FROM ${table} AS b AT (VERSION => ${snapshots[generation]})`,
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

describe("the tagged snapshots a catalog answers", () => {
   const read = (answer: Record<string, unknown>[]) =>
      taggedSnapshots(async () => answer, "xsnaplake", undefined);
   const i = snapshotTag("a__x0000000000000001", 1);

   it("are none only from SQL NULL, and an answer it cannot read throws", async () => {
      expect(await read([{ l: null }])).toEqual([]);
      expect(await read([{ l: [{ s: "7", i, m: null }] }])).toEqual([
         { address: "a__x0000000000000001", generation: 1, snapshot: 7 },
      ]);
      // A commit under the author's name whose tag does not parse is no generation's.
      expect(await read([{ l: [{ s: "7", i: "{", m: null }] }])).toEqual([]);
      for (const answer of [
         [],
         [{}],
         [{ l: "[7]" }],
         [{ l: [null] }],
         [{ l: [{ s: null, i }] }],
         [{ l: [{ s: "", i }] }],
         [{ l: [{ s: "1.5", i }] }],
         [{ l: [{ s: "99999999999999999999", i }] }],
      ]) {
         await expect(read(answer)).rejects.toThrow("could not be read");
      }
   });
});

describe("a build's nonce in its commit message", () => {
   it("is read from the message a build writes, and from no other", () => {
      expect(commitNonce("extract orders__x0123456789abcdef__g2")).toBe(
         undefined,
      );
      expect(
         commitNonce("extract orders__x0123456789abcdef__g2 build 4f1c-9a"),
      ).toBe("4f1c-9a");
      expect(commitNonce(null)).toBe(undefined);
      expect(commitNonce(42)).toBe(undefined);
      expect(tagCommitSql("lake", "a__x0123456789abcdef", 2, "n1")).toContain(
         "'extract a__x0123456789abcdef__g2 build n1'",
      );
   });
});

describe("a lost race", () => {
   it("is DuckLake's Transaction conflict, never an origin's error that mentions a conflict", () => {
      expect(
         isBuildConflict(
            new Error(
               'Failed to commit DuckLake transaction: Transaction conflict - attempting to update table with index "5"',
            ),
         ),
      ).toBe(true);
      expect(
         isBuildConflict(
            new Error(
               "could not serialize access due to read/write dependencies among transactions (conflict out)",
            ),
         ),
      ).toBe(false);
      expect(
         isBuildConflict(
            "ERROR: canceling statement due to conflict with recovery",
         ),
      ).toBe(false);
   });
});

describe("an incremental generation's recorded boundary", () => {
   it("round-trips through the tag, a NULL one as null, and is absent from an older tag", () => {
      const at = "2026-01-01 04:00:00.000000";
      expect(readSnapshotTag(snapshotTag("a", 2, at))).toEqual({
         address: "a",
         generation: 2,
         boundary: at,
      });
      expect(readSnapshotTag(snapshotTag("a", 2, null))).toEqual({
         address: "a",
         generation: 2,
         boundary: null,
      });
      expect(readSnapshotTag(snapshotTag("a", 1))).toEqual({
         address: "a",
         generation: 1,
      });
   });
});
