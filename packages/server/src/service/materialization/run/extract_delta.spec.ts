// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental generation's commit (`commitDelta`), run through
 * `buildExtracts` over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts). The stubbed origin runs the bounded
 * delta read in the build's own session over the origin's rows as a
 * VALUES list, so the bound, the mark and the replace all execute: what
 * the copy holds after each generation, and which deltas are refused
 * (and with what reason) instead of committed.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as connection from "../../connections/connection";
import { tagCommitSql } from "../domain/extract_snapshots";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import { previousMark } from "./extract_delta";

const ADDRESS = "events__x0123456789abcdef";
const G1_TABLE = `${ADDRESS}__g1`;

let lake: FileLake;

beforeEach(async () => {
   lake = await fileLake();
});

afterEach(() => {
   lake.restore();
});

/** An origin of `(id BIGINT, w <type>)` rows, as a SELECT. */
function origin(type: string, rows: [number, string][]): string {
   const values = rows.map(([id, w]) => `(${id}::BIGINT, ${w}::${type})`);
   return `SELECT * FROM (VALUES ${values.join(", ")}) t(id, w)`;
}

function planned(
   wType: string,
   incremental: PlannedExtract["incremental"],
): PlannedExtract {
   return {
      sourceEntityId: ADDRESS,
      sourceID: "events_extract@a.malloy",
      target: "credible.events",
      connection: "credible",
      table: "events",
      address: ADDRESS,
      queryName: "events_extract",
      modelPath: "a.malloy",
      line: 0,
      destination: { name: "lake", schema: "main" },
      originConnection: "pg",
      originDialect: "postgres",
      sql: "SELECT * FROM origin_rows",
      columns: [
         { name: "id", type: "number" },
         { name: "w", type: wType },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      incremental,
   };
}

/**
 * A build context whose origin answers `rows()` for `origin_rows`, with
 * each read's SQL (the delta's bound included) recorded in `reads`.
 */
function context(
   rows: () => string,
   reads: string[] = [],
   over: Partial<ExtractBuildContext> = {},
): ExtractBuildContext {
   return {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "pg", type: "postgres" }) as never,
         getStorageDestination: () => lake.destination,
         getEnvironmentPath: () => lake.environmentPath,
      },
      managedSchemas: async () => new Set(["main"]),
      deps: {
         federate: async () => ({
            handle: "wh",
            sourceType: "postgres" as const,
            close: async () => {},
         }),
         read: async (_session, _type, _handle, sql) => {
            reads.push(sql);
            return {
               selectSQL: sql.replace(
                  "FROM origin_rows",
                  `FROM (${rows()}) origin_rows`,
               ),
               jobId: null,
               cost: null,
            };
         },
         numericColumns: async () => ({ columns: [], numeric: [] }),
      },
      originReads: new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) => sql,
               checks: [],
               findings: () => [],
            }),
         ],
      ]),
      ...over,
   };
}

async function build(
   p: PlannedExtract,
   generation: number,
   ctx: ExtractBuildContext,
   base?: ManifestEntry,
) {
   const checked = checkExtractInstructions(
      [
         {
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `m-${generation}`,
            physicalTableName: base
               ? base.physicalTableName
               : `${p.address}__g${generation}`,
            destination: "lake",
            generation,
            extract: {
               ...(base
                  ? {
                       mode: "incremental" as const,
                       base: {
                          generation: base.generation!,
                          entry: base,
                       },
                    }
                  : {}),
            },
         },
      ],
      [p],
   );
   expect(checked.problems).toEqual([]);
   const result = await buildExtracts(checked.extracts, ctx);
   return {
      entry: result.entries[p.sourceEntityId],
      failure: result.failures[p.sourceEntityId],
   };
}

/** The copy's rows at `snapshot`, as `id:w` strings ordered by id then w. */
async function copyAt(snapshot: number): Promise<string[]> {
   const rows = await lake.query(
      `SELECT id::INTEGER AS id, w::VARCHAR AS w FROM lake.main.${G1_TABLE} AT (VERSION => ${snapshot}) ORDER BY id, w NULLS FIRST`,
   );
   return rows.map((r) => `${String(r.id)}:${String(r.w)}`);
}

describe("an incremental commit's range replace", () => {
   it("replaces the rows at or past the mark, keeps those below, and echoes the new mark", async () => {
      const p = planned("timestamp", { watermark: "w" });
      let rows = origin("TIMESTAMP", [
         [1, "'2026-01-01 00:00:00'"],
         [2, "'2026-01-02 00:00:00'"],
      ]);
      const reads: string[] = [];
      const ctx = context(() => rows, reads);
      const g1 = await build(p, 1, ctx);
      expect(g1.failure).toBeUndefined();
      // A full generation echoes no watermark; only a delta does.
      expect(g1.entry.extract?.watermark).toBeUndefined();
      // Row 1 changed below the mark: the delta never reads it. Row 2 is
      // gone at the origin: the range from the mark is replaced whole.
      rows = origin("TIMESTAMP", [
         [1, "'2026-01-01 12:00:00'"],
         [3, "'2026-01-03 00:00:00'"],
      ]);
      const g2 = await build(p, 2, ctx, g1.entry);
      expect(g2.failure).toBeUndefined();
      expect(g2.entry).toMatchObject({
         physicalTableName: G1_TABLE,
         rowCount: 2,
         generation: 2,
         extract: { base: { generation: 1 } },
      });
      expect(g2.entry.extract?.watermark).toBe("2026-01-03 00:00:00");
      expect(reads[1]).toContain(
         `WHERE ("w" IS NULL OR NOT isfinite("w") OR "w" >= TIMESTAMP '2026-01-02 00:00:00.000000')`,
      );
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:2026-01-01 00:00:00",
         "3:2026-01-03 00:00:00",
      ]);
      // The base generation's snapshot still reads as it was.
      expect(await copyAt(g1.entry.extract!.snapshot!)).toEqual([
         "1:2026-01-01 00:00:00",
         "2:2026-01-02 00:00:00",
      ]);
   });

   it("moves the mark back by a temporal lookback=, so the delta re-reads the rows inside it", async () => {
      const p = planned("timestamp", {
         watermark: "w",
         lookbackSeconds: 86_400,
      });
      const g1Rows: [number, string][] = [
         [1, "'2026-01-01 00:00:00'"],
         [2, "'2026-01-02 06:00:00'"],
         [3, "'2026-01-03 00:00:00'"],
      ];
      let rows = origin("TIMESTAMP", g1Rows);
      const reads: string[] = [];
      const ctx = context(() => rows, reads);
      const g1 = (await build(p, 1, ctx)).entry;
      // Row 4 lands late inside the day of lookback: it is read.
      rows = origin("TIMESTAMP", [...g1Rows, [4, "'2026-01-02 12:00:00'"]]);
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.failure).toBeUndefined();
      expect(reads[1]).toContain(
         `"w" >= TIMESTAMP '2026-01-02 00:00:00.000000'`,
      );
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:2026-01-01 00:00:00",
         "2:2026-01-02 06:00:00",
         "3:2026-01-03 00:00:00",
         "4:2026-01-02 12:00:00",
      ]);
      // The echoed watermark is the data's maximum, not the lookback mark.
      expect(g2.entry.extract?.watermark).toBe("2026-01-03 00:00:00");
   });

   it("moves the mark back by a numeric lookback=, in the column's own units", async () => {
      const p = planned("number", { watermark: "w", lookbackNumber: "5" });
      const rows = origin("BIGINT", [
         [1, "10"],
         [2, "20"],
      ]);
      const reads: string[] = [];
      const ctx = context(() => rows, reads);
      const g1 = (await build(p, 1, ctx)).entry;
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.failure).toBeUndefined();
      expect(reads[1]).toContain(`"w" >= 15`);
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:10",
         "2:20",
      ]);
   });

   it("reads the whole origin and replaces the whole table when every stored watermark is NULL", async () => {
      const p = planned("timestamp", { watermark: "w" });
      let rows = origin("TIMESTAMP", [
         [1, "NULL"],
         [2, "NULL"],
      ]);
      const reads: string[] = [];
      const ctx = context(() => rows, reads);
      const g1 = await build(p, 1, ctx);
      expect(g1.failure).toBeUndefined();
      expect(g1.entry.extract?.watermark).toBeUndefined();
      rows = origin("TIMESTAMP", [[3, "NULL"]]);
      const g2 = await build(p, 2, ctx, g1.entry);
      expect(g2.failure).toBeUndefined();
      // No mark: the read is the planned query, unbounded.
      expect(reads[1]).not.toContain("WHERE");
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual(["3:null"]);
      expect(g2.entry.extract?.watermark).toBeUndefined();
   });

   it("replaces stored NULL watermarks with each delta once a mark exists", async () => {
      const p = planned("timestamp", { watermark: "w" });
      let rows = origin("TIMESTAMP", [
         [1, "'2026-01-01 00:00:00'"],
         [2, "NULL"],
      ]);
      const ctx = context(() => rows);
      const g1 = (await build(p, 1, ctx)).entry;
      rows = origin("TIMESTAMP", [
         [1, "'2026-01-01 00:00:00'"],
         [4, "NULL"],
      ]);
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.failure).toBeUndefined();
      // Row 1 (at the mark) is read again; NULL row 2 is gone, NULL row 4 is new.
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:2026-01-01 00:00:00",
         "4:null",
      ]);
   });

   it("derives the mark from finite values only, and replaces stored NaN and infinite watermarks with each delta", async () => {
      const p = planned("number", { watermark: "w" });
      const g1Rows = origin("DOUBLE", [
         [1, "1.5"],
         [2, "'NaN'"],
         [3, "'Infinity'"],
      ]);
      const reads: string[] = [];
      let rows = g1Rows;
      const g1 = await build(
         p,
         1,
         context(() => rows, reads),
      );
      expect(g1.failure).toBeUndefined();
      // The stub answers this delta as is, with the rows its bound reads;
      // the bound carries the origin dialect's non-finite test.
      rows = origin("DOUBLE", [
         [1, "1.5"],
         [5, "'-Infinity'"],
      ]);
      const g2 = await build(
         p,
         2,
         context(() => rows, reads, {
            deps: {
               ...context(() => rows).deps,
               read: async (_s, _t, _h, sql) => {
                  reads.push(sql);
                  return { selectSQL: rows, jobId: null, cost: null };
               },
            },
         }),
         g1.entry,
      );
      expect(g2.failure).toBeUndefined();
      expect(reads[1]).toContain(
         `WHERE ("w" IS NULL OR "w"::text IN ('NaN', 'Infinity', '-Infinity') OR "w" >= 1.5)`,
      );
      // NaN row 2 and infinite row 3 are replaced as a NULL would be.
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:1.5",
         "5:-inf",
      ]);
      expect(g2.entry.extract?.watermark).toBe("1.5");
   });
});

describe("an incremental commit's merge_key replace", () => {
   it("replaces the stored rows whose key the delta holds, at any watermark", async () => {
      const p = planned("timestamp", { watermark: "w", mergeKey: "id" });
      let rows = origin("TIMESTAMP", [
         [1, "'2026-01-01 00:00:00'"],
         [2, "'2026-01-02 00:00:00'"],
      ]);
      const ctx = context(() => rows);
      const g1 = (await build(p, 1, ctx)).entry;
      // Row 1 moved past the mark; row 2 is no longer at the origin, but a
      // merge only replaces the keys the delta holds.
      rows = origin("TIMESTAMP", [
         [1, "'2026-01-05 00:00:00'"],
         [3, "'2026-01-03 00:00:00'"],
      ]);
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.failure).toBeUndefined();
      expect(await copyAt(g2.entry.extract!.snapshot!)).toEqual([
         "1:2026-01-05 00:00:00",
         "2:2026-01-02 00:00:00",
         "3:2026-01-03 00:00:00",
      ]);
   });

   it("refuses a delta with a NULL merge key, not retryable, and leaves the table at its base", async () => {
      const p = planned("timestamp", { watermark: "w", mergeKey: "id" });
      let rows = origin("TIMESTAMP", [[1, "'2026-01-01 00:00:00'"]]);
      const ctx = context(() => rows);
      const g1 = (await build(p, 1, ctx)).entry;
      rows = `SELECT * FROM (VALUES (NULL::BIGINT, TIMESTAMP '2026-01-02 00:00:00')) t(id, w)`;
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.entry).toBeUndefined();
      expect(g2.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-merge-key-null", fix: [] },
         reason:
            'events_extract\'s merge_key="id" is null in the delta of generation 2: a merge needs a key that is non-null and unique within each delta, so 2 was not written',
         retryable: false,
      });
      const [head] = await lake.query(
         `SELECT count(*)::INTEGER AS n FROM lake.main.${G1_TABLE}`,
      );
      expect(head.n).toBe(1);
   });
});

describe("an incremental commit that must reseed", () => {
   it("refuses a base whose snapshot is not the table's head (head_mismatch), and a standalone run reseeds it in full", async () => {
      const p = planned("timestamp", { watermark: "w" });
      const rows = origin("TIMESTAMP", [[1, "'2026-01-01 00:00:00'"]]);
      const g1 = (
         await build(
            p,
            1,
            context(() => rows),
         )
      ).entry;
      await lake.query(
         `INSERT INTO lake.main.${G1_TABLE} VALUES (9, TIMESTAMP '2026-01-09')`,
      );
      const g2 = await build(
         p,
         2,
         context(() => rows),
         g1,
      );
      expect(g2.entry).toBeUndefined();
      expect(g2.failure?.retryable).toBe(false);
      expect(g2.failure?.code).toBeUndefined();
      expect(g2.failure?.reason).toMatch(
         new RegExp(
            `^extract credible\\.events generation 2: ${G1_TABLE}'s head is snapshot \\d+, not base generation 1's snapshot ${g1.extract!.snapshot}: an incremental generation extends the table's head; reseed with a full generation$`,
         ),
      );
      const reseeded = await build(
         p,
         2,
         context(() => rows, [], { reseedInRun: true }),
         g1,
      );
      expect(reseeded.failure).toBeUndefined();
      expect(reseeded.entry.physicalTableName).toBe(`${ADDRESS}__g2`);
      expect(reseeded.entry.extract?.base).toBeUndefined();
   });

   it("refuses a base whose snapshot the destination does not hold (base_snapshot_missing)", async () => {
      const p = planned("timestamp", { watermark: "w" });
      const rows = origin("TIMESTAMP", [[1, "'2026-01-01 00:00:00'"]]);
      const g1 = (
         await build(
            p,
            1,
            context(() => rows),
         )
      ).entry;
      const g2 = await build(
         p,
         2,
         context(() => rows),
         {
            ...g1,
            extract: { ...g1.extract!, snapshot: 999_999 },
         },
      );
      expect(g2.entry).toBeUndefined();
      expect(g2.failure).toMatchObject({
         reason: `extract credible.events generation 2: base generation 1's snapshot 999999 does not exist on ${G1_TABLE}: reseed with a full generation`,
         retryable: false,
      });
      expect(g2.failure?.code).toBeUndefined();
   });

   it("refuses a delta whose column types differ from the table's (shape_mismatch), narrower as well as wider", async () => {
      const p = planned("timestamp", { watermark: "w" });
      let rows = `SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-01-01')) t(id, w)`;
      const ctx = context(() => rows);
      const g1 = (await build(p, 1, ctx)).entry;
      rows = `SELECT * FROM (VALUES (2::INTEGER, TIMESTAMP '2026-01-02')) t(id, w)`;
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.entry).toBeUndefined();
      expect(g2.failure).toMatchObject({
         reason: `extract credible.events generation 2: events_extract.id reads as INTEGER where ${G1_TABLE} holds BIGINT: a delta would change its values to fit, so reseed with a full generation`,
         retryable: false,
      });
   });

   it("refuses a delta missing a column the table holds (shape_mismatch)", async () => {
      const p = planned("timestamp", { watermark: "w" });
      let rows = `SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-01-01', 'a')) t(id, w, note)`;
      const ctx = context(() => rows);
      const g1 = (await build(p, 1, ctx)).entry;
      rows = `SELECT * FROM (VALUES (2::BIGINT, TIMESTAMP '2026-01-02')) t(id, w)`;
      const g2 = await build(p, 2, ctx, g1);
      expect(g2.entry).toBeUndefined();
      expect(g2.failure?.reason).toBe(
         `extract credible.events generation 2: events_extract.note reads as no column where ${G1_TABLE} holds VARCHAR: a delta would change its values to fit, so reseed with a full generation`,
      );
   });
});

describe("the mark of a generation an earlier release built", () => {
   it("is the copy's newest value at or below the time its snapshot was committed, however late the build", async () => {
      const session = new DuckDBConnection("old_gen", ":memory:");
      try {
         await connection.attachDuckLakeReadWrite(
            session as never,
            "lake",
            {} as never,
         );
         // Built as an earlier release did: a tag with no boundary. Row 2 is
         // stamped in the future of its commit.
         await session.runSQL("BEGIN TRANSACTION");
         await session.runSQL(
            `CREATE TABLE lake.main.${G1_TABLE} AS SELECT * FROM (VALUES (1::BIGINT, (now() - INTERVAL 1 DAY)::TIMESTAMP), (2::BIGINT, TIMESTAMP '2099-01-01')) t(id, w)`,
         );
         await session.runSQL(tagCommitSql("lake", ADDRESS, 1));
         await session.runSQL("COMMIT");
         const [snap] = (
            await session.runSQL(
               `SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('lake')`,
            )
         ).rows as { s: number }[];
         const [first] = (
            await session.runSQL(
               `SELECT strftime(w, '%Y-%m-%d %H:%M:%S.%f') AS w1 FROM lake.main.${G1_TABLE} WHERE id = 1`,
            )
         ).rows as { w1: string }[];
         const row = { s: snap.s, w1: first.w1 };
         // This build runs after row 2's time has come.
         const mark = await previousMark(
            session as never,
            { destinationName: "lake", schema: "main" } as never,
            `lake.main.${G1_TABLE}`,
            { column: '"w"', kind: "timestamp", cap: "2100-01-01 00:00:00" },
            row.s,
            {},
         );
         expect(mark).toBe(row.w1);
      } finally {
         await session.runSQL('DETACH "lake"').catch(() => undefined);
         await session.close();
      }
   });
});
