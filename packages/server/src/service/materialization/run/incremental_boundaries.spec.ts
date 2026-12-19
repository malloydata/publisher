// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which rows a delta reads at its boundaries, in both incremental engines,
 * executed on each warehouse it runs on: DuckDB always, and Postgres when
 * PUBLISHER_TEST_POSTGRES_URL is set.
 *
 * - The stored engine (incremental_apply.ts): the seed's table, its recorded
 *   boundary (`seedCoveredThrough`), then `planIncrementalStep` and the
 *   delta's statements, all run on the warehouse.
 * - The extract engine (extract_delta.ts): `buildExtracts` over a DuckLake on
 *   local files, whose origin read runs on the warehouse with the delta's
 *   bound as the origin dialect spells it, its rows handed to the build.
 *
 * Each case seeds, changes the origin, refreshes once, and pins the delta's
 * bound and what the copy then holds.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { PlannedExtract } from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import type { ManifestEntry } from "../domain/types";
import { type ExtractBuildContext } from "./extract_build";
import { buildExtracts } from "../../../test_helpers/extract_builds";
import {
   applyDeltaScript,
   planIncrementalStep,
   seedCoveredThrough,
   warehouseDeltaTarget,
   type IncrementalLineage,
   type IncrementalStep,
   type SqlRunner,
   type WatermarkBound,
} from "./incremental_apply";
import { probeSelect } from "./warehouse_sql";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** A warehouse the engines run on. */
interface Warehouse {
   dialect: "duckdb" | "postgres";
   runner: SqlRunner;
   /** A table of this warehouse, quoted, and its logical (unquoted) path. */
   quoted(name: string): string;
   logical(name: string): string;
   /** The cast to text a row's watermark is handed over by. */
   text(column: string): string;
   close(): Promise<void>;
}

const SCHEMA = `incr_b_${Math.random().toString(36).slice(2, 8)}`;

async function duckdbWarehouse(): Promise<Warehouse> {
   const db = new DuckDBConnection("wh", ":memory:");
   await db.runSQL(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
   return {
      dialect: "duckdb",
      runner: (sql) => db.runSQL(sql),
      quoted: (name) => `"${SCHEMA}"."${name}"`,
      logical: (name) => `${SCHEMA}.${name}`,
      text: (column) => `CAST(${column} AS VARCHAR)`,
      close: async () => {
         await db.runSQL(`DROP SCHEMA ${SCHEMA} CASCADE`);
         await db.close();
      },
   };
}

async function postgresWarehouse(url: string): Promise<Warehouse> {
   const db = new PostgresConnection({ name: "wh", connectionString: url });
   await db.runSQL(`CREATE SCHEMA IF NOT EXISTS ${SCHEMA}`);
   return {
      dialect: "postgres",
      runner: (sql) => db.runSQL(sql),
      quoted: (name) => `"${SCHEMA}"."${name}"`,
      logical: (name) => `${SCHEMA}.${name}`,
      text: (column) => `CAST(${column} AS TEXT)`,
      close: async () => {
         await db.runSQL(`DROP SCHEMA ${SCHEMA} CASCADE`);
         await db.close();
      },
   };
}

const WAREHOUSES: [string, () => Promise<Warehouse>][] = [
   ["duckdb", duckdbWarehouse],
   ...(POSTGRES_URL
      ? [
           ["postgres", () => postgresWarehouse(POSTGRES_URL)] as [
              string,
              () => Promise<Warehouse>,
           ],
        ]
      : []),
];

/** A row `(id, w, v)`, `w` as a SQL literal both warehouses read. */
type Row = [number, string, number];

const ts = (text: string) => `TIMESTAMP '${text}'`;
const NAN = `CAST('NaN' AS FLOAT8)`;
const INF = `CAST('Infinity' AS FLOAT8)`;
const NEG_INF = `CAST('-Infinity' AS FLOAT8)`;
const TS_INF = `CAST('infinity' AS TIMESTAMP)`;

/** The column types of `(id, w, v)`. */
interface Shape {
   w: "TIMESTAMP" | "DATE" | "BIGINT" | "FLOAT8";
   v?: "BIGINT" | "FLOAT8";
}

let tableNo = 0;

/** The watermark's Malloy type. */
function malloyType(shape: Shape): string {
   return shape.w === "TIMESTAMP"
      ? "timestamp"
      : shape.w === "DATE"
        ? "date"
        : "number";
}

/** (Re)create `name` as `(id BIGINT, w, v)` holding `rows`. */
async function setTable(
   wh: Warehouse,
   name: string,
   shape: Shape,
   rows: Row[],
): Promise<void> {
   await wh.runner(`DROP TABLE IF EXISTS ${wh.quoted(name)}`);
   await wh.runner(
      `CREATE TABLE ${wh.quoted(name)} (id BIGINT, w ${shape.w}, v ${shape.v ?? "BIGINT"})`,
   );
   if (rows.length > 0) {
      await wh.runner(
         `INSERT INTO ${wh.quoted(name)} VALUES ${rows
            .map(([id, w, v]) => `(${id}, ${w}, ${v})`)
            .join(", ")}`,
      );
   }
}

/** `id:v` for each row of `relation`, by id then v. */
async function idsAndValues(
   wh: Warehouse,
   relation: string,
): Promise<string[]> {
   const result = await wh.runner(
      probeSelect(
         wh.dialect,
         `SELECT CAST(id AS INTEGER) AS id, CAST(v AS INTEGER) AS v FROM ${relation} ORDER BY id, v`,
      ),
   );
   return (result.rows as Record<string, unknown>[]).map(
      (r) => `${String(r.id)}:${String(r.v)}`,
   );
}

// ─── The stored engine ──────────────────────────────────────────────────────

interface StoredCase {
   shape: Shape;
   seed: Row[];
   origin: Row[];
   /** The origin's shape after the change; the seed's when absent. */
   originShape?: Shape;
   mergeKeys?: string[];
   lookbackSeconds?: number;
   /** The refresh's run clock, and the seed's unless `seedAt` is given. */
   runAt?: Date;
   seedAt?: Date;
   /** Later refreshes: the origin each reads, at its own clock. */
   later?: { origin: Row[]; at: Date }[];
}

const RUN_AT = new Date("2026-01-02T00:00:00Z");

interface StoredOutcome {
   recorded?: WatermarkBound;
   recordError?: string;
   step?: IncrementalStep;
   /** Every refresh's step, the first one's and each later one's. */
   steps?: IncrementalStep[];
   /** The first delta's statements, as one text. */
   sql: string;
   rows: string[];
}

/**
 * Seed a stored table from the origin, record its boundary, change the
 * origin, and refresh once as the build does.
 */
async function storedRefresh(
   wh: Warehouse,
   c: StoredCase,
): Promise<StoredOutcome> {
   const n = tableNo++;
   const src = `src_${n}`;
   const dst = `dst_${n}`;
   await setTable(wh, src, c.shape, c.seed);
   await wh.runner(
      `CREATE TABLE ${wh.quoted(dst)} AS SELECT id, w, v FROM ${wh.quoted(src)}`,
   );
   const mergeKeys = c.mergeKeys ?? [];
   const lineage: IncrementalLineage = {
      physicalTableName: wh.logical(dst),
      connectionName: "wh",
      sourceEntityId: "sid",
      watermarkName: "w",
      watermarkType: malloyType(c.shape),
      mergeKeys,
      scopeColumns: [],
      strategy: mergeKeys.length > 0 ? "merge" : "range_replace",
      ...(c.lookbackSeconds ? { lookbackSeconds: c.lookbackSeconds } : {}),
   };
   const recorded = await seedCoveredThrough(
      wh.runner,
      wh.dialect,
      lineage,
      wh.quoted(dst),
      c.seedAt ?? c.runAt ?? RUN_AT,
   );
   await setTable(wh, src, c.originShape ?? c.shape, c.origin);
   if (!recorded.bound) {
      return {
         recordError: recorded.error,
         sql: "",
         rows: await idsAndValues(wh, wh.quoted(dst)),
      };
   }
   const refresh = (covered: WatermarkBound, now: Date) =>
      planIncrementalStep({
         target: warehouseDeltaTarget({
            dialect: wh.dialect,
            runner: wh.runner,
            quotedTablePath: wh.quoted(dst),
            lineage,
            sourceSQL: `SELECT id, w, v FROM ${wh.quoted(src)}`,
         }),
         lineage,
         ledgerEntry: {
            sourceEntityId: "sid",
            coveredThroughValue: covered.value,
            coveredThroughType: covered.malloyType,
            watermarkDimension: "w",
            mergeKeyDimensions: mergeKeys,
            derivedStrategy: lineage.strategy,
            physicalTableName: lineage.physicalTableName,
            connectionName: "wh",
         },
         forceRefresh: false,
         now,
         columns: ["id", "w", "v"],
         postgresVersionNum: 150000,
      });
   let step = await refresh(recorded.bound, c.runAt ?? RUN_AT);
   const steps = [step];
   for (const next of c.later ?? []) {
      if (step.mode === "delta") {
         await applyDeltaScript(wh.runner, wh.dialect, step.statements);
      }
      const covered =
         step.mode === "seed" ? recorded.bound : step.coveredThrough!;
      await setTable(wh, src, c.originShape ?? c.shape, next.origin);
      step = await refresh(covered, next.at);
      steps.push(step);
   }
   if (step.mode === "delta") {
      await applyDeltaScript(wh.runner, wh.dialect, step.statements);
   }
   return {
      recorded: recorded.bound,
      step: steps[0],
      steps,
      sql: steps[0].mode === "delta" ? steps[0].statements.join("\n") : "",
      rows: await idsAndValues(wh, wh.quoted(dst)),
   };
}

/** The step's mode, reason code and range, for one assertion. */
function stepOf(step: IncrementalStep | undefined) {
   if (!step) return undefined;
   if (step.mode === "delta") {
      return { mode: step.mode, start: step.start.value, end: step.end.value };
   }
   return { mode: step.mode, reasonCode: step.reasonCode };
}

// ─── The extract engine ─────────────────────────────────────────────────────

const ADDRESS = "events__x0123456789abcdef";
const G1_TABLE = `${ADDRESS}__g1`;

interface ExtractCase {
   shape: Shape;
   seed: Row[];
   origin: Row[];
   originShape?: Shape;
   mergeKey?: string;
   lookbackSeconds?: number;
   lookbackNumber?: string;
   /** The clock generations 1 and 2 build at; the real one when absent. */
   at?: Date;
   /** Generation 2's clock, when not `at`'s. */
   refreshAt?: Date;
   /** Later generations: the origin each reads, at its own clock. */
   later?: { origin: Row[]; at: Date }[];
}

interface ExtractOutcome {
   /** The delta's read, as the origin ran it. */
   read: string;
   failure?: { reason?: string; code?: string };
   watermark?: string;
   rows: string[];
}

/** DuckDB's spelling of an origin column type, for the rows handed over. */
const DUCK_TYPE: Record<string, string> = {
   TIMESTAMP: "TIMESTAMP",
   DATE: "DATE",
   BIGINT: "BIGINT",
   FLOAT8: "DOUBLE",
};

/**
 * The rows `sql` reads on the warehouse, as a DuckDB SELECT of VALUES typed
 * by `shape`: what a passthrough read hands the build's session.
 */
async function handedOver(
   wh: Warehouse,
   sql: string,
   shape: Shape,
): Promise<string> {
   const result = await wh.runner(
      probeSelect(
         wh.dialect,
         `SELECT CAST(id AS BIGINT) AS id, ${wh.text("w")} AS w, ${wh.text("v")} AS v FROM (${sql}) __r`,
      ),
   );
   const w = DUCK_TYPE[shape.w];
   const v = DUCK_TYPE[shape.v ?? "BIGINT"];
   const rows = (result.rows as Record<string, unknown>[]).map(
      (r) =>
         `(${String(r.id)}::BIGINT, ${r.w === null ? "NULL" : `'${String(r.w)}'`}::${w}, ${r.v === null ? "NULL" : `'${String(r.v)}'`}::${v})`,
   );
   return rows.length > 0
      ? `SELECT * FROM (VALUES ${rows.join(", ")}) t(id, w, v)`
      : `SELECT * FROM (VALUES (NULL::BIGINT, NULL::${w}, NULL::${v})) t(id, w, v) WHERE false`;
}

/**
 * Build generation 1 (full) and 2 (a delta) of an extract whose origin is
 * `src` on the warehouse, changing the origin between them.
 */
async function extractRefresh(
   lake: FileLake,
   wh: Warehouse,
   c: ExtractCase,
): Promise<ExtractOutcome> {
   const src = `xsrc_${tableNo++}`;
   await setTable(wh, src, c.shape, c.seed);
   let shape = c.shape;
   const reads: string[] = [];
   const planned: PlannedExtract = {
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
      originConnection: "wh",
      originDialect: wh.dialect,
      sql: `SELECT id, w, v FROM ${wh.quoted(src)}`,
      columns: [
         { name: "id", type: "number" },
         {
            name: "w",
            type: malloyType(c.shape),
         },
         { name: "v", type: "number" },
      ],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      incremental: {
         watermark: "w",
         ...(c.mergeKey ? { mergeKey: c.mergeKey } : {}),
         ...(c.lookbackSeconds ? { lookbackSeconds: c.lookbackSeconds } : {}),
         ...(c.lookbackNumber ? { lookbackNumber: c.lookbackNumber } : {}),
      },
   };
   const ctx: ExtractBuildContext = {
      owner: "e1/pkg",
      environment: {
         getApiConnection: () => ({ name: "wh", type: "postgres" }) as never,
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
               selectSQL: await handedOver(wh, sql, shape),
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
   };
   const build = async (generation: number, base?: ManifestEntry) => {
      const checked = checkExtractInstructions(
         [
            {
               sourceEntityId: planned.sourceEntityId,
               materializedTableId: `m-${generation}`,
               physicalTableName: base
                  ? base.physicalTableName
                  : `${planned.address}__g${generation}`,
               destination: "lake",
               extract: {
                  generation,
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
         [planned],
      );
      expect(checked.problems).toEqual([]);
      const result = await buildExtracts(checked.extracts, ctx);
      return {
         entry: result.entries[planned.sourceEntityId],
         failure: result.failures[planned.sourceEntityId],
      };
   };
   if (c.at) setSystemTime(c.at);
   try {
      const g1 = await build(1);
      expect(g1.failure).toBeUndefined();
      await setTable(wh, src, c.originShape ?? c.shape, c.origin);
      shape = c.originShape ?? c.shape;
      if (c.refreshAt) setSystemTime(c.refreshAt);
      let g2 = await build(2, g1.entry);
      const first = g2;
      let generation = 2;
      for (const next of c.later ?? []) {
         expect(g2.failure).toBeUndefined();
         await setTable(wh, src, c.originShape ?? c.shape, next.origin);
         setSystemTime(next.at);
         g2 = await build(++generation, g2.entry);
      }
      return await outcome(first, (g2.entry ?? g1.entry).extract!.snapshot!);
   } finally {
      setSystemTime();
   }
   async function outcome(
      g2: Awaited<ReturnType<typeof build>>,
      snapshot: number,
   ): Promise<ExtractOutcome> {
      const rows = await lake.query(
         `SELECT CAST(id AS INTEGER) AS id, CAST(v AS INTEGER) AS v FROM lake.main.${G1_TABLE} AT (VERSION => ${snapshot}) ORDER BY id, v`,
      );
      return {
         read: reads[1] ?? "",
         ...(g2.failure
            ? { failure: { reason: g2.failure.reason, code: g2.failure.code } }
            : {}),
         ...(g2.entry?.extract?.watermark !== undefined
            ? { watermark: g2.entry.extract.watermark }
            : {}),
         rows: rows.map((r) => `${String(r.id)}:${String(r.v)}`),
      };
   }
}

// ─── The cases ──────────────────────────────────────────────────────────────

const TS: Shape = { w: "TIMESTAMP" };
const SEED: Row[] = [
   [1, ts("2026-01-01 10:00:00"), 1],
   [2, ts("2026-01-01 12:00:00"), 1],
];

describe.each(WAREHOUSES)("incremental boundaries on %s", (_name, open) => {
   let wh: Warehouse;
   let lake: FileLake;

   beforeAll(async () => {
      wh = await open();
   });
   afterAll(async () => {
      await wh.close();
   });
   beforeEach(async () => {
      lake = await fileLake();
   });
   afterEach(() => {
      lake.restore();
   });

   describe("a row exactly at the previous mark", () => {
      // Row 2 is restated at the mark (v 1 -> 2); row 3 lands late at it.
      const origin: Row[] = [
         [1, ts("2026-01-01 10:00:00"), 1],
         [2, ts("2026-01-01 12:00:00"), 2],
         [3, ts("2026-01-01 12:00:00"), 1],
      ];

      it("stored: read again, with no newer row too", async () => {
         const out = await storedRefresh(wh, { shape: TS, seed: SEED, origin });
         // The boundary is the seed's newest value, not its clock.
         expect(out.recorded?.value).toBe("2026-01-01 12:00:00");
         expect(stepOf(out.step)).toEqual({
            mode: "delta",
            start: "2026-01-01 12:00:00",
            end: "2026-01-01 12:00:00",
         });
         expect(out.rows).toEqual(["1:1", "2:2", "3:1"]);
      });

      it("stored: read again when a newer row moves the mark on", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin: [...origin, [4, ts("2026-01-01 13:00:00"), 1]],
         });
         expect(stepOf(out.step)).toEqual({
            mode: "delta",
            start: "2026-01-01 12:00:00",
            end: "2026-01-01 13:00:00",
         });
         expect(out.sql).toContain(
            `("w" IS NULL OR ("w" >= TIMESTAMP '2026-01-01 12:00:00' AND "w" <= TIMESTAMP '2026-01-01 13:00:00'))`,
         );
         expect(out.rows).toEqual(["1:1", "2:2", "3:1", "4:1"]);
      });

      it("extract: read again", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin,
         });
         expect(out.read).toContain(
            `("w" IS NULL OR NOT isfinite("w") OR "w" >= TIMESTAMP '2026-01-01 12:00:00.000000')`,
         );
         expect(out.rows).toEqual(["1:1", "2:2", "3:1"]);
      });
   });

   describe("a row landing late at the previous mark arrives once", () => {
      const DATE: Shape = { w: "DATE" };
      const dated: Row[] = [
         [1, "DATE '2026-01-01'", 1],
         [2, "DATE '2026-01-02'", 1],
      ];
      const BATCH: Shape = { w: "BIGINT" };
      const batches: Row[] = [
         [1, "10", 1],
         [2, "20", 1],
      ];
      const cases: [string, Shape, Row[], string[]][] = [
         ["a range replace on a date watermark", DATE, dated, []],
         ["a range replace on a batch id", BATCH, batches, []],
         ["a merge on a date watermark", DATE, dated, ["id"]],
      ];
      for (const [label, shape, seed, mergeKeys] of cases) {
         const late = seed[1][1];
         it(`stored, ${label}`, async () => {
            const out = await storedRefresh(wh, {
               shape,
               seed,
               origin: [...seed, [3, late, 1]],
               mergeKeys,
            });
            expect(out.step?.mode).toBe("delta");
            expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
         });
         it(`extract, ${label}`, async () => {
            const out = await extractRefresh(lake, wh, {
               shape,
               seed,
               origin: [...seed, [3, late, 1]],
               ...(mergeKeys.length > 0 ? { mergeKey: mergeKeys[0] } : {}),
            });
            expect(out.failure).toBeUndefined();
            expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
         });
      }
   });

   describe("a row exactly at the new mark", () => {
      const NUM: Shape = { w: "BIGINT" };
      const seed: Row[] = [
         [1, "10", 1],
         [2, "20", 1],
      ];
      const origin: Row[] = [...seed, [3, "30", 1], [4, "25", 1]];

      it("stored, number: read, the range ending at the frontier", async () => {
         const out = await storedRefresh(wh, { shape: NUM, seed, origin });
         expect(out.recorded?.value).toBe("20");
         expect(stepOf(out.step)).toEqual({
            mode: "delta",
            start: "20",
            end: "30",
         });
         expect(out.sql).toContain(
            `("w" IS NULL OR ("w" >= 20 AND "w" <= 30))`,
         );
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "4:1"]);
      });

      it("extract, number: read, with no upper bound", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: NUM,
            seed,
            origin,
         });
         expect(out.read).toContain(`"w" >= 20)`);
         expect(out.read).not.toContain("<");
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "4:1"]);
         expect(out.watermark).toBe("30");
      });
   });

   // A zone-less watermark's recorded mark is capped twelve hours behind
   // the run's UTC clock; reads are never capped.
   describe("a future-dated row", () => {
      // Row 5 is stamped 2026-01-03; row 3 is new. Row 4, stamped before row
      // 5 and after the first run's cap, lands later.
      const F = ts("2026-01-03 00:00:00");
      const first: Row[] = [
         ...SEED,
         [3, ts("2026-01-01 13:00:00"), 1],
         [5, F, 1],
      ];
      const second: Row[] = [...first, [4, ts("2026-01-02 06:00:00"), 1]];
      const later = [
         { origin: second, at: new Date("2026-01-02T12:00:00Z") },
         { origin: second, at: new Date("2026-01-04T00:00:00Z") },
      ];

      it("stored: is copied at once and read again, moves no recorded mark, and skips no later row", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin: first,
            later,
         });
         expect(out.steps?.map(stepOf)).toEqual([
            {
               mode: "delta",
               start: "2026-01-01 12:00:00",
               end: "2026-01-03 00:00:00",
            },
            {
               mode: "delta",
               start: "2026-01-01 12:00:00",
               end: "2026-01-03 00:00:00",
            },
            {
               mode: "delta",
               start: "2026-01-01 13:00:00",
               end: "2026-01-03 00:00:00",
            },
         ]);
         // Each recorded mark is no later than its run's cap.
         expect(
            out.steps?.map((s) => s.mode === "delta" && s.coveredThrough.value),
         ).toEqual([
            "2026-01-01 12:00:00",
            "2026-01-02 00:00:00",
            "2026-01-03 00:00:00",
         ]);
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "4:1", "5:1"]);
      });

      it("stored: the first run copies it", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin: first,
         });
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "5:1"]);
      });

      it("extract: is copied at once and read again, moves no recorded mark, and skips no later row", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin: first,
            at: new Date("2026-01-02T00:00:00Z"),
            later,
         });
         // Generation 2 reads from the seed's mark, with no upper bound.
         expect(out.read).toMatch(
            /"w" >= TIMESTAMP '2026-01-01 12:00:00\.000000'\)$/,
         );
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "4:1", "5:1"]);
      });

      it("extract: the first run copies it", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin: first,
            at: new Date("2026-01-02T00:00:00Z"),
         });
         expect(out.rows).toEqual(["1:1", "2:1", "3:1", "5:1"]);
      });
   });

   describe("a row the seed copied stamped past its cap", () => {
      // The seed runs at 16:00, its cap 04:00, and copies row 2, stamped
      // 06:00. The refresh runs the next day at 00:00.
      const seed: Row[] = [
         [1, ts("2026-01-01 03:00:00"), 1],
         [2, ts("2026-01-01 06:00:00"), 1],
      ];
      const seedAt = new Date("2026-01-01T16:00:00Z");
      const refreshAt = new Date("2026-01-02T00:00:00Z");
      // Row 4, stamped 03:30, after the copy's newest value at or below the
      // cap, lands later; so does row 3, stamped 05:00.
      const between: Row[] = [...seed, [4, ts("2026-01-01 03:30:00"), 1]];
      const late: Row[] = [...seed, [3, ts("2026-01-01 05:00:00"), 1]];
      for (const mergeKeys of [[], ["id"]]) {
         const how = mergeKeys.length > 0 ? "a merge" : "a range replace";
         it(`stored, ${how}: a row stamped between the copy's newest value and the cap arrives`, async () => {
            const out = await storedRefresh(wh, {
               shape: TS,
               seed,
               origin: between,
               seedAt,
               runAt: refreshAt,
               mergeKeys,
            });
            expect(out.rows).toEqual(["1:1", "2:1", "4:1"]);
         });
         it(`extract, ${how}: a row stamped between the copy's newest value and the cap arrives`, async () => {
            const out = await extractRefresh(lake, wh, {
               shape: TS,
               seed,
               origin: between,
               at: seedAt,
               refreshAt,
               ...(mergeKeys.length > 0 ? { mergeKey: "id" } : {}),
            });
            // The seed recorded its newest value at or below its cap.
            expect(out.read).toMatch(
               /"w" >= TIMESTAMP '2026-01-01 03:00:00\.000000'\)$/,
            );
            expect(out.rows).toEqual(["1:1", "2:1", "4:1"]);
         });
      }

      it("stored: never becomes the mark, so the row stamped before it arrives", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed,
            origin: late,
            seedAt,
            runAt: refreshAt,
         });
         expect(out.recorded?.value).toBe("2026-01-01 04:00:00");
         expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
      });

      it("extract: never becomes the mark, so the row stamped before it arrives", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed,
            origin: late,
            at: seedAt,
            refreshAt,
         });
         expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
      });
   });

   describe("a zone-less row in its own zone's future", () => {
      // The run's UTC clock is 2026-01-02 00:00. A source west of UTC writes
      // its wall time: row 2, stamped 18:00, is ahead of its own clock (for
      // UTC-8, 16:00), yet past no UTC clock. Row 3, stamped 17:00 before
      // row 2, lands later; the refresh runs an hour on.
      const seed: Row[] = [
         [1, ts("2026-01-01 11:00:00"), 1],
         [2, ts("2026-01-01 18:00:00"), 1],
      ];
      const origin: Row[] = [...seed, [3, ts("2026-01-01 17:00:00"), 1]];
      const seedAt = new Date("2026-01-02T00:00:00Z");
      const refreshAt = new Date("2026-01-02T01:00:00Z");

      it("stored: never becomes the mark, so the row stamped before it arrives", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed,
            origin,
            seedAt,
            runAt: refreshAt,
         });
         expect(out.recorded?.value).toBe("2026-01-01 12:00:00");
         expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
      });

      it("extract: never becomes the mark, so the row stamped before it arrives", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed,
            origin,
            at: seedAt,
            refreshAt,
         });
         expect(out.read).toMatch(
            /"w" >= TIMESTAMP '2026-01-01 11:00:00\.000000'\)$/,
         );
         expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
      });
   });

   describe("lookback=", () => {
      // Row 4 sits exactly lookback= below the mark, row 5 inside it.
      const origin: Row[] = [
         [1, ts("2026-01-01 10:00:00"), 1],
         [2, ts("2026-01-01 12:00:00"), 2],
         [4, ts("2026-01-01 11:00:00"), 2],
         [5, ts("2026-01-01 11:30:00"), 1],
      ];

      it("stored: reads from the newest stored value less lookback=", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin,
            mergeKeys: ["id"],
            lookbackSeconds: 3600,
         });
         expect(stepOf(out.step)).toEqual({
            mode: "delta",
            start: "2026-01-01 11:00:00",
            end: "2026-01-01 12:00:00",
         });
         expect(out.rows).toEqual(["1:1", "2:2", "4:2", "5:1"]);
      });

      it("extract: reads from the mark less lookback=", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin,
            lookbackSeconds: 3600,
         });
         expect(out.read).toContain(
            `"w" >= TIMESTAMP '2026-01-01 11:00:00.000000'`,
         );
         expect(out.rows).toEqual(["1:1", "2:2", "4:2", "5:1"]);
      });
   });

   describe("a NULL watermark", () => {
      const seed: Row[] = [
         [1, ts("2026-01-01 10:00:00"), 1],
         [2, "NULL", 1],
         [3, ts("2026-01-01 12:00:00"), 1],
      ];
      // NULL row 2 is gone, NULL row 4 is new, row 5 moves the mark on.
      const origin: Row[] = [
         [1, ts("2026-01-01 10:00:00"), 1],
         [3, ts("2026-01-01 12:00:00"), 1],
         [4, "NULL", 1],
         [5, ts("2026-01-01 14:00:00"), 1],
      ];

      it("stored: every NULL row is in the delta and the range replace", async () => {
         const out = await storedRefresh(wh, { shape: TS, seed, origin });
         expect(out.step?.mode).toBe("delta");
         expect(out.rows).toEqual(["1:1", "3:1", "4:1", "5:1"]);
      });

      it("extract: every NULL row is in the delta and the range replace", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed,
            origin,
         });
         expect(out.rows).toEqual(["1:1", "3:1", "4:1", "5:1"]);
      });

      it("stored: a table whose every watermark is NULL records no boundary", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: [[1, "NULL", 1]],
            origin: [[2, "NULL", 1]],
         });
         expect(out.recorded).toBeUndefined();
         expect(out.recordError).toBeUndefined();
      });

      it("extract: a copy whose every watermark is NULL is replaced whole", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: [[1, "NULL", 1]],
            origin: [[2, "NULL", 1]],
         });
         expect(out.read).not.toContain("WHERE");
         expect(out.rows).toEqual(["2:1"]);
      });
   });

   describe("a non-finite watermark", () => {
      const FLOAT: Shape = { w: "FLOAT8" };
      const seed: Row[] = [
         [1, "1.5", 1],
         [2, NAN, 1],
         [3, INF, 1],
      ];

      it("stored, number: a NaN maximum is no boundary", async () => {
         const out = await storedRefresh(wh, {
            shape: FLOAT,
            seed,
            origin: seed,
         });
         expect(out.recorded).toBeUndefined();
         expect(out.recordError).toContain("not a finite number");
      });

      it("stored, timestamp: an infinite new mark is refused, and nothing is read", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin: [
               ...SEED,
               [3, TS_INF, 1],
               [4, ts("2026-01-01 13:30:00"), 1],
            ],
         });
         expect(stepOf(out.step)).toEqual({
            mode: "skip",
            reasonCode: "frontier_unreadable",
         });
         expect(out.rows).toEqual(["1:1", "2:1"]);
      });

      it("extract, number: the mark is finite, and non-finite rows are in every delta", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: FLOAT,
            seed,
            origin: [
               [1, "1.5", 1],
               [5, NEG_INF, 1],
               [6, "2.5", 1],
            ],
         });
         expect(out.read).toMatch(/ OR "w" >= 1\.5\)$/);
         expect(out.rows).toEqual(["1:1", "5:1", "6:1"]);
         expect(out.watermark).toBe("2.5");
      });

      it("extract, timestamp: an infinite row is in every delta", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin: [...SEED, [3, TS_INF, 1]],
         });
         expect(out.rows).toEqual(["1:1", "2:1", "3:1"]);
      });
   });

   describe("a column whose type changed", () => {
      const origin: Row[] = [...SEED, [3, ts("2026-01-01 14:00:00"), 1]];
      const widened: Shape = { w: "TIMESTAMP", v: "FLOAT8" };

      it("stored: rebuilds in full", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed: SEED,
            origin,
            originShape: widened,
         });
         expect(stepOf(out.step)).toEqual({
            mode: "seed",
            reasonCode: "shape_mismatch",
         });
      });

      it("extract: refuses the delta, to reseed", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed: SEED,
            origin,
            originShape: widened,
         });
         expect(out.failure?.reason).toContain(
            "events_extract.v reads as DOUBLE where",
         );
         expect(out.failure?.reason).toContain("reseed with a full generation");
      });
   });

   describe("a sub-second watermark", () => {
      const seed: Row[] = [[1, ts("2026-01-01 12:00:00.25"), 1]];
      const origin: Row[] = [
         [1, ts("2026-01-01 12:00:00.25"), 2],
         [2, ts("2026-01-01 12:00:00.5"), 1],
         [3, ts("2026-01-01 14:00:00.75"), 1],
      ];

      it("stored: each bound keeps its fraction of a second", async () => {
         const out = await storedRefresh(wh, {
            shape: TS,
            seed,
            origin,
            runAt: new Date("2026-01-03T00:00:00Z"),
         });
         expect(stepOf(out.step)).toEqual({
            mode: "delta",
            start: "2026-01-01 12:00:00.25",
            end: "2026-01-01 14:00:00.75",
         });
         expect(out.sql).toContain(
            `("w" IS NULL OR ("w" >= TIMESTAMP '2026-01-01 12:00:00.25' AND "w" <= TIMESTAMP '2026-01-01 14:00:00.75'))`,
         );
         expect(out.rows).toEqual(["1:2", "2:1", "3:1"]);
      });

      it("extract: the bound keeps microseconds", async () => {
         const out = await extractRefresh(lake, wh, {
            shape: TS,
            seed,
            origin,
         });
         expect(out.read).toContain(
            `"w" >= TIMESTAMP '2026-01-01 12:00:00.250000'`,
         );
         expect(out.rows).toEqual(["1:2", "2:1", "3:1"]);
      });
   });
});
