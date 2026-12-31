// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where an incremental source's recorded boundary comes from, now that there
 * is no per-process ledger (delta planner D2): a host's echoed ledger, read
 * whole, else the `ledger` on a manifest entry the package's runs committed.
 * Two invariants make reading it off a manifest safe for a standalone server,
 * and each has a spec here:
 *
 * 1. The boundary is read through supersession (domain/serving_line.ts,
 *    `newestIncrementalEntries`), never straight off a version's own
 *    manifest: two `scope: package` versions with different SQL share one
 *    table, and a version's own boundary still matches its own lineage after
 *    the other rebuilt the table.
 * 2. Every full rebuild stays staging + swap: an old boundary stays in force
 *    through a rebuild, so the served name must hold the old table or the new
 *    full one at every step, never a partial one.
 *
 * And the host path keeps its contract: a null bound `ledger` with a valid
 * echo deltas, and an echo without `markRule` or the extension keys (as a
 * host that drops them sends it) plans correctly or rebuilds, never deltas on
 * a guess.
 */

import { describe, expect, it } from "bun:test";
import type { Connection, PersistSource } from "@malloydata/malloy";
import { CAPABILITIES } from "../domain/dialect";
import type { LedgerEntry, ManifestEntry } from "../domain/types";
import {
   newestIncrementalEntries,
   rebuiltSince,
   SUPERSEDED_TABLES_KEY,
   WRITES_KEY,
} from "../domain/serving_line";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { TablePath } from "../../core/quoting";
import { fakeContractReads } from "../../../test_helpers/contract_fixture";
import { DatabaseTier, swapIntoPlace } from "./database_build_strategy";
import { backupNameOf, stagingNameOf } from "./build_table_names";
import type { DatabaseBuildRequest } from "./tier";
import {
   warehouseDeltaTarget,
   type ExtensionParent,
   type IncrementalLineage,
   type SqlRunner,
} from "./incremental_apply";
import {
   indexBoundLedger,
   indexCallerLedger,
   planSourceRefresh,
   type IncrementalRunContext,
} from "./incremental_build";

// Rebuilds over fake connections, which answer no catalog query.
fakeContractReads();

const NOW = new Date("2024-07-01T00:00:00Z");
const COLUMNS = ["order_date", "region", "revenue"];

const lineageOf = (
   sourceEntityId: string,
   parent?: ExtensionParent,
): IncrementalLineage => ({
   physicalTableName: "analytics.daily",
   connectionName: "wh",
   sourceEntityId,
   watermarkName: "order_date",
   watermarkType: "date",
   mergeKeys: [],
   scopeColumns: [],
   strategy: "range_replace",
   ...(parent ? { parent } : {}),
});

/** The `ledger` a committed entry of `sourceEntityId` records. */
const ledgerOf = (
   sourceEntityId: string,
   coveredThrough = "2024-06-01",
): LedgerEntry => ({
   connectionName: "wh",
   physicalTableName: "analytics.daily",
   coveredThrough,
   coveredThroughType: "date",
   markRule: "zoneless_clock_minus_12h",
   watermark: "order_date",
   strategy: "range_replace",
   sourceEntityId,
});

let committed = 0;
/** A run of the package's unversioned slot, with one entry for the table. */
function run(
   sourceEntityId: string,
   options: {
      status?: Materialization["status"];
      coveredThrough?: string;
      metadata?: Record<string, unknown>;
      /** The generation its build wrote, at `sourceEntityId`. */
      generation?: number;
   } = {},
): Materialization {
   const at = new Date(Date.UTC(2024, 5, 1, 0, 0, committed++));
   const entry = {
      sourceEntityId,
      physicalTableName: "analytics.daily",
      connectionName: "wh",
      builtAt: at.toISOString(),
      ...(options.generation !== undefined
         ? { builtAddress: sourceEntityId, generation: options.generation }
         : {}),
      ledger: ledgerOf(sourceEntityId, options.coveredThrough),
   } as ManifestEntry;
   return {
      id: `run-${committed}`,
      version: null,
      status: options.status ?? "MANIFEST_FILE_READY",
      createdAt: at,
      completedAt: at,
      metadata: options.metadata ?? null,
      manifest: { entries: { [sourceEntityId]: entry } },
   } as unknown as Materialization;
}

/** Answers the planner's probes for a date table that holds rows to 2024-05-31. */
function runner(starts: string[] = []): SqlRunner {
   return async (sql) => {
      if (/information_schema/i.test(sql)) {
         return { rows: COLUMNS.map((c) => ({ column_name: c })) };
      }
      if (sql.includes("LIMIT 1")) return { rows: [{ present: 1 }] };
      const atOrBelow = / <= DATE '([^']+)'/.exec(sql)?.[1];
      if (atOrBelow !== undefined && sql.includes("watermark_max")) {
         starts.push(atOrBelow);
         return { rows: [{ watermark_max: atOrBelow }] };
      }
      if (sql.includes("watermark_max")) {
         return { rows: [{ watermark_max: "2024-07-01" }] };
      }
      throw new Error(`unexpected probe: ${sql}`);
   };
}

function plan(
   context: Partial<IncrementalRunContext>,
   lineage: IncrementalLineage,
   starts?: string[],
) {
   return planSourceRefresh({
      context: {
         environmentId: "env",
         packageName: "pkg",
         materializationId: "this-run",
         reseed: false,
         now: NOW,
         declarations: {},
         parentSteps: new Map(),
         ...context,
      } as IncrementalRunContext,
      lineage,
      target: warehouseDeltaTarget({
         dialect: "postgres",
         runner: runner(starts),
         quotedTablePath: `"analytics"."daily"`,
         lineage,
         sourceSQL: "SELECT * FROM base",
      }),
      columns: COLUMNS,
   });
}

/** A standalone run's boundaries, read as the run service reads them. */
const boundFrom = (runs: Materialization[]) =>
   indexBoundLedger(Object.values(newestIncrementalEntries(runs, {})));

describe("a standalone run reads its boundary through supersession", () => {
   it("deltas from its own newest committed entry", async () => {
      expect(
         await plan({ boundLedger: boundFrom([run("v1")]) }, lineageOf("v1")),
      ).toMatchObject({ mode: "delta" });
   });

   it("rebuilds in full, never deltas, once another version rebuilt the shared table with different SQL", async () => {
      // V1 then V2, two `scope: package` versions whose sources differ, each
      // building analytics.daily. V1's own entry still matches V1's lineage;
      // only the newer record of the table stops a delta onto V2's rows.
      const runs = [run("v1"), run("v2")];
      const step = await plan(
         { boundLedger: boundFrom(runs) },
         lineageOf("v1"),
      );
      expect(step.mode).toBe("seed");
      // And V2 deltas from its own.
      expect(
         await plan({ boundLedger: boundFrom(runs) }, lineageOf("v2")),
      ).toMatchObject({ mode: "delta" });
   });

   it("rebuilds in full when a run marked the table superseded before it rebuilt it, even if that run never committed", async () => {
      const v1 = run("v1", {
         metadata: { [SUPERSEDED_TABLES_KEY]: ["analytics.daily"] },
      });
      const v2 = run("v2", { status: "FAILED" });
      expect(
         await plan({ boundLedger: boundFrom([v1, v2]) }, lineageOf("v1")),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
   });

   it("starts from the boundary the newest COMMITTED manifest records: a run that failed after its delta leaves it lagging, so the next delta re-reads", async () => {
      const runs = [
         run("v1", { coveredThrough: "2024-06-01" }),
         // Its delta committed to the table, then the run failed: its
         // manifest, and so its boundary, never took force.
         run("v1", { coveredThrough: "2024-06-20", status: "FAILED" }),
      ];
      const starts: string[] = [];
      expect(
         await plan({ boundLedger: boundFrom(runs) }, lineageOf("v1"), starts),
      ).toMatchObject({ mode: "delta" });
      expect(starts).toEqual(["2024-06-01"]);
   });
});

describe("a rebuild that swapped in and never committed", () => {
   /** A run, of `status`, that recorded a full rebuild of the table. */
   const reseededBy = (
      status: Materialization["status"],
      record: { address: string; generation?: number },
   ) => {
      const at = new Date(Date.UTC(2024, 5, 1, 0, 0, committed++));
      return {
         id: `reseed-${committed}`,
         version: null,
         status,
         createdAt: at,
         completedAt: at,
         metadata: {
            [WRITES_KEY]: [
               {
                  sourceEntityId: record.address,
                  physicalTableName: "ANALYTICS.daily",
                  connectionName: "wh",
                  ...(record.generation !== undefined
                     ? { generation: record.generation }
                     : {}),
                  rebuilt: true,
               },
            ],
         },
         manifest: null,
      } as unknown as Materialization;
   };

   it("leaves no boundary of an earlier generation in force, so the source seeds", async () => {
      const v1 = run("v1", { generation: 1 });
      const killed = reseededBy("FAILED", { address: "v1", generation: 2 });
      expect(
         await plan({ boundLedger: boundFrom([v1, killed]) }, lineageOf("v1")),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
   });

   it("leaves a boundary of a later generation in force", async () => {
      const killed = reseededBy("FAILED", { address: "v1", generation: 1 });
      expect(
         await plan(
            { boundLedger: boundFrom([killed, run("v1", { generation: 2 })]) },
            lineageOf("v1"),
         ),
      ).toMatchObject({ mode: "delta" });
   });

   it("compares generations, never the clocks the runs were recorded at", () => {
      const rebuilt = rebuiltSince([
         reseededBy("FAILED", { address: "v1", generation: 3 }),
      ]);
      const entry = (generation: number) => ({
         physicalTableName: "daily",
         address: "v1",
         generation,
         // Built long after the record, by every clock.
         builtAt: "2999-01-01T00:00:00.000Z",
      });
      expect(rebuilt(entry(2))).toBe(true);
      expect(rebuilt(entry(3))).toBe(false);
      expect(rebuilt(entry(4))).toBe(false);
   });

   it("takes a rebuild of the table at another address as since the boundary's build, until a rebuild at its own address follows", () => {
      const other = reseededBy("FAILED", { address: "v2", generation: 1 });
      const entry = {
         physicalTableName: "analytics.daily",
         address: "v1",
         generation: 5,
      };
      expect(rebuiltSince([other])(entry)).toBe(true);
      const own = reseededBy("MANIFEST_FILE_READY", {
         address: "v1",
         generation: 6,
      });
      expect(rebuiltSince([other, own])({ ...entry, generation: 6 })).toBe(
         false,
      );
      // Its own rebuild settles only what it wrote.
      expect(rebuiltSince([other, own])(entry)).toBe(true);
   });

   it("is read by table identity", () => {
      const rebuilt = rebuiltSince([
         reseededBy("CANCELLED", { address: "v1", generation: 2 }),
      ]);
      const entry = (physicalTableName: string) => ({
         physicalTableName,
         address: "v1",
         generation: 1,
      });
      expect(rebuilt(entry("analytics.daily"))).toBe(true);
      expect(rebuilt(entry("other"))).toBe(false);
   });

   it("reads a rebuild an earlier release recorded as it did then, by when it was recorded", () => {
      const at = new Date(Date.UTC(2024, 5, 1));
      const legacy = {
         id: "legacy",
         version: null,
         status: "CANCELLED",
         createdAt: at,
         completedAt: at,
         metadata: {
            reseededTables: [
               { table: "ANALYTICS.daily", at: at.toISOString() },
            ],
         },
         manifest: null,
      } as unknown as Materialization;
      const rebuilt = rebuiltSince([legacy]);
      const entry = (builtAt?: string) => ({
         physicalTableName: "daily",
         address: "v1",
         generation: 1,
         ...(builtAt ? { builtAt } : {}),
      });
      expect(rebuilt(entry("2024-05-31T00:00:00.000Z"))).toBe(true);
      expect(rebuilt(entry("2024-06-02T00:00:00.000Z"))).toBe(false);
      expect(rebuilt(entry())).toBe(true);
   });
});

describe("a host's run keeps its echoed ledger", () => {
   it("deltas from a valid echo when the bound manifest's ledger is null", async () => {
      // As Credible writes it: `ledger: null` on the bound entry.
      const boundLedger = indexBoundLedger([{ ledger: null } as never]);
      expect(boundLedger.size).toBe(0);
      expect(
         await plan(
            {
               boundLedger,
               callerLedger: indexCallerLedger([ledgerOf("v1")]),
            },
            lineageOf("v1"),
         ),
      ).toMatchObject({ mode: "delta" });
   });

   it("deltas from an echo that carries no markRule and no extension keys", async () => {
      const { markRule: _dropped, ...bare } = ledgerOf("v1");
      expect(
         await plan(
            { callerLedger: indexCallerLedger([bare as LedgerEntry]) },
            lineageOf("v1"),
         ),
      ).toMatchObject({ mode: "delta" });
   });

   it("rebuilds an extension in full when its echo carries no record of the parent build it read", async () => {
      const parent: ExtensionParent = {
         address: "parent-addr",
         name: "events",
         coordinate: "delta",
         parentIncremental: true,
         entry: {
            sourceEntityId: "parent-addr",
            physicalTableName: "analytics.events",
            ledger: { ...ledgerOf("parent-addr"), advancedBy: "p-run" },
         } as ManifestEntry,
         builtThisRun: true,
      };
      const { markRule: _dropped, ...bare } = ledgerOf("ext");
      const step = await plan(
         {
            callerLedger: indexCallerLedger([bare as LedgerEntry]),
            parentSteps: new Map([
               [
                  "parent-addr",
                  {
                     mode: "delta",
                     prior: { malloyType: "date", value: "2024-06-01" },
                     start: { malloyType: "date", value: "2024-05-30" },
                  },
               ],
            ]),
         },
         lineageOf("ext", parent),
      );
      expect(step).toMatchObject({
         mode: "seed",
         reasonCode: "upstream_generation_skipped",
      });
   });
});

describe("every full rebuild stays staging + swap, on every database tier", () => {
   const PHYSICAL = "analytics.daily";
   const SOURCE_ID = "00000000-0000-0000-0000-000000000001";

   /**
    * The statements a full rebuild sends, the connection failing the
    * `failAt`-th (never, when undefined), as `dialect` renders them.
    */
   async function rebuild(dialect: string, failAt?: number): Promise<string[]> {
      const statements: string[] = [];
      const connection = {
         dialectName: dialect,
         runSQL: async (sql: string) => {
            statements.push(sql);
            if (statements.length === failAt) throw new Error("crash (test)");
            return { rows: [] };
         },
      } as unknown as Connection;
      const request = {
         persistSource: {
            name: "daily",
            connectionName: "wh",
            dialectName: dialect,
         } as unknown as PersistSource,
         instruction: {
            sourceEntityId: SOURCE_ID,
            physicalTableName: PHYSICAL,
         },
         connection,
         manifest: { update: () => {} },
         buildSQL: "SELECT 1 AS one",
         runOptions: {},
         upstreamReuse: {},
      } as unknown as DatabaseBuildRequest;
      await (
         new DatabaseTier() as unknown as {
            buildInFull(r: DatabaseBuildRequest): Promise<unknown>;
         }
      )
         .buildInFull(request)
         // Past the swap, its reads of the new table fail on the fake.
         .catch(() => undefined);
      return statements;
   }

   /** The swap's own statements, as swapIntoPlace sends them. */
   async function swapStatements(dialect: string): Promise<string[]> {
      const sent: string[] = [];
      await swapIntoPlace({
         connection: {
            dialectName: dialect,
            runSQL: async (sql: string) => {
               sent.push(sql);
               return { rows: [] };
            },
         } as never,
         runOptions: {},
         dialect,
         physicalTableName: PHYSICAL,
         stagingTableName: stagingNameOf(PHYSICAL, SOURCE_ID),
         backupTableName: backupNameOf(PHYSICAL, SOURCE_ID),
         connectionName: "wh",
      }).catch(() => undefined);
      return sent;
   }

   for (const dialect of Object.keys(CAPABILITIES)) {
      it(`${dialect}: writes nothing under the served name before the swap, so a crash at any earlier step leaves the old table serving`, async () => {
         const served = TablePath.renderManifest(PHYSICAL, dialect);
         const full = await rebuild(dialect);
         const swapAt = full.findIndex((s) => s.includes(served));
         expect(swapAt).toBeGreaterThan(0);
         // The first statement naming the served table is the swap's own.
         const swap = await swapStatements(dialect);
         expect(swap.find((s) => s.includes(served))).toBe(full[swapAt]);
         // A crash at each step before it never reaches the served name.
         for (let step = 1; step <= swapAt; step++) {
            const sent = await rebuild(dialect, step);
            expect(sent.slice(0, step).some((s) => s.includes(served))).toBe(
               false,
            );
         }
      });
   }
});

describe("the record a refresh compares the live upstream types with", () => {
   const live = [["wh", "table", "public.base", [["amt", "int4"]]]];
   /** The step for a table whose ledger entry and bound entry record `own` and `bound`. */
   const stepWith = (record: {
      own?: unknown;
      bound?: unknown;
      boundAdvancedBy?: string;
      read?: () => Promise<unknown[]>;
   }) => {
      const ledger = {
         ...ledgerOf("v1"),
         advancedBy: "run-1",
         ...(record.own !== undefined ? { upstreamTypes: record.own } : {}),
      } as LedgerEntry;
      return planSourceRefresh({
         context: {
            environmentId: "env",
            packageName: "pkg",
            materializationId: "this-run",
            reseed: false,
            now: NOW,
            declarations: {},
            parentSteps: new Map(),
            callerLedger: indexCallerLedger([ledger]),
            boundEntries: new Map([
               [
                  "v1",
                  {
                     ledger: {
                        ...ledger,
                        advancedBy: record.boundAdvancedBy ?? "run-1",
                     },
                     // What the fake below answers for it.
                     upstreamSchemas: record.bound as never,
                  },
               ],
            ]),
            upstreamTypes: {
               live: record.read ?? (async () => live),
               ofEntry: (_id, schemas) => schemas as never,
            },
         },
         lineage: lineageOf("v1"),
         target: warehouseDeltaTarget({
            dialect: "postgres",
            runner: runner(),
            quotedTablePath: `"analytics"."daily"`,
            lineage: lineageOf("v1"),
            sourceSQL: "SELECT * FROM base",
         }),
         columns: COLUMNS,
         sourceID: "daily@m",
      });
   };
   const other = [["wh", "table", "public.base", [["amt", "numeric"]]]];

   it("is the ledger entry's own, before the bound entry's", async () => {
      expect(await stepWith({ own: live, bound: other })).toMatchObject({
         mode: "delta",
      });
      expect(await stepWith({ own: other, bound: live })).toMatchObject({
         mode: "seed",
         reasonCode: "upstream_types_changed",
      });
   });

   it("is the bound entry's only while that entry is the build the boundary names", async () => {
      expect(await stepWith({ bound: live })).toMatchObject({ mode: "delta" });
      expect(
         await stepWith({ bound: live, boundAdvancedBy: "run-0" }),
      ).toMatchObject({
         mode: "seed",
         reasonCode: "upstream_types_unrecorded",
      });
   });

   it("absent, or not a list, is one full rebuild, never an unchecked delta", async () => {
      expect(await stepWith({})).toMatchObject({
         mode: "seed",
         reasonCode: "upstream_types_unrecorded",
      });
      expect(await stepWith({ own: "int4" })).toMatchObject({
         mode: "seed",
         reasonCode: "upstream_types_unrecorded",
      });
   });

   it("fails the refresh when the live types cannot be read", async () => {
      await expect(
         stepWith({
            own: live,
            read: () => Promise.reject(new Error("catalog down")),
         }),
      ).rejects.toThrow("catalog down");
   });
});
