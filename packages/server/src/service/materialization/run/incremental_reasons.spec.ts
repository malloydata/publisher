// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { logger } from "../../../logger";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../../test_helpers/metrics_harness";
import {
   MERGE_KEY_GUARD_MESSAGE,
   MERGE_KEY_NULL_MESSAGE,
   MergeKeyNullError,
   warehouseDeltaTarget,
   type DeltaTarget,
   type SqlRunner,
} from "./incremental_apply";
import {
   applyIncrementalStep,
   boundaryAfterSeed,
   indexDroppedLedger,
   ledgerFields,
   mergeKeyNotUniqueFields,
   planSourceRefresh,
   type IncrementalRunContext,
} from "./incremental_build";
import { recordedTableKey } from "../domain/physical_table";
import { markRule } from "../domain/watermark";

/**
 * The incremental reason codes a refresh falls back on when something it
 * reads or writes fails: a delta that cannot be planned,
 * an unreadable frontier, and a pair delta whose parent-row check fails. Each
 * one rebuilds (or skips) rather than failing the run, and is counted under
 * its own reason.
 */

const NOW = new Date("2024-07-01T00:00:00Z");
const COLUMNS = ["order_date", "region", "revenue"];

const LINEAGE = {
   physicalTableName: "analytics.daily",
   connectionName: "wh",
   sourceEntityId: "sid",
   watermarkName: "order_date",
   watermarkType: "date",
   mergeKeys: [] as string[],
   scopeColumns: [] as string[],
   strategy: "range_replace" as const,
};

const LEDGER = {
   sourceEntityId: "sid",
   coveredThroughValue: "2024-06-01",
   coveredThroughType: "date",
   watermarkDimension: "order_date",
   mergeKeyDimensions: [] as string[],
   derivedStrategy: "range_replace" as const,
   physicalTableName: "analytics.daily",
   connectionName: "wh",
   extensions: { advancedBy: "run-1" },
};

/**
 * Answers the planner's probes: the table's columns, its emptiness, its newest
 * stored watermark, the frontier.
 */
function runner(
   answers: { frontierFails?: boolean; columns?: string[] } = {},
): SqlRunner {
   return async (sql) => {
      if (/information_schema/i.test(sql)) {
         return {
            rows: (answers.columns ?? COLUMNS).map((c) => ({
               column_name: c,
            })),
         };
      }
      if (sql.includes("LIMIT 1")) return { rows: [{ present: 1 }] };
      // The newest stored watermark a date delta starts from.
      if (/ <= (DATE|TIMESTAMP) '/.test(sql)) {
         return { rows: [{ watermark_max: "2024-05-31" }] };
      }
      if (sql.includes("watermark_max")) {
         if (answers.frontierFails) throw new Error("permission denied");
         // A date is read as text (to_char), a number as is.
         return {
            rows: [
               { watermark_max: sql.includes("to_char(") ? "2024-07-01" : 99 },
            ],
         };
      }
      throw new Error(`unexpected probe: ${sql}`);
   };
}

function target(
   lineage: typeof LINEAGE = LINEAGE,
   answers?: Parameters<typeof runner>[0],
): DeltaTarget {
   return warehouseDeltaTarget({
      dialect: "postgres",
      runner: runner(answers),
      quotedTablePath: `"analytics"."daily"`,
      lineage,
      sourceSQL: "SELECT * FROM base",
   });
}

/** A run whose bound manifest records `recorded` for its table, with no echo. */
function context(recorded: object = LEDGER): IncrementalRunContext {
   return {
      environmentId: "env",
      packageName: "pkg",
      materializationId: "run",
      reseed: false,
      now: NOW,
      declarations: {},
      boundLedger: new Map([[recordedTableKey(LINEAGE), recorded]]),
   } as unknown as IncrementalRunContext;
}

describe("incremental refresh fallback reasons", () => {
   let harness: MetricsHarness;
   let warn: sinon.SinonStub;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      warn = sinon.stub(logger, "warn");
   });
   afterEach(async () => {
      warn.restore();
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   const counted = (step: string, reason: string) =>
      harness.collectCounter(
         "publisher_materialization_incremental_step_total",
         { step, reason },
      );

   // D2: no per-process store. A run with no echo reads the bound
   // manifest's boundary; an echo, even empty, is the whole ledger.
   it("plans a delta from the bound manifest's boundary when the caller echoes no ledger, and seeds with no_boundary when it records none", async () => {
      expect(
         await planSourceRefresh({
            context: context(),
            lineage: LINEAGE,
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "delta" });
      expect(
         await planSourceRefresh({
            context: { ...context(), boundLedger: new Map() },
            lineage: LINEAGE,
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
   });

   it("reads an echoed ledger whole: a table it omits seeds even when the bound manifest records a boundary, and one it names plans a delta", async () => {
      const echoing = (entries: [string, object][]) =>
         ({
            ...context(),
            callerLedger: new Map(entries),
         }) as unknown as IncrementalRunContext;
      expect(
         await planSourceRefresh({
            context: echoing([]),
            lineage: LINEAGE,
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
      expect(
         await planSourceRefresh({
            context: echoing([[recordedTableKey(LINEAGE), LEDGER]]),
            lineage: LINEAGE,
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "delta" });
   });

   it("seeds with ledger_entry_malformed when the caller's entry for the table was dropped", async () => {
      const caller = (reseed = false) =>
         ({
            ...context(),
            reseed,
            callerLedger: new Map(),
            malformedCallerLedger: indexDroppedLedger([
               {
                  physicalTableName: "analytics.daily",
                  defect: "'strategy' must be 'merge' or 'range_replace'",
               },
            ]),
         }) as unknown as IncrementalRunContext;
      const step = await planSourceRefresh({
         context: caller(),
         lineage: LINEAGE,
         target: target(),
         columns: COLUMNS,
      });
      expect(step).toMatchObject({
         mode: "seed",
         reasonCode: "ledger_entry_malformed",
      });
      expect(step.mode === "seed" && step.reason).toContain(
         "'strategy' must be",
      );

      // Counted and logged under its own reason, not as no_boundary.
      await applyIncrementalStep({
         context: caller(),
         lineage: LINEAGE,
         step,
         target: target(),
         sourceName: "daily",
      });
      expect(await counted("seed", "ledger_entry_malformed")).toBe(1);
      expect(await counted("seed", "no_boundary")).toBe(0);
      expect(
         warn
            .getCalls()
            .some(
               (c) =>
                  c.args[0] === "Rebuilding an incremental source in full" &&
                  c.args[1]?.reasonCode === "ledger_entry_malformed",
            ),
      ).toBe(true);

      // A reseed ignores the entry, dropped or not.
      expect(
         await planSourceRefresh({
            context: caller(true),
            lineage: LINEAGE,
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "forced" });
      // Another table with no entry is the ordinary first build.
      expect(
         await planSourceRefresh({
            context: caller(),
            lineage: { ...LINEAGE, physicalTableName: "analytics.other" },
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
   });

   it("seeds with lineage_changed, and does not fail the run, when the caller's stale entry was dropped", async () => {
      const caller = {
         ...context(),
         callerLedger: new Map(),
         malformedCallerLedger: indexDroppedLedger([
            {
               physicalTableName: "analytics.daily",
               connectionName: "wh",
               defect: "it was measured under a different definition",
               reasonCode: "lineage_changed",
            },
         ]),
      } as unknown as IncrementalRunContext;
      const step = await planSourceRefresh({
         context: caller,
         lineage: LINEAGE,
         target: target(),
         columns: COLUMNS,
      });
      expect(step).toMatchObject({
         mode: "seed",
         reasonCode: "lineage_changed",
      });
      expect(step.mode === "seed" && step.reason).toContain(
         "was stale (it was measured under a different definition)",
      );
      // The same table on another connection sent no entry: its first build.
      expect(
         await planSourceRefresh({
            context: caller,
            lineage: { ...LINEAGE, connectionName: "other" },
            target: target(),
            columns: COLUMNS,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "no_boundary" });
   });

   it("seeds with table_renamed, and does not fail the run, when the caller's entry named another table of its source", async () => {
      const caller = {
         ...context(),
         callerLedger: new Map(),
         malformedCallerLedger: indexDroppedLedger([
            {
               physicalTableName: "analytics.daily",
               connectionName: "wh",
               defect: "it names a table this run's instructions do not build",
               reasonCode: "table_renamed",
            },
         ]),
      } as unknown as IncrementalRunContext;
      const step = await planSourceRefresh({
         context: caller,
         lineage: LINEAGE,
         target: target(),
         columns: COLUMNS,
      });
      expect(step).toMatchObject({ mode: "seed", reasonCode: "table_renamed" });
   });

   it("seeds with plan_error when the delta cannot be planned", async () => {
      const failing: DeltaTarget = {
         ...target(),
         deltaRows: async () => {
            throw new Error("cannot render the range");
         },
      };
      const step = await planSourceRefresh({
         context: context(),
         lineage: LINEAGE,
         target: failing,
         columns: COLUMNS,
      });
      expect(step).toMatchObject({ mode: "seed", reasonCode: "plan_error" });
      expect(step.mode === "seed" && step.reason).toContain(
         "cannot render the range",
      );
   });

   it("skips with frontier_unreadable when a number watermark's frontier cannot be read", async () => {
      const numeric = {
         ...LINEAGE,
         watermarkName: "seq",
         watermarkType: "number",
      };
      const step = await planSourceRefresh({
         context: context({
            ...LEDGER,
            coveredThroughValue: "10",
            coveredThroughType: "number",
            watermarkDimension: "seq",
         }),
         lineage: numeric,
         target: target(numeric, {
            frontierFails: true,
            columns: ["seq", "region", "revenue"],
         }),
         columns: ["seq", "region", "revenue"],
      });
      expect(step).toMatchObject({
         mode: "skip",
         reasonCode: "frontier_unreadable",
         coveredThrough: { malloyType: "number", value: "10" },
      });

      // Applied, the skip is reported under its reason and keeps the boundary.
      const applied = await applyIncrementalStep({
         context: context(),
         lineage: numeric,
         step,
         target: target(numeric),
         sourceName: "daily",
      });
      expect(applied).toMatchObject({ applied: true, refresh: "none" });
      expect(await counted("skip", "frontier_unreadable")).toBe(1);
   });

   it("fails the build, rebuilding nothing, when a merge's delta holds a NULL key: guarded in its statement, or read first where it is not", async () => {
      const merge = {
         ...LINEAGE,
         mergeKeys: ["id"],
         strategy: "merge",
      } as unknown as typeof LINEAGE;
      const step = {
         mode: "delta",
         start: { malloyType: "date", value: "2024-06-01" },
         end: { malloyType: "date", value: "2024-07-01" },
         coveredThrough: { malloyType: "date", value: "2024-07-01" },
         statements: ["MERGE INTO t USING s ON true"],
      };
      const ran: string[] = [];
      for (const [label, delta, runner] of [
         [
            "guarded",
            step,
            async (sql: string) => {
               ran.push(sql);
               throw new Error(
                  `invalid input syntax for type integer: "${MERGE_KEY_NULL_MESSAGE}"`,
               );
            },
         ],
         [
            "read first",
            { ...step, nullKeyProbe: "SELECT 1 AS null_key" },
            async (sql: string) => {
               ran.push(sql);
               return { rows: [{ null_key: 1 }] };
            },
         ],
      ] as const) {
         ran.length = 0;
         const failed = await applyIncrementalStep({
            context: context(),
            lineage: merge,
            step: delta as never,
            target: { ...target(merge), runner },
            sourceName: "daily",
         }).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect([label, failed instanceof MergeKeyNullError]).toEqual([
            label,
            true,
         ]);
         expect((failed as MergeKeyNullError).code).toBe(
            "incremental_merge_key_null",
         );
         expect((failed as Error).message).toBe(
            'daily\'s merge_key="id" is null in its delta: a merge needs a key that is non-null and unique within each delta, so the delta was not written. Filter the rows with a NULL key out of the source, or merge on a key that is never null',
         );
         if (label === "read first") {
            expect(ran).toEqual(["SELECT 1 AS null_key"]);
         }
      }
      expect(await counted("seed", "merge_key_not_unique")).toBe(0);
   });

   it("rebuilds with merge_key_not_unique when a merge's delta repeats a key, and tells the package", async () => {
      const merge = {
         ...LINEAGE,
         mergeKeys: ["id"],
         strategy: "merge",
      } as unknown as typeof LINEAGE;
      const noted: [string, string][] = [];
      const step = {
         mode: "delta",
         start: { malloyType: "date", value: "2024-06-01" },
         end: { malloyType: "date", value: "2024-07-01" },
         coveredThrough: { malloyType: "date", value: "2024-07-01" },
         statements: ["MERGE INTO t USING s ON true"],
      } as never;
      const withNotes = {
         ...context(),
         noteIncrementalCheck: (
            id: string,
            f: { check: string; outcome: string },
         ) => noted.push([id, `${f.check}:${f.outcome}`]),
      };
      const applied = await applyIncrementalStep({
         context: withNotes,
         lineage: merge,
         step,
         target: {
            ...target(merge),
            runner: async () => {
               throw new Error(
                  `invalid input syntax for type integer: "${MERGE_KEY_GUARD_MESSAGE}"`,
               );
            },
         },
         sourceName: "daily",
      });
      expect(applied).toEqual({ applied: false });
      expect(await counted("seed", "merge_key_not_unique")).toBe(1);
      expect(noted).toEqual([["sid", "merge_key:not_unique"]]);
      const logged = warn
         .getCalls()
         .find(
            (c) =>
               (c.args[1] as { code?: string })?.code ===
               "incremental-merge-key-not-unique",
         );
      expect(logged?.args[1]).toMatchObject({
         sourceName: "daily",
         mergeKeys: ["id"],
      });
      // The source's manifest entry carries what the warning names.
      expect(mergeKeyNotUniqueFields(withNotes, merge)).toEqual({
         mergeKeyNotUnique: { mergeKeys: ["id"] },
      });

      // A delta that commits finds the key unique, which clears the warning.
      await applyIncrementalStep({
         context: withNotes,
         lineage: merge,
         step,
         target: { ...target(merge), runner: async () => ({ rows: [] }) },
         sourceName: "daily",
      });
      expect(noted).toEqual([
         ["sid", "merge_key:not_unique"],
         ["sid", "merge_key:passed"],
         ["sid", "delta_types:passed"],
      ]);
      expect(mergeKeyNotUniqueFields(withNotes, merge)).toEqual({});
   });

   it.each([
      ["repeats a key", [{ repeated: 1 }], false],
      ["holds each key once", [], true],
   ] as const)(
      "records a merge source's boundary after a rebuild only when the table holds each key once: %s",
      async (_label, repeatedRows, unique) => {
         const merge = {
            ...LINEAGE,
            mergeKeys: ["id"],
            scopeColumns: ["org"],
            strategy: "merge",
         } as unknown as typeof LINEAGE;
         const noted: [string, string][] = [];
         const probes: string[] = [];
         const ctx = {
            ...context(),
            noteIncrementalCheck: (
               id: string,
               f: { check: string; outcome: string },
            ) => noted.push([id, `${f.check}:${f.outcome}`]),
         };
         const bound = await boundaryAfterSeed({
            context: ctx,
            lineage: merge,
            quotedTablePath: `"analytics"."daily"`,
            dialect: "postgres",
            runner: async (sql: string) => {
               probes.push(sql);
               if (sql.includes("HAVING COUNT(*) > 1")) {
                  return { rows: [...repeatedRows] };
               }
               return { rows: [{ watermark_max: "2024-06-30" }] };
            },
         });
         expect(probes[0]).toContain(
            'GROUP BY "id", "org" HAVING COUNT(*) > 1',
         );
         expect(noted).toEqual([
            ["sid", unique ? "merge_key:passed" : "merge_key:not_unique"],
         ]);
         expect(bound === undefined).toBe(!unique);
         expect(mergeKeyNotUniqueFields(ctx, merge)).toEqual(
            unique ? {} : { mergeKeyNotUnique: { mergeKeys: ["id"] } },
         );
      },
   );

   it("drops a repeated key from the manifest entry when the rebuild's check that follows cannot run", async () => {
      const merge = {
         ...LINEAGE,
         mergeKeys: ["id"],
         strategy: "merge",
      } as unknown as typeof LINEAGE;
      const noted: string[] = [];
      const ctx = {
         ...context(),
         noteIncrementalCheck: (
            _id: string,
            f: { check: string; outcome: string },
         ) => noted.push(`${f.check}:${f.outcome}`),
      };
      // The delta repeats a key and is rolled back...
      await applyIncrementalStep({
         context: ctx,
         lineage: merge,
         step: {
            mode: "delta",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
            coveredThrough: { malloyType: "date", value: "2024-07-01" },
            statements: ["MERGE INTO t USING s ON true"],
         },
         target: {
            ...target(merge),
            runner: async () => {
               throw new Error(
                  `invalid input syntax for type integer: "${MERGE_KEY_GUARD_MESSAGE}"`,
               );
            },
         },
         sourceName: "daily",
      });
      expect(mergeKeyNotUniqueFields(ctx, merge)).toEqual({
         mergeKeyNotUnique: { mergeKeys: ["id"] },
      });
      // ...then the rebuild's check fails, so whether it repeats is unknown,
      // as the warning, now check-failed, says.
      await boundaryAfterSeed({
         context: ctx,
         lineage: merge,
         quotedTablePath: `"analytics"."daily"`,
         dialect: "postgres",
         runner: async () => {
            throw new Error("warehouse suspended");
         },
      });
      expect(noted).toEqual(["merge_key:not_unique", "merge_key:failed"]);
      expect(mergeKeyNotUniqueFields(ctx, merge)).toEqual({});
   });

   it("carries a bound repeated key onto the entry of a refresh that does not check the key, and clears it once one passes", async () => {
      const merge = {
         ...LINEAGE,
         mergeKeys: ["id"],
         strategy: "merge",
      } as unknown as typeof LINEAGE;
      const prior = new Map([
         ["sid", { finding: { mergeKeys: ["id"] }, advancedBy: "run-1" }],
      ]);
      // Its refresh starts from the build the bound entry describes.
      const ctx = {
         ...context(),
         priorMergeKeysNotUnique: prior,
         boundIsPriorBuild: new Set(["sid"]),
      };
      // A skip checks nothing: the bound finding stands.
      const skipped = await applyIncrementalStep({
         context: ctx,
         lineage: merge,
         step: {
            mode: "skip",
            reasonCode: "no_new_rows",
            reason: "nothing new",
            coveredThrough: { malloyType: "date", value: "2024-07-01" },
         } as never,
         target: target(merge),
         sourceName: "daily",
      });
      expect(skipped.refresh).toBe("none");
      expect(mergeKeyNotUniqueFields(ctx, merge)).toEqual({
         mergeKeyNotUnique: { mergeKeys: ["id"] },
      });
      // A source with no merge key carries none, whatever is bound.
      expect(mergeKeyNotUniqueFields(ctx, LINEAGE)).toEqual({});
      // Nor does a refresh from another build (a newer one a caller's
      // ledger names, whose check may have passed).
      expect(
         mergeKeyNotUniqueFields(
            { ...ctx, boundIsPriorBuild: new Set<string>() },
            merge,
         ),
      ).toEqual({});

      // A delta that commits passes the check, which clears it.
      await applyIncrementalStep({
         context: ctx,
         lineage: merge,
         step: {
            mode: "delta",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
            coveredThrough: { malloyType: "date", value: "2024-07-01" },
            statements: ["MERGE INTO t USING s ON true"],
         } as never,
         target: { ...target(merge), runner: async () => ({ rows: [] }) },
         sourceName: "daily",
      });
      expect(mergeKeyNotUniqueFields(ctx, merge)).toEqual({});
   });

   it("tells the package when the repeated-key check after a rebuild fails, and records no boundary", async () => {
      const merge = {
         ...LINEAGE,
         mergeKeys: ["payload"],
         strategy: "merge",
      } as unknown as typeof LINEAGE;
      const noted: unknown[] = [];
      const bound = await boundaryAfterSeed({
         context: {
            ...context(),
            noteIncrementalCheck: (id: string, f: unknown) =>
               noted.push([id, f]),
         },
         lineage: merge,
         quotedTablePath: `"analytics"."daily"`,
         dialect: "postgres",
         runner: async () => {
            // As Postgres answers a GROUP BY on a json column.
            throw Object.assign(
               new Error(
                  "could not identify an equality operator for type json",
               ),
               { code: "42883" },
            );
         },
      });
      expect(bound).toBeUndefined();
      expect(noted).toEqual([
         ["sid", { check: "merge_key", outcome: "failed", errorCode: "42883" }],
      ]);
   });

   it("tells the package when a delta's column types cannot be read", async () => {
      const noted: unknown[] = [];
      const applied = await applyIncrementalStep({
         context: {
            ...context(),
            noteIncrementalCheck: (id: string, f: unknown) =>
               noted.push([id, f]),
         },
         lineage: LINEAGE,
         step: {
            mode: "seed",
            reasonCode: "shape_mismatch",
            reason: "the delta's column types could not be read",
            failedCheck: { check: "delta_types", errorCode: "42501" },
         },
         target: target(),
         sourceName: "daily",
      });
      expect(applied).toEqual({ applied: false });
      expect(noted).toEqual([
         [
            "sid",
            { check: "delta_types", outcome: "failed", errorCode: "42501" },
         ],
      ]);
   });

   it.each([
      ["finds a repeated key", [{ repeated: 1 }], undefined, "not_unique"],
      ["cannot run", "fails", undefined, "failed"],
      ["finds each key once", [], "2024-07-01", "passed"],
   ] as const)(
      "on Snowflake, whose merge has no key guard, records the boundary after a delta only when the probe %s",
      async (_label, answer, covered, outcome) => {
         const merge = {
            ...LINEAGE,
            mergeKeys: ["id"],
            strategy: "merge",
         } as unknown as typeof LINEAGE;
         const noted: [string, string][] = [];
         const probes: string[] = [];
         const snowflake = warehouseDeltaTarget({
            dialect: "snowflake",
            runner: async (sql) => {
               probes.push(sql);
               if (sql.includes("HAVING COUNT(*) > 1")) {
                  if (answer === "fails")
                     throw new Error("warehouse suspended");
                  return { rows: [...answer] };
               }
               return { rows: [] };
            },
            quotedTablePath: `"ANALYTICS"."DAILY"`,
            lineage: merge,
            sourceSQL: "SELECT * FROM base",
         });
         const applied = await applyIncrementalStep({
            context: {
               ...context(),
               noteIncrementalCheck: (
                  id: string,
                  f: { check: string; outcome: string },
               ) => noted.push([id, `${f.check}:${f.outcome}`]),
            },
            lineage: merge,
            step: {
               mode: "delta",
               start: { malloyType: "date", value: "2024-06-01" },
               end: { malloyType: "date", value: "2024-07-01" },
               coveredThrough: { malloyType: "date", value: "2024-07-01" },
               statements: ["MERGE INTO t USING s ON true"],
            },
            target: { ...snowflake, windowRows: undefined },
            sourceName: "daily",
         });
         // The probe reads only the keys the delta wrote: its range and its
         // NULL watermarks.
         expect(probes.find((q) => q.includes("HAVING"))).toContain(
            `WHERE ("order_date" IS NULL OR ("order_date" >= DATE '2024-06-01' AND "order_date" <= DATE '2024-07-01'))`,
         );
         expect(applied).toMatchObject({ applied: true, refresh: "delta" });
         expect(applied.coveredThrough?.value).toBe(covered);
         expect(noted[0]).toEqual(["sid", `merge_key:${outcome}`]);
      },
   );
});

describe("the rule a recorded mark names", () => {
   const quiet: SqlRunner = async () => ({ rows: [] });
   const skipped = async (recorded: object) => {
      const numeric = {
         ...LINEAGE,
         watermarkName: "seq",
         watermarkType: "number",
      };
      const ledger = {
         ...recorded,
         coveredThroughValue: "10",
         coveredThroughType: "number",
         watermarkDimension: "seq",
      };
      const step = await planSourceRefresh({
         context: context(ledger),
         lineage: numeric,
         target: target(numeric, {
            frontierFails: true,
            columns: ["seq", "region", "revenue"],
         }),
         columns: ["seq", "region", "revenue"],
      });
      return applyIncrementalStep({
         context: context(ledger),
         lineage: numeric,
         step,
         target: target(numeric),
         sourceName: "daily",
      });
   };

   it("records a date mark's rule with the boundary a delta advances to", async () => {
      const applied = await applyIncrementalStep({
         context: context(),
         lineage: LINEAGE,
         step: {
            mode: "delta",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
            coveredThrough: { malloyType: "date", value: "2024-06-30" },
            statements: ["DELETE FROM t", "INSERT INTO t SELECT 1"],
         },
         target: { ...target(), runner: quiet, windowRows: undefined },
         sourceName: "daily",
      });
      expect(applied).toMatchObject({
         refresh: "delta",
         markRule: "zoneless_clock_minus_12h",
      });
   });

   it("records the rule with the boundary a rebuild reads", async () => {
      const bound = await boundaryAfterSeed({
         context: context(),
         lineage: LINEAGE,
         quotedTablePath: `"analytics"."daily"`,
         dialect: "postgres",
         runner: async () => ({ rows: [{ watermark_max: "2024-06-30" }] }),
      });
      const recorded = ledgerFields(
         LINEAGE,
         bound,
         markRule(bound!.malloyType),
      ) as { ledger: { markRule: string } };
      expect(recorded.ledger.markRule).toBe("zoneless_clock_minus_12h");
   });

   it("reports the rule of the boundary a refresh that applies nothing keeps", async () => {
      expect(
         (await skipped({ ...LEDGER, markRule: "newest_value" })).markRule,
      ).toBe("newest_value");
   });

   it("reports a boundary an earlier release recorded as unknown", async () => {
      expect((await skipped(LEDGER)).markRule).toBe("unknown");
   });
});
