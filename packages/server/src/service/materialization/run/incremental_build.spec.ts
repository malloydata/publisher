// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The run-level predicate that decides whether a build touches the delta path at
// all. `incrementalLineage` is read from more than one place — it gates the
// skip-if-unchanged exemption in deriveSelfInstructions AND the dispatch in
// buildOneSource, and the two must never disagree — so it is pinned here rather
// than only through the callers.
import { describe, expect, it } from "bun:test";
import { makeDigest } from "@malloydata/malloy";
import {
   ledgerExtensionKeys,
   incrementalLineage,
   indexCallerLedger,
   ledgerFields,
   planSourceRefresh,
   type IncrementalRunContext,
} from "./incremental_build";
import type { DeltaTarget } from "./incremental_apply";
import { recordedTableKey } from "../domain/physical_table";
import type { IncrementalDeclaration } from "../domain/incremental";

const DIMENSION = { kind: "dimension" as const, malloyType: "date" };

function declaration(
   overrides: Partial<IncrementalDeclaration> = {},
): IncrementalDeclaration {
   return {
      refresh: "incremental",
      incremental: true,
      declaredWatermark: true,
      declaredMergeKey: false,
      watermark: { name: "order_date", ...DIMENSION },
      watermarkOrderable: true,
      mergeKeys: [],
      scopeColumns: [],
      scopeIncomplete: false,
      watermarkInMergeKeys: false,
      strategy: "range_replace",
      malformed: [],
      unknownKeys: [],
      calculateFields: [],
      outputColumns: ["order_date", "revenue"],
      ...overrides,
   } as IncrementalDeclaration;
}

function lineage(
   overrides: {
      declaration?: IncrementalDeclaration | undefined;
      dialect?: string;
   } = {},
) {
   return incrementalLineage({
      declaration:
         "declaration" in overrides ? overrides.declaration : declaration(),
      dialect: overrides.dialect ?? "postgres",
      physicalTableName: "orders_v1",
      connectionName: "wh",
      sourceEntityId: "addr-1",
   });
}

describe("incrementalLineage", () => {
   it("describes the source a delta would advance", () => {
      expect(
         lineage({
            declaration: declaration({
               declaredMergeKey: true,
               mergeKeys: [
                  { name: "order_id", ...DIMENSION, malloyType: "number" },
                  { name: "region", ...DIMENSION, malloyType: "string" },
               ],
               strategy: "merge",
            }),
         }),
      ).toEqual({
         physicalTableName: "orders_v1",
         connectionName: "wh",
         sourceEntityId: "addr-1",
         watermarkName: "order_date",
         watermarkType: "date",
         mergeKeys: ["order_id", "region"],
         scopeColumns: [],
         strategy: "merge",
      });
   });

   it("carries a #(materialize) source's rolling window, for the refresh's delete", () => {
      const window = [
         {
            field: "order_ts",
            op: ">=" as const,
            offset: { sign: -1 as const, amount: 30, unit: "day" as const },
         },
      ];
      expect(
         lineage({ declaration: declaration({ rollingWindow: window }) })
            ?.rollingWindow,
      ).toEqual(window);
      expect(lineage()).not.toHaveProperty("rollingWindow");
   });

   // Every case below means "build this the ordinary way and do not touch the
   // ledger". The first two are the overwhelming majority of sources; the rest
   // are declarations the publish gate rejects, so reaching a build with one
   // means the package predates the gates.
   it("declines a source with no declaration", () => {
      expect(lineage({ declaration: undefined })).toBeUndefined();
   });

   it("declines a source that is not incremental", () => {
      expect(
         lineage({ declaration: declaration({ incremental: false }) }),
      ).toBeUndefined();
   });

   it("declines a dialect off the allowlist", () => {
      expect(lineage({ dialect: "trino" })).toBeUndefined();
   });

   it("declines a target engine whose transactional apply is unproven", () => {
      expect(lineage({ dialect: "mysql" })).toBeUndefined();
   });

   it("declines a watermark that is not a materialized dimension", () => {
      expect(
         lineage({ declaration: declaration({ watermark: undefined }) }),
      ).toBeUndefined();
      expect(
         lineage({
            declaration: declaration({
               watermark: {
                  name: "revenue",
                  kind: "aggregate",
                  malloyType: "number",
               },
            }),
         }),
      ).toBeUndefined();
      expect(
         lineage({
            declaration: declaration({
               watermark: {
                  name: "flag",
                  kind: "dimension",
                  malloyType: "boolean",
               },
               watermarkOrderable: false,
            }),
         }),
      ).toBeUndefined();
   });

   it("declines when a merge key is not a materialized dimension", () => {
      // Partial row identity is worse than none: the merge would match on fewer
      // columns than the author declared and quietly overwrite the wrong rows.
      expect(
         lineage({
            declaration: declaration({
               declaredMergeKey: true,
               mergeKeys: [
                  { name: "region", ...DIMENSION, malloyType: "string" },
                  { name: "revenue", kind: "aggregate", malloyType: "number" },
               ],
               strategy: "merge",
            }),
         }),
      ).toBeUndefined();
   });
});

// The premise behind not restoring the bounded delta for a table an earlier
// `partition=` build laid out: the ledger is keyed by table, and its entry
// records the address the boundary was measured under. That address folded the
// layout in (`-- partitioned by: …`), which no source has any more, so the
// entry can never match: standalone the source seeds, and a caller-supplied
// entry fails the run until it is reseeded.
describe("planSourceRefresh: a boundary measured under a partition= address", () => {
   const SQL = "SELECT d, n FROM orders";
   const lineage = {
      physicalTableName: "daily",
      connectionName: "wh",
      sourceEntityId: makeDigest("conn-digest", SQL),
      watermarkName: "d",
      watermarkType: "date",
      mergeKeys: [] as string[],
      scopeColumns: [] as string[],
      strategy: "range_replace" as const,
   };
   const measured = {
      sourceEntityId: makeDigest("conn-digest", `${SQL}\n-- partitioned by: d`),
      coveredThroughValue: "2026-02-01",
      coveredThroughType: "date",
      watermarkDimension: "d",
      mergeKeyDimensions: [] as string[],
      derivedStrategy: "range_replace" as const,
      physicalTableName: "daily",
      connectionName: "wh",
      addressScheme: "publisher-stored/1",
   };
   const context = (overrides: Partial<IncrementalRunContext> = {}) =>
      ({
         environmentId: "env",
         packageName: "pkg",
         materializationId: "run",
         reseed: false,
         now: new Date("2026-03-01T00:00:00Z"),
         declarations: {},
         boundLedger: new Map([[recordedTableKey(lineage), measured]]),
         ...overrides,
      }) as unknown as IncrementalRunContext;
   const target = {
      dialect: "postgres",
      quotedTablePath: '"public"."daily"',
      logicalTablePath: "public.daily",
   } as unknown as DeltaTarget;

   it("seeds a standalone run, as a changed definition", async () => {
      const step = await planSourceRefresh({
         context: context(),
         lineage,
         target,
         columns: ["d", "n"],
      });
      expect(step).toMatchObject({
         mode: "seed",
         reasonCode: "lineage_changed",
      });
   });

   it("fails a run whose caller supplied that entry, until it is reseeded", async () => {
      const callerLedger = indexCallerLedger([
         {
            sourceEntityId: measured.sourceEntityId,
            coveredThrough: measured.coveredThroughValue,
            coveredThroughType: measured.coveredThroughType,
            watermark: measured.watermarkDimension,
            mergeKeys: [],
            strategy: measured.derivedStrategy,
            physicalTableName: measured.physicalTableName,
            connectionName: measured.connectionName,
            addressScheme: measured.addressScheme,
         } as never,
      ]);
      await expect(
         planSourceRefresh({
            context: context({ callerLedger }),
            lineage,
            target,
            columns: ["d", "n"],
         }),
      ).rejects.toThrow(/measured under a different definition/);
      // Reseeded, it builds.
      expect(
         await planSourceRefresh({
            context: context({ callerLedger }),
            lineage,
            target,
            columns: ["d", "n"],
            reseed: true,
         }),
      ).toMatchObject({ mode: "seed", reasonCode: "forced" });
   });
});

describe("planSourceRefresh: whether a bound merge-key finding is of the build a refresh starts from", () => {
   const lineage = {
      physicalTableName: "daily",
      connectionName: "wh",
      sourceEntityId: "addr",
      watermarkName: "d",
      watermarkType: "date",
      mergeKeys: ["id"],
      scopeColumns: [] as string[],
      strategy: "merge" as const,
   };
   // A boundary under another definition: planned as a seed, which is
   // enough to note what the refresh starts from.
   const recorded = (advancedBy: string) => ({
      sourceEntityId: "other",
      coveredThroughValue: "2026-02-01",
      coveredThroughType: "date",
      watermarkDimension: "d",
      mergeKeyDimensions: ["id"],
      derivedStrategy: "merge" as const,
      physicalTableName: "daily",
      connectionName: "wh",
      extensions: { advancedBy },
   });
   const startsFromBound = async (advancedBy: string) => {
      const context = {
         environmentId: "env",
         packageName: "pkg",
         materializationId: "run",
         reseed: false,
         now: new Date("2026-03-01T00:00:00Z"),
         declarations: {},
         boundLedger: new Map([
            [recordedTableKey(lineage), recorded(advancedBy)],
         ]),
         // The finding's build, from the bound snapshot; boundEntries,
         // merged with a newer store entry, names another build.
         priorMergeKeysNotUnique: new Map([
            ["addr", { finding: { mergeKeys: ["id"] }, advancedBy: "run-1" }],
         ]),
         boundEntries: new Map([["addr", { ledger: { advancedBy: "run-2" } }]]),
      } as unknown as IncrementalRunContext;
      await planSourceRefresh({
         context,
         lineage,
         target: {
            dialect: "postgres",
            quotedTablePath: '"public"."daily"',
            logicalTablePath: "public.daily",
         } as unknown as DeltaTarget,
         columns: ["d", "id"],
      });
      return context.boundIsPriorBuild?.has("addr") ?? false;
   };

   it("notes the source when the recorded boundary is the finding's build, and not when another run advanced it, whatever boundEntries names", async () => {
      expect(await startsFromBound("run-1")).toBe(true);
      expect(await startsFromBound("run-2")).toBe(false);
   });
});

describe("indexCallerLedger and ledgerFields: the entry is opaque to hosts", () => {
   const ENTRY = {
      connectionName: "wh",
      physicalTableName: "orders_v1",
      coveredThrough: "2024-06-20",
      coveredThroughType: "date",
      watermark: "order_date",
      strategy: "range_replace" as const,
      sourceEntityId: "addr",
      addressScheme: "publisher-stored/1",
   };

   it("reads a missing mergeKeys as empty, the same as an empty list", () => {
      const [absent] = [...indexCallerLedger([ENTRY]).values()];
      const [empty] = [
         ...indexCallerLedger([{ ...ENTRY, mergeKeys: [] }]).values(),
      ];
      expect(absent?.mergeKeyDimensions).toEqual([]);
      expect(empty).toEqual(absent);
      expect(absent?.extensions).toBeUndefined();
   });

   it("reads an echoed markRule, and a missing or unknown one as none", () => {
      const read = (entry: Record<string, unknown>) =>
         [...indexCallerLedger([entry as never]).values()][0];
      expect(read({ ...ENTRY, markRule: "zoneless_clock_minus_12h" })).toEqual(
         expect.objectContaining({ markRule: "zoneless_clock_minus_12h" }),
      );
      expect(read(ENTRY)?.markRule).toBeUndefined();
      expect(read({ ...ENTRY, markRule: "unknown" })?.markRule).toBeUndefined();
      // A rule a later release adds is neither trusted nor an extension.
      const later = read({ ...ENTRY, markRule: "a_later_rule" });
      expect(later?.markRule).toBeUndefined();
      expect(later?.extensions).toBeUndefined();
   });

   it("carries keys it does not know as extensions, untouched", () => {
      const parent = { sourceEntityId: "p1", coveredThrough: "2024-06-19" };
      const [boundary] = [
         ...indexCallerLedger([
            { ...ENTRY, mergeKeys: ["id"], parentGeneration: parent, n: 1 },
         ]).values(),
      ];
      expect(boundary?.extensions).toEqual({ parentGeneration: parent, n: 1 });
      // Known fields are read as before.
      expect(boundary?.mergeKeyDimensions).toEqual(["id"]);
      expect(boundary?.coveredThroughValue).toBe("2024-06-20");
   });

   it("reports extensions on the next entry, a known key always winning", () => {
      const lineage = {
         connectionName: "wh",
         physicalTableName: "orders_v1",
         sourceEntityId: "addr",
         watermarkName: "order_date",
         watermarkType: "date",
         mergeKeys: [] as string[],
         scopeColumns: [] as string[],
         strategy: "range_replace" as const,
      };
      const bound = { value: "2024-07-01", malloyType: "date" };
      expect(
         ledgerFields(lineage as never, bound as never, "newest_value", {
            parentGeneration: { g: 2 },
            coveredThrough: "spoofed",
            markRule: "spoofed",
         }),
      ).toEqual({
         ledger: {
            ...ENTRY,
            coveredThrough: "2024-07-01",
            markRule: "newest_value",
            parentGeneration: { g: 2 },
         },
      });
      // Without extensions, the entry is exactly the known fields.
      expect(ledgerFields(lineage as never, bound as never, "unknown")).toEqual(
         {
            ledger: {
               ...ENTRY,
               coveredThrough: "2024-07-01",
               markRule: "unknown",
            },
         },
      );
   });

   describe("ledgerExtensionKeys", () => {
      const lineage = {
         connectionName: "wh",
         physicalTableName: "orders_v1",
         sourceEntityId: "addr",
         watermarkName: "order_date",
         watermarkType: "date",
         mergeKeys: [] as string[],
         scopeColumns: [] as string[],
         strategy: "range_replace" as const,
      };
      const bound = { value: "2024-07-01", malloyType: "date" };
      function refresh(
         ledger: Record<string, unknown>[] | undefined,
         reseed = false,
      ) {
         return {
            context: {
               reseed,
               ...(ledger
                  ? { callerLedger: indexCallerLedger(ledger as never) }
                  : {}),
            } as unknown as IncrementalRunContext,
            lineage: lineage as never,
         };
      }

      describe("the history since the last full rebuild (seededGeneration, advances)", () => {
         const withStep = (step: Record<string, unknown> | undefined) => ({
            context: {
               reseed: false,
               materializationId: "run-now",
               parentSteps: new Map(step ? [["addr", step]] : []),
            } as unknown as IncrementalRunContext,
            lineage: lineage as never,
         });
         /** The build a step started from, generation `g` of the table. */
         const at = (generation: number) => ({
            generation,
            builtAddress: "addr",
         });
         const adv = (from: number, generation: number) => ({
            from,
            generation,
            start: "2024-06-01",
            startType: "date",
         });
         const start = { malloyType: "date", value: "2024-06-20" };

         it("starts over on a full rebuild, at the generation it writes", () => {
            expect(
               ledgerExtensionKeys(
                  withStep(undefined),
                  undefined,
                  "run-now",
                  "full",
                  7,
               ),
            ).toEqual({
               advancedBy: "run-now",
               generation: 7,
               builtGeneration: 7,
               seededGeneration: 7,
               advances: [],
            });
         });

         it("appends a delta to the history it started from", () => {
            const keys = ledgerExtensionKeys(
               withStep({
                  mode: "delta",
                  priorBuild: at(2),
                  start,
                  priorChain: { seededGeneration: 1, advances: [adv(1, 2)] },
               }),
               undefined,
               "run-now",
               "delta",
               5,
            );
            expect(keys).toEqual({
               advancedBy: "run-now",
               generation: 5,
               builtGeneration: 5,
               seededGeneration: 1,
               advances: [
                  adv(1, 2),
                  {
                     from: 2,
                     generation: 5,
                     start: "2024-06-20",
                     startType: "date",
                  },
               ],
            });
         });

         it("keeps the newest eight", () => {
            const advances = Array.from({ length: 8 }, (_, i) =>
               adv(i + 1, i + 2),
            );
            const keys = ledgerExtensionKeys(
               withStep({
                  mode: "delta",
                  priorBuild: at(9),
                  start,
                  priorChain: { seededGeneration: 1, advances },
               }),
               undefined,
               "run-now",
               "delta",
               10,
            ) as { seededGeneration: number; advances: { from: number }[] };
            expect(keys.seededGeneration).toBe(1);
            expect(keys.advances.map((a) => a.from)).toEqual([
               2, 3, 4, 5, 6, 7, 8, 9,
            ]);
         });

         it("anchors a new history at the generation a delta started from when none, or one ending elsewhere, is recorded", () => {
            for (const priorChain of [
               undefined,
               { seededGeneration: 1, advances: [adv(1, 3)] },
            ]) {
               expect(
                  ledgerExtensionKeys(
                     withStep({
                        mode: "delta",
                        priorBuild: at(2),
                        start,
                        ...(priorChain ? { priorChain } : {}),
                     }),
                     undefined,
                     "run-now",
                     "delta",
                     4,
                  ),
               ).toEqual({
                  advancedBy: "run-now",
                  generation: 4,
                  builtGeneration: 4,
                  seededGeneration: 2,
                  advances: [
                     {
                        from: 2,
                        generation: 4,
                        start: "2024-06-20",
                        startType: "date",
                     },
                  ],
               });
            }
         });

         it("records no history for a delta whose start, or whose generations, nothing proves", () => {
            for (const [step, written] of [
               [{ mode: "delta", start }, 4],
               [{ mode: "delta", priorBuild: at(2), start }, undefined],
               [{ mode: "delta", priorBuild: at(4), start }, 4],
               [
                  {
                     mode: "delta",
                     priorBuild: { generation: 2, builtAddress: "other" },
                     start,
                  },
                  4,
               ],
            ] as const) {
               const keys = ledgerExtensionKeys(
                  withStep(step),
                  undefined,
                  "run-now",
                  "delta",
                  written,
               );
               expect(keys?.advances).toBeUndefined();
            }
         });

         it("keeps it through a refresh that applied nothing, and never carries an echoed one", () => {
            const priorChain = {
               seededGeneration: 1,
               advances: [adv(1, 2)],
            };
            expect(
               ledgerExtensionKeys(
                  withStep({ mode: "skip", priorBuild: at(2), priorChain }),
                  undefined,
                  "r2",
                  "none",
                  2,
               ),
            ).toEqual({
               advancedBy: "r2",
               generation: 2,
               builtGeneration: 2,
               ...priorChain,
            });
            // With no advancedBy to write beside them, none of the history:
            // a release before 0.28.0 that deltas over such an entry writes
            // no seededBy, so nothing would show the keys gone stale. The
            // build the boundary describes is still named, for the delta
            // guard (stampAgainstLedger).
            expect(
               ledgerExtensionKeys(
                  withStep({ mode: "skip", priorBuild: at(2), priorChain }),
                  undefined,
                  undefined,
                  "none",
                  2,
               ),
            ).toEqual({ builtGeneration: 2 });
            const echoed = refresh([
               {
                  ...ENTRY,
                  generation: 9,
                  builtGeneration: 9,
                  seededGeneration: 9,
                  advances: [adv(8, 9)],
                  // The run-keyed history a release before generations wrote.
                  seededBy: "forged",
               },
            ]);
            expect(
               ledgerExtensionKeys(
                  echoed,
                  undefined,
                  undefined,
                  undefined,
                  undefined,
               ),
            ).toBeUndefined();
         });
      });

      it("carries the echoed entry's unknown keys for the source's table", () => {
         const r = refresh([{ ...ENTRY, future: "g1" }]);
         expect(
            ledgerExtensionKeys(r, undefined, undefined, undefined, undefined),
         ).toEqual({
            future: "g1",
         });
      });

      it("amends the carried keys with the ones this run computes, never an echoed one", () => {
         const echoed = {
            ...ENTRY,
            future: "g1",
            advancedBy: "old-run",
            parent: { sourceEntityId: "p", advancedBy: "old-run" },
         };
         const r = refresh([echoed]);
         expect(
            ledgerFields(
               lineage as never,
               bound as never,
               "zoneless_clock_minus_12h",
               ledgerExtensionKeys(
                  r,
                  undefined,
                  "this-run",
                  undefined,
                  undefined,
               ),
            ),
         ).toEqual({
            ledger: {
               ...ENTRY,
               coveredThrough: "2024-07-01",
               markRule: "zoneless_clock_minus_12h",
               future: "g1",
               advancedBy: "this-run",
            },
         });
         // A computed key the run has no value for is dropped, not carried.
         expect(
            ledgerExtensionKeys(r, undefined, undefined, undefined, undefined),
         ).toEqual({
            future: "g1",
         });
         // The run's index is untouched, for any other reader.
         expect(
            [...(r.context.callerLedger?.values() ?? [])][0]?.extensions,
         ).toEqual({
            future: "g1",
            advancedBy: "old-run",
            parent: { sourceEntityId: "p", advancedBy: "old-run" },
         });
      });

      it("carries nothing for a source's reseed, a run's reseed, the local store, or another table", () => {
         const echoed = [{ ...ENTRY, future: "g1" }];
         expect(
            ledgerExtensionKeys(
               refresh(echoed),
               true,
               undefined,
               undefined,
               undefined,
            ),
         ).toBeUndefined();
         expect(
            ledgerExtensionKeys(
               refresh(echoed, true),
               undefined,
               undefined,
               undefined,
               undefined,
            ),
         ).toBeUndefined();
         expect(
            ledgerExtensionKeys(
               refresh(undefined),
               undefined,
               undefined,
               undefined,
               undefined,
            ),
         ).toBeUndefined();
         expect(
            ledgerExtensionKeys(
               refresh([{ ...echoed[0], physicalTableName: "other" }]),
               undefined,
               undefined,
               undefined,
               undefined,
            ),
         ).toBeUndefined();
         expect(
            ledgerExtensionKeys(
               undefined,
               undefined,
               undefined,
               undefined,
               undefined,
            ),
         ).toBeUndefined();
      });
   });
});
