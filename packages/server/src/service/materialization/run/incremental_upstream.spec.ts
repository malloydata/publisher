// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ManifestEntry } from "../domain/types";
import type {
   ExtensionParent,
   IncrementalLineage,
   RecordedBoundary,
} from "./incremental_apply";
import {
   boundParentReads,
   coordinateWithParent,
   ledgerParentOf,
   parentCoverage,
} from "./incremental_upstream";

/**
 * An incremental extension table follows its parent's table (extension
 * chains, case 2): it starts no later than the parent's delta, ends no later
 * than the parent's coverage, and deltas only over the build of the parent's
 * table it last read.
 */

const PARENT_ENTRY: ManifestEntry = {
   sourceEntityId: "parent-addr",
   physicalTableName: "parent_t",
   builtAt: "2024-06-01T00:00:10.000Z",
   dataAsOf: "2024-06-01T00:00:00.000Z",
   ledger: {
      connectionName: "wh",
      physicalTableName: "parent_t",
      coveredThrough: "2024-06-01 00:00:00",
      coveredThroughType: "timestamp",
      watermark: "ts",
      strategy: "range_replace",
      sourceEntityId: "parent-addr",
   },
} as ManifestEntry;

const parentOf = (over: Partial<ExtensionParent> = {}): ExtensionParent => ({
   address: "parent-addr",
   name: "events",
   coordinate: "delta",
   parentIncremental: true,
   entry: PARENT_ENTRY,
   builtThisRun: false,
   ...over,
});

const lineageOf = (parent?: ExtensionParent): IncrementalLineage => ({
   physicalTableName: "ext_t",
   connectionName: "wh",
   sourceEntityId: "ext-addr",
   watermarkName: "ts",
   watermarkType: "timestamp",
   mergeKeys: [],
   scopeColumns: [],
   strategy: "range_replace",
   ...(parent ? { parent } : {}),
});

const RECORDED: RecordedBoundary = {
   sourceEntityId: "ext-addr",
   coveredThroughValue: "2024-06-01 00:00:00",
   coveredThroughType: "timestamp",
   watermarkDimension: "ts",
   mergeKeyDimensions: [],
   derivedStrategy: "range_replace",
   physicalTableName: "ext_t",
   connectionName: "wh",
};

/** The read an extension built right after the parent's previous build records. */
const READ_PREVIOUS = {
   sourceEntityId: "parent-addr",
   builtAt: PARENT_ENTRY.builtAt,
   coveredThrough: "2024-06-01 00:00:00",
   coveredThroughType: "timestamp",
};

/** The read of the parent's generation-1 build. */
const READ_G1 = { ...READ_PREVIOUS, generation: 1 };

describe("coordinateWithParent", () => {
   it("follows a parent refreshed by delta from the build it last read", () => {
      const parent = parentOf({ builtThisRun: true });
      expect(
         coordinateWithParent({
            lineage: lineageOf(parent),
            recorded: RECORDED,
            read: READ_G1,
            step: {
               mode: "delta",
               prior: { malloyType: "timestamp", value: "2024-06-01 00:00:00" },
               priorBuild: { generation: 1, builtAddress: "parent-addr" },
               start: { malloyType: "timestamp", value: "2024-05-30 00:00:00" },
            },
         }),
      ).toEqual({
         startAtMost: { malloyType: "timestamp", value: "2024-05-30 00:00:00" },
      });
   });

   it("reseeds over a boundary that matches but no build named (a clock can tie two refreshes)", () => {
      const bounds = coordinateWithParent({
         lineage: lineageOf(parentOf({ builtThisRun: true })),
         recorded: RECORDED,
         read: { ...READ_PREVIOUS, builtAt: undefined },
         step: {
            mode: "delta",
            prior: { malloyType: "timestamp", value: "2024-06-01 00:00:00" },
            start: { malloyType: "timestamp", value: "2024-05-30 00:00:00" },
         },
      });
      expect(bounds?.reseed?.reasonCode).toBe("upstream_generation_skipped");
   });

   it("reseeds an extension that missed a parent build", () => {
      const bounds = coordinateWithParent({
         lineage: lineageOf(parentOf({ builtThisRun: true })),
         recorded: RECORDED,
         // It last read the build before the parent's prior one.
         read: { ...READ_PREVIOUS, coveredThrough: "2024-05-01 00:00:00" },
         step: {
            mode: "delta",
            prior: { malloyType: "timestamp", value: "2024-06-01 00:00:00" },
            start: { malloyType: "timestamp", value: "2024-05-30 00:00:00" },
         },
      });
      expect(bounds?.reseed?.reasonCode).toBe("upstream_generation_skipped");
      expect(bounds?.reseed?.reason).toContain(
         "is not one the parent's table was reached from",
      );
   });

   it("reseeds, saying so, when no record names the build it last read", () => {
      const bounds = coordinateWithParent({
         lineage: lineageOf(parentOf({ builtThisRun: true })),
         recorded: RECORDED,
         read: undefined,
         step: { mode: "skip" },
      });
      expect(bounds?.reseed?.reasonCode).toBe("upstream_generation_skipped");
      expect(bounds?.reseed?.reason).toContain("no record says");
   });

   it("deltas over a parent seeded this run, a fresh build from raw", () => {
      expect(
         coordinateWithParent({
            lineage: lineageOf(parentOf({ builtThisRun: true })),
            recorded: RECORDED,
            read: undefined,
            step: { mode: "seed" },
         }),
      ).toEqual({});
   });

   it("caps a time range at a carried parent's coverage", () => {
      expect(
         coordinateWithParent({
            lineage: lineageOf(parentOf()),
            recorded: RECORDED,
            read: READ_PREVIOUS,
            step: undefined,
         }),
      ).toEqual({
         endAtMost: { malloyType: "timestamp", value: "2024-06-01 00:00:00" },
      });
   });

   it("over a full parent: only the cap, no generation to prove", () => {
      expect(
         coordinateWithParent({
            lineage: lineageOf(
               parentOf({
                  parentIncremental: false,
                  entry: { ...PARENT_ENTRY, ledger: undefined },
               }),
            ),
            recorded: RECORDED,
            read: undefined,
            step: undefined,
         }),
      ).toEqual({
         endAtMost: { malloyType: "timestamp", value: "2024-06-01 00:00:00" },
      });
   });

   it("on different watermarks: reseeds when the parent changed, else follows", () => {
      const parent = parentOf({
         builtThisRun: true,
         coordinate: "reseed_on_parent_change",
      });
      const prior = { malloyType: "timestamp", value: "2024-06-01 00:00:00" };
      const priorBuild = { generation: 1, builtAddress: "parent-addr" };
      const changed = coordinateWithParent({
         lineage: lineageOf(parent),
         recorded: RECORDED,
         read: READ_G1,
         step: { mode: "delta", prior, start: prior, priorBuild },
      });
      expect(changed?.reseed?.reasonCode).toBe("upstream_watermark_differs");
      // The parent skipped: its table is the one the extension last read.
      expect(
         coordinateWithParent({
            lineage: lineageOf(parent),
            recorded: RECORDED,
            read: READ_G1,
            step: { mode: "skip", prior, priorBuild },
         }),
      ).toEqual({});
   });

   it("leaves a source with no parent, or no boundary, alone", () => {
      expect(
         coordinateWithParent({
            lineage: lineageOf(),
            recorded: RECORDED,
            read: undefined,
            step: undefined,
         }),
      ).toBeUndefined();
      expect(
         coordinateWithParent({
            lineage: lineageOf(parentOf({ builtThisRun: true })),
            recorded: null,
            read: undefined,
            step: { mode: "delta" },
         }),
      ).toEqual({});
   });
});

describe("an extension refreshed after its parent's own calls", () => {
   const ts = (value: string) => ({ malloyType: "timestamp", value });
   const adv = (from: number, generation: number, start: string) => ({
      from,
      generation,
      start,
      startType: "timestamp",
   });
   /**
    * The parent as carried at `generation` (3 unless the ledger says
    * otherwise): seeded at 1, then deltas 2 and 3 (a host may skip numbers,
    * so these are only ordered).
    */
   const carried = (
      ledger: Record<string, unknown>,
      generation = 3,
   ): ExtensionParent =>
      parentOf({
         entry: {
            ...PARENT_ENTRY,
            builtAt: "2024-06-03T00:00:10.000Z",
            builtAddress: "parent-addr",
            generation,
            ledger: {
               ...PARENT_ENTRY.ledger!,
               coveredThrough: "2024-06-03 00:00:00",
               ...ledger,
            },
         } as ManifestEntry,
      });
   const CHAIN = {
      generation: 3,
      seededGeneration: 1,
      advances: [
         adv(1, 2, "2024-05-25 00:00:00"),
         adv(2, 3, "2024-05-20 00:00:00"),
      ],
   };
   /** The extension read the parent's generation-1 build. */
   const READ_G1 = {
      sourceEntityId: "parent-addr",
      generation: 1,
      builtAt: PARENT_ENTRY.builtAt,
      coveredThrough: "2024-06-01 00:00:00",
      coveredThroughType: "timestamp",
   };
   const coordinate = (
      parent: ExtensionParent,
      read: Record<string, unknown> | undefined,
      step?: Parameters<typeof coordinateWithParent>[0]["step"],
   ) =>
      coordinateWithParent({
         lineage: lineageOf(parent),
         recorded: RECORDED,
         read: read as never,
         step,
      });

   it("deltas from the lowest start of the parent's deltas since the generation it read", () => {
      expect(coordinate(carried(CHAIN), READ_G1)).toEqual({
         endAtMost: ts("2024-06-03 00:00:00"),
         startAtMost: ts("2024-05-20 00:00:00"),
      });
      // Read generation 2: only 3's delta is after it.
      expect(
         coordinate(carried(CHAIN), { ...READ_G1, generation: 2 })?.startAtMost,
      ).toEqual(ts("2024-05-20 00:00:00"));
   });

   it("deltas over generations a host numbered with gaps", () => {
      const gapped = {
         seededGeneration: 10,
         advances: [
            adv(10, 20, "2024-05-25 00:00:00"),
            adv(20, 35, "2024-05-28 00:00:00"),
         ],
      };
      expect(
         coordinate(carried(gapped, 35), { ...READ_G1, generation: 10 })
            ?.startAtMost,
      ).toEqual(ts("2024-05-25 00:00:00"));
   });

   it("in a run that refreshes the parent again, adds that delta's start", () => {
      const parent = parentOf({ builtThisRun: true });
      const bounds = coordinate(parent, READ_G1, {
         mode: "delta",
         priorBuild: { generation: 3, builtAddress: "parent-addr" },
         prior: ts("2024-06-03 00:00:00"),
         start: ts("2024-05-27 00:00:00"),
         priorChain: { seededGeneration: 1, advances: CHAIN.advances },
      });
      expect(bounds).toEqual({ startAtMost: ts("2024-05-20 00:00:00") });
   });

   it("accepts the build it read by builtAt on the step path, for an entry written before generations (deprecated)", () => {
      const parent = parentOf({ builtThisRun: true });
      const read = {
         sourceEntityId: "parent-addr",
         builtAt: "2024-06-01T00:00:10.000Z",
      };
      expect(
         coordinate(parent, read, {
            mode: "delta",
            prior: ts("2024-06-01 00:00:00"),
            start: ts("2024-05-30 00:00:00"),
            priorBuild: { builtAt: "2024-06-01T00:00:10.000Z" },
         }),
      ).toEqual({ startAtMost: ts("2024-05-30 00:00:00") });
   });

   it("accepts the build it read by its generation at the parent's address, whatever the clocks say", () => {
      const parent = parentOf({ builtThisRun: true });
      const read = {
         sourceEntityId: "parent-addr",
         builtAt: "2024-06-01T00:00:10.000Z",
         generation: 2,
      };
      const step = (priorBuild: Record<string, unknown>) =>
         coordinate(parent, read, {
            mode: "delta",
            prior: ts("2024-06-01 00:00:00"),
            start: ts("2024-05-30 00:00:00"),
            priorBuild,
         });
      // A refresh that applied nothing finished it again: one build.
      expect(
         step({
            generation: 2,
            builtAddress: "parent-addr",
            builtAt: "2024-06-02T00:00:10.000Z",
         }),
      ).toEqual({ startAtMost: ts("2024-05-30 00:00:00") });
      // Another generation, or one counted at another address, is another build.
      for (const other of [
         { generation: 3, builtAddress: "parent-addr" },
         { generation: 2, builtAddress: "elsewhere" },
      ]) {
         expect(
            step({ ...other, builtAt: "2024-06-01T00:00:10.000Z" })?.reseed
               ?.reasonCode,
         ).toBe("upstream_generation_skipped");
      }
   });

   it("accepts a carried parent that is the build it read, by generation", () => {
      expect(
         coordinate(carried(CHAIN, 3), { ...READ_G1, generation: 3 }),
      ).toEqual({ endAtMost: ts("2024-06-03 00:00:00") });
   });

   it("never takes two runs that advanced the parent for one build, whatever generation a host repeated", () => {
      const read = {
         ...READ_G1,
         generation: 3,
         advancedBy: "run-a",
      };
      const parent = carried({ ...CHAIN, advancedBy: "run-b" }, 3);
      expect(coordinate(parent, read)?.endAtMost).toBeUndefined();
      // On the step path, the parent refreshed in this run too.
      const stepped = coordinate(parentOf({ builtThisRun: true }), read, {
         mode: "skip",
         priorBuild: {
            generation: 3,
            builtAddress: "parent-addr",
            ledger: { advancedBy: "run-b" } as never,
         },
         prior: ts("2024-06-03 00:00:00"),
         priorChain: CHAIN,
      });
      expect(stepped?.reseed?.reasonCode).toBe("upstream_generation_skipped");
   });

   it("reseeds when the parent was rebuilt in full since", () => {
      const reseeded = carried({ seededGeneration: 4, advances: [] }, 4);
      expect(coordinate(reseeded, READ_G1)?.reseed?.reasonCode).toBe(
         "upstream_generation_skipped",
      );
   });

   it("reseeds, naming the cap, when more deltas followed than the ledger lists", () => {
      const advances = Array.from({ length: 8 }, (_, i) =>
         adv(i + 2, i + 3, "2024-05-20 00:00:00"),
      );
      const bounds = coordinate(
         carried({ seededGeneration: 1, advances }, 10),
         READ_G1,
      );
      expect(bounds?.reseed?.reasonCode).toBe("upstream_generation_skipped");
      expect(bounds?.reseed?.reason).toContain("more than 8 times");
   });

   it("reseeds when any record is missing, broken or of another type", () => {
      const cases: [Record<string, unknown>, Record<string, unknown>][] = [
         // An entry from before these keys.
         [{}, READ_G1],
         // The run-keyed history a release before generations wrote.
         [
            {
               seededBy: "r1",
               advances: [
                  { from: "r1", advancedBy: "r2", start: "x", startType: "y" },
               ],
            },
            READ_G1,
         ],
         // A read from before generations.
         [CHAIN, { ...READ_G1, generation: undefined }],
         // A read of another address.
         [CHAIN, { ...READ_G1, sourceEntityId: "elsewhere" }],
         // The list does not end at the generation the parent holds.
         [{ ...CHAIN, advances: [CHAIN.advances[0]] }, READ_G1],
         // A start in another watermark type.
         [
            {
               ...CHAIN,
               advances: [
                  CHAIN.advances[0],
                  { ...CHAIN.advances[1], startType: "date" },
               ],
            },
            READ_G1,
         ],
         // A malformed list.
         [{ ...CHAIN, advances: [{ from: 1 }] }, READ_G1],
         // A delta the list skips: 3 does not start from 2.
         [
            {
               ...CHAIN,
               advances: [
                  adv(1, 2, "2024-05-25 00:00:00"),
                  adv(5, 3, "2024-05-20 00:00:00"),
               ],
            },
            READ_G1,
         ],
         // A read that is no build on the chain: the delta after it
         // started from an earlier generation.
         [
            {
               seededGeneration: 1,
               advances: [adv(1, 3, "2024-05-25 00:00:00")],
            },
            { ...READ_G1, generation: 2 },
         ],
         // The generation keys, carried by a release before 0.28.0 that
         // changed the entry since (it writes seededBy): a rollback.
         [{ ...CHAIN, seededBy: "run-27" }, READ_G1],
      ];
      for (const [ledger, read] of cases) {
         expect([
            ledger,
            coordinate(carried(ledger), read)?.reseed?.reasonCode,
         ]).toEqual([ledger, "upstream_generation_skipped"]);
      }
   });
});

describe("parentCoverage", () => {
   it("reads the boundary, else dataAsOf, in the extension's type", () => {
      expect(parentCoverage(PARENT_ENTRY, "date")).toEqual({
         malloyType: "date",
         value: "2024-06-01",
      });
      expect(
         parentCoverage({ ...PARENT_ENTRY, ledger: undefined }, "timestamp"),
      ).toEqual({ malloyType: "timestamp", value: "2024-06-01 00:00:00" });
      expect(parentCoverage(PARENT_ENTRY, "number")).toBeUndefined();
   });
});

describe("the parent a boundary records", () => {
   it("names the parent's build as the run holds it", () => {
      expect(ledgerParentOf(lineageOf(parentOf()))).toEqual(READ_PREVIOUS);
      expect(ledgerParentOf(lineageOf())).toBeUndefined();
   });

   it("names the parent's generation, counted at its address, when its entry names one", () => {
      const parent = parentOf();
      const named = {
         ...parent,
         entry: {
            ...parent.entry!,
            builtAddress: "parent-addr",
            generation: 6,
         },
      };
      expect(ledgerParentOf(lineageOf(named))).toEqual({
         ...READ_PREVIOUS,
         generation: 6,
      });
   });

   it("is read back from a bound entry's ledger, else its builtFrom", () => {
      const reads = boundParentReads([
         [
            "ext-addr",
            {
               ledger: { ...PARENT_ENTRY.ledger!, parent: READ_PREVIOUS },
            },
         ],
         [
            "other",
            {
               builtFrom: [
                  {
                     sourceEntityId: "parent-addr",
                     physicalTableName: "parent_t",
                     builtAt: "b",
                     coveredThrough: "c",
                  },
               ],
            },
         ],
      ]);
      expect(reads.get("ext-addr")).toEqual([READ_PREVIOUS]);
      expect(reads.get("other")).toEqual([
         { sourceEntityId: "parent-addr", builtAt: "b", coveredThrough: "c" },
      ]);
   });
});
