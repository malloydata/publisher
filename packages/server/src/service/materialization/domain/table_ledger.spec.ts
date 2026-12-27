// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   dropVerdict,
   droppedGenerationSnapshots,
   generationKept,
   isExtractGeneration,
   isIngestedTable,
   isTransientGuard,
   keptReasonOf,
   type RenameFacts,
   type RenameGuard,
   renameVerdict,
   supersededGenerations,
   type LineRun,
} from "./table_ledger";
import { WRITES_KEY, writeRecordsIn } from "./serving_line";
import type { ManifestEntry } from "./types";

/** Every fact in the direction that lets the old table go. */
const DROPPABLE: RenameFacts = {
   replacementCommitted: true,
   replacementServed: true,
   builtByPackage: true,
   servedThere: false,
   servedByLeaf: false,
   referencedElsewhere: false,
   claimedByActiveRun: false,
   publisherNamed: true,
};

describe("renameVerdict", () => {
   it("drops a replaced table only when every fact lets it go", () => {
      expect(renameVerdict(DROPPABLE)).toBeUndefined();
   });

   const rows: [Partial<RenameFacts>, RenameGuard][] = [
      [{ replacementCommitted: false }, "replacement_not_committed"],
      [{ replacementServed: false }, "not_serving_replacement"],
      [{ builtByPackage: false }, "not_in_package_records"],
      [{ servedThere: true, servedByLeaf: true }, "still_served"],
      [{ servedByLeaf: true }, "may_be_served"],
      [{ referencedElsewhere: true }, "still_referenced"],
      [{ claimedByActiveRun: true }, "still_referenced"],
      [{ publisherNamed: false }, "author_name"],
   ];
   for (const [facts, guard] of rows) {
      it(`keeps it: ${guard} (${Object.keys(facts).join(", ")})`, () => {
         expect(renameVerdict({ ...DROPPABLE, ...facts })).toBe(guard);
      });
   }

   it("asks the rules in order: the first that keeps names the guard", () => {
      const keepAll: RenameFacts = {
         replacementCommitted: false,
         replacementServed: false,
         builtByPackage: false,
         servedThere: true,
         servedByLeaf: true,
         referencedElsewhere: true,
         claimedByActiveRun: true,
         publisherNamed: false,
      };
      const order: RenameGuard[] = [];
      let facts = keepAll;
      const lift: (keyof RenameFacts)[][] = [
         ["replacementCommitted"],
         ["replacementServed"],
         ["builtByPackage"],
         ["servedThere"],
         ["servedByLeaf"],
         ["referencedElsewhere", "claimedByActiveRun"],
         ["publisherNamed"],
      ];
      for (const keys of lift) {
         order.push(renameVerdict(facts)!);
         facts = {
            ...facts,
            ...Object.fromEntries(keys.map((k) => [k, DROPPABLE[k]])),
         };
      }
      expect(order).toEqual([
         "replacement_not_committed",
         "not_serving_replacement",
         "not_in_package_records",
         "still_served",
         "may_be_served",
         "still_referenced",
         "author_name",
      ]);
      expect(renameVerdict(facts)).toBeUndefined();
   });

   it("retries only the guards a later run may find passing, and lists only two", () => {
      const guards: RenameGuard[] = [
         "replacement_not_committed",
         "not_serving_replacement",
         "not_in_package_records",
         "still_served",
         "may_be_served",
         "still_referenced",
         "author_name",
      ];
      expect(
         Object.fromEntries(
            guards.map((g) => [g, [isTransientGuard(g), keptReasonOf(g)]]),
         ),
      ).toEqual({
         replacement_not_committed: [true, undefined],
         not_serving_replacement: [true, undefined],
         not_in_package_records: [false, undefined],
         still_served: [false, undefined],
         may_be_served: [false, "may_be_served"],
         still_referenced: [true, undefined],
         author_name: [false, "author_name"],
      });
   });
});

describe("dropVerdict", () => {
   it("keeps a table a committed run names there, then one it names anywhere", () => {
      expect(
         dropVerdict({ referencedThere: true, referencedByLeaf: true }),
      ).toBe("still_referenced");
      expect(
         dropVerdict({ referencedThere: false, referencedByLeaf: true }),
      ).toBe("may_be_served");
      expect(
         dropVerdict({ referencedThere: false, referencedByLeaf: false }),
      ).toBe("drop");
   });
});

describe("isIngestedTable", () => {
   it("is one by any dlt value but null, on an entry or a recorded write", () => {
      const entry = (dlt: unknown) => ({ dlt }) as unknown as ManifestEntry;
      const [write] = writeRecordsIn({
         [WRITES_KEY]: [
            {
               sourceEntityId: "a",
               physicalTableName: "shop.orders",
               connectionName: "lake",
               dlt: {},
            },
         ],
      });
      expect(isIngestedTable(write)).toBe(true);
      expect(isIngestedTable(entry({ digest: "sha256:0" }))).toBe(true);
      expect(isIngestedTable(entry("unreadable"))).toBe(true);
      expect(isIngestedTable(entry(null))).toBe(false);
      expect(isIngestedTable(entry(undefined))).toBe(false);
   });
});

describe("an extract's generations", () => {
   const generation = (
      address: string,
      snapshot: number,
      destination = "lake",
   ): ManifestEntry =>
      ({
         sourceEntityId: address,
         physicalTableName: `${address}__g1`,
         connectionName: "wh",
         destination,
         generation: 1,
         extract: {
            target: `m.${address}`,
            address,
            snapshot,
         },
      }) as ManifestEntry;

   it("is one by its entry's extract, or by a recorded target's name", () => {
      expect(isExtractGeneration(generation("t__x0123456789abcdef", 3))).toBe(
         true,
      );
      expect(
         isExtractGeneration({
            sourceEntityId: "a",
            physicalTableName: "t__x0123456789abcdef__g1",
            connectionName: "wh",
         } as ManifestEntry),
      ).toBe(true);
      expect(
         isExtractGeneration({
            sourceEntityId: "a",
            physicalTableName: "t__x0123456789abcdef",
            connectionName: "wh",
         } as ManifestEntry),
      ).toBe(false);
   });

   it("is kept by every reclaim but the two that decide generations", () => {
      expect(generationKept({ decidesGenerations: false })).toBe(true);
      expect(generationKept({ decidesGenerations: true })).toBe(false);
   });

   it("expires the dropped generations' snapshots by destination, but those another run names", () => {
      const { byDestination, keep } = droppedGenerationSnapshots(
         [
            generation("a__x0000000000000001", 4),
            generation("b__x0000000000000002", 5, "other"),
            generation("c__x0000000000000003", 6),
         ],
         [[generation("c__x0000000000000003", 6)]],
      );
      expect([...byDestination]).toEqual([
         ["lake", [4, 6]],
         ["other", [5]],
      ]);
      expect([...keep]).toEqual([6]);
   });
});

describe("supersededGenerations", () => {
   const A = "orders__x0123456789abcdef";
   /** Generation `g` of `address`, full on its own table, or on `base`'s. */
   const gen = (g: number, base?: number, address = A): ManifestEntry =>
      ({
         sourceEntityId: address,
         physicalTableName: `${address}__g${base ?? g}`,
         destination: "lake",
         generation: g,
         extract: {
            target: "m.orders",
            address,
            snapshot: 100 + g,
            ...(base !== undefined ? { base: { generation: base } } : {}),
         },
      }) as ManifestEntry;
   /** Run i commits at i hours and names `entries`. */
   const line = (...entries: ManifestEntry[][]): LineRun[] =>
      entries.map((e, i) => ({
         id: String(i + 1),
         committedAt: (i + 1) * 3_600_000,
         entries: e,
      }));
   const tables = (out: ManifestEntry[][]) =>
      out.map((t) => t.map((e) => e.generation));
   const LATER = 100 * 3_600_000;

   it("gives back all but the bound generation and the previous one after N full builds", () => {
      const runs = line(...[1, 2, 3, 4, 5, 6].map((g) => [gen(g)]));
      expect(tables(supersededGenerations(runs, "6", LATER))).toEqual([
         [1],
         [2],
         [3],
         [4],
      ]);
   });

   it("keeps a table any kept generation lives on", () => {
      // g3 full; g4, g5 incremental on it; g6 full: previous is g5, on g3's table.
      const runs = line(
         [gen(1)],
         [gen(2)],
         [gen(3)],
         [gen(4, 3)],
         [gen(5, 3)],
         [gen(6)],
      );
      expect(tables(supersededGenerations(runs, "6", LATER))).toEqual([
         [1],
         [2],
      ]);
   });

   it("gives back a table with every generation on it once all are superseded", () => {
      const runs = line([gen(1)], [gen(2, 1)], [gen(3)], [gen(4)]);
      expect(tables(supersededGenerations(runs, "4", LATER))).toEqual([[1, 2]]);
   });

   it("decides a long history in one pass: 20,000 full builds", () => {
      const n = 20_000;
      const runs = line(...Array.from({ length: n }, (_, i) => [gen(i + 1)]));
      const started = performance.now();
      const out = supersededGenerations(runs, String(n), n * 3_600_000);
      // Quadratic in the generations, this took minutes; linear, well under
      // a second.
      expect(performance.now() - started).toBeLessThan(3_000);
      expect(out.length).toBe(n - 2);
   });

   it("keeps a generation superseded less than the grace ago", () => {
      const runs = line([gen(1)], [gen(2)], [gen(3)], [gen(4)]);
      // g2 was superseded at 3h, g1 at 2h.
      expect(tables(supersededGenerations(runs, "4", 2 * 3_600_000))).toEqual([
         [1],
      ]);
      expect(tables(supersededGenerations(runs, "4", 3_600_000))).toEqual([]);
   });

   it("keeps the newest generation of an extract the newest run no longer names", () => {
      const B = "events__x00000000000000ff";
      const runs = line(
         [gen(1), gen(1, undefined, B)],
         [gen(2), gen(2, undefined, B)],
         [gen(3), gen(3, undefined, B)],
         [gen(4)],
      );
      expect(
         supersededGenerations(runs, "4", LATER).map((t) =>
            t.map((e) => e.physicalTableName),
         ),
      ).toEqual([[`${A}__g1`], [`${B}__g1`], [`${A}__g2`], [`${B}__g2`]]);
   });

   it("keeps a generation with no number, and gives back nothing for an unknown newest run", () => {
      const odd = {
         ...gen(1),
         generation: undefined,
         extract: { ...gen(1).extract! },
      } as ManifestEntry;
      const runs = line([odd], [gen(2)], [gen(3)], [gen(4)]);
      expect(tables(supersededGenerations(runs, "4", LATER))).toEqual([[2]]);
      expect(supersededGenerations(runs, "9", LATER)).toEqual([]);
   });
});
