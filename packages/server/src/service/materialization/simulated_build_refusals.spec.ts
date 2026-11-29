// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which predicted tables a simulated build takes out because a run would
 * refuse them ({@link withoutRefusedBuilds}), over a hand-made plan: the
 * relations a component spec cannot reach on demand. A `storage=` `#@ persist`
 * stacked on a pair parent in its destination (the run's
 * `buildDownstreamViaParents`) relies on its leaf key check; a drop cascades
 * down the plan's edges; a persisted view's edges only order the run; a
 * database build inlines a `storage=` upstream.
 */

import { describe, expect, it } from "bun:test";
import type { SimulationNote } from "./simulation_facts";
import { withoutRefusedBuilds } from "./simulated_build";

type Fixture = {
   sourceID: string;
   kind: "pair" | "persist" | "view";
   tier: "database" | "storage";
   reads?: string[];
   /** A pair table's recorded leaf check: true passed, false failed. */
   leafPassed?: boolean;
   /** Not predicted (its build did not render). */
   unpredicted?: true;
};

const PAIR = {
   join: "items",
   parentKey: "id",
   childKey: "item_id",
   childSourceID: "items@m",
   parentRowColumn: "__parent_row",
};

/** Run `withoutRefusedBuilds` over `fixtures`, in order: the names kept, and the notes. */
function judge(fixtures: Fixture[]): {
   kept: string[];
   notes: SimulationNote[];
} {
   const tables: Record<string, unknown> = {};
   const addresses: Record<string, string> = {};
   const dependsOn: Record<string, string[]> = {};
   const planned = fixtures.map((f) => {
      addresses[f.sourceID] = `addr_${f.sourceID}`;
      dependsOn[f.sourceID] = f.reads ?? [];
      tables[f.sourceID] = {
         kind: f.kind,
         source: { name: f.sourceID },
         ...(f.kind === "pair" ? { materialize: { pair: PAIR } } : {}),
      };
      return {
         address: `addr_${f.sourceID}`,
         sourceID: f.sourceID,
         source: { name: f.sourceID },
         tier: f.tier,
         ...(f.tier === "storage" ? { destinationName: "lake" } : {}),
      };
   });
   const entries: Record<string, unknown> = {};
   const simulated = new Map<string, unknown>();
   for (const f of fixtures) {
      if (f.unpredicted) continue;
      const keys =
         f.leafPassed === undefined
            ? {}
            : { keys: { "leaf:items.item_id": { unique: f.leafPassed } } };
      entries[`addr_${f.sourceID}`] = {
         sourceName: f.sourceID,
         contract: { v: 1, dialect: "duckdb", columns: [], ...keys },
      };
      simulated.set(`addr_${f.sourceID}`, {});
   }
   const notes: SimulationNote[] = [];
   withoutRefusedBuilds(
      planned as never,
      {
         builds: [{ connectionName: "c", order: [], dependsOn }],
         tables,
         addresses,
      } as never,
      simulated as never,
      entries as never,
      (n) => notes.push(n),
   );
   return {
      kept: fixtures
         .filter((f) => entries[`addr_${f.sourceID}`])
         .map((f) => f.sourceID),
      notes,
   };
}

describe("withoutRefusedBuilds", () => {
   for (const leafPassed of [false, true]) {
      it(
         leafPassed
            ? "keeps a storage= persist stacked on a pair parent whose leaf check passed, and the persist over it"
            : "takes out a storage= persist stacked on a pair parent whose leaf check failed, and the persist over it",
         () => {
            const { kept, notes } = judge([
               { sourceID: "pr", kind: "pair", tier: "storage", leafPassed },
               {
                  sourceID: "q",
                  kind: "persist",
                  tier: "storage",
                  reads: ["pr"],
               },
               {
                  sourceID: "q2",
                  kind: "persist",
                  tier: "storage",
                  reads: ["q"],
               },
            ]);
            expect(kept).toEqual(leafPassed ? ["pr", "q", "q2"] : ["pr"]);
            expect(notes).toEqual(
               leafPassed
                  ? []
                  : [
                       {
                          step: "pair_leaf",
                          sourceName: "q",
                          code: "schema_incompatible",
                          upstreamName: "pr",
                       },
                       {
                          step: "upstream_not_built",
                          sourceName: "q2",
                          code: "chained_upstream_missing",
                          upstreamName: "q",
                       },
                    ],
            );
         },
      );
   }

   it("takes out a database persist over one whose build did not render", () => {
      const { kept, notes } = judge([
         {
            sourceID: "a",
            kind: "persist",
            tier: "database",
            unpredicted: true,
         },
         { sourceID: "b", kind: "persist", tier: "database", reads: ["a"] },
      ]);
      expect(kept).toEqual([]);
      expect(notes.map((n) => [n.step, n.sourceName])).toEqual([
         ["upstream_not_built", "b"],
      ]);
   });

   it("keeps a persisted view whose edge only orders it after a table taken out", () => {
      const { kept } = judge([
         {
            sourceID: "a",
            kind: "persist",
            tier: "database",
            unpredicted: true,
         },
         { sourceID: "v", kind: "view", tier: "database", reads: ["a"] },
      ]);
      expect(kept).toEqual(["v"]);
   });

   it("keeps a database persist over a storage= upstream, which its warehouse SQL inlines", () => {
      const { kept } = judge([
         { sourceID: "s", kind: "persist", tier: "storage", unpredicted: true },
         { sourceID: "d", kind: "persist", tier: "database", reads: ["s"] },
      ]);
      expect(kept).toEqual(["d"]);
   });
});
