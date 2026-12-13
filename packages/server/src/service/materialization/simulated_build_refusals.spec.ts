// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which predicted tables a simulated build takes out because a run would
 * refuse them ({@link withoutRefusedBuilds}), over a hand-made plan: the
 * relations a component spec cannot reach on demand. A view compiled over a
 * pair table, with its join put back, relies on the pair's leaf key check; a
 * drop cascades down the plan's edges; a persisted view's edges only order
 * the run; an edge whose table the build does not read (a join only a read
 * applies) refuses nothing. Whether
 * a build reads an edge's table is the plan's render (`buildReadsTable`),
 * which a hand-made plan cannot make, so each fixture says it.
 */

import { describe, expect, it } from "bun:test";
import type { SimulationNote } from "./simulation_facts";
import { withoutRefusedBuilds } from "./simulated_build";

type Fixture = {
   sourceID: string;
   kind: "pair" | "persist" | "view";
   reads?: string[];
   /** Of `reads`, the edges its build does not read the table of (a join only a read applies). */
   unread?: string[];
   /** A pair table's recorded leaf check: true passed, false failed. */
   leafPassed?: boolean;
   /** A view compiled over the pair table it reads (`overStoredBase`), relying on its leaf check. */
   overPair?: true;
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
         ...(f.overPair
            ? {
                 overStoredBase: {
                    rerootedSourceID: f.reads?.[0],
                    pairLeafKeys: ["leaf:items.item_id"],
                 },
              }
            : {}),
      };
      return {
         address: `addr_${f.sourceID}`,
         sourceID: f.sourceID,
         source: { name: f.sourceID },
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
      (sourceID, upstreamID) =>
         !(
            fixtures.find((f) => f.sourceID === sourceID)?.unread ?? []
         ).includes(upstreamID),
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
            ? "keeps a view over a pair table whose leaf check passed, and the persist over it"
            : "takes out a view over a pair table whose leaf check failed, and the persist over it",
         () => {
            const { kept, notes } = judge([
               { sourceID: "pr", kind: "pair", leafPassed },
               {
                  sourceID: "q",
                  kind: "view",
                  reads: ["pr"],
                  overPair: true,
               },
               {
                  sourceID: "q2",
                  kind: "persist",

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

            unpredicted: true,
         },
         { sourceID: "b", kind: "persist", reads: ["a"] },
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

            unpredicted: true,
         },
         { sourceID: "v", kind: "view", reads: ["a"] },
      ]);
      expect(kept).toEqual(["v"]);
   });

   it("keeps a persist whose only edge to a table taken out is a join its build does not read", () => {
      const { kept, notes } = judge([
         {
            sourceID: "a",
            kind: "persist",

            unpredicted: true,
         },
         {
            sourceID: "b",
            kind: "persist",

            reads: ["a"],
            unread: ["a"],
         },
      ]);
      expect(kept).toEqual(["b"]);
      expect(notes).toEqual([]);
   });

   it("keeps a persist that reads a pair table whose leaf check failed: only a build compiled over the pair relies on it", () => {
      const { kept } = judge([
         { sourceID: "pr", kind: "pair", leafPassed: false },
         { sourceID: "q", kind: "persist", reads: ["pr"] },
      ]);
      expect(kept).toEqual(["pr", "q"]);
   });

   it("takes out each side of a diamond over a table taken out, and the table over both, once", () => {
      const { kept, notes } = judge([
         { sourceID: "pr", kind: "pair", leafPassed: false },
         { sourceID: "l", kind: "view", reads: ["pr"], overPair: true },
         { sourceID: "r", kind: "view", reads: ["pr"], overPair: true },
         { sourceID: "j", kind: "persist", reads: ["l", "r"] },
         { sourceID: "x", kind: "persist" },
      ]);
      expect(kept).toEqual(["pr", "x"]);
      expect(notes.map((n) => [n.step, n.sourceName, n.upstreamName])).toEqual([
         ["pair_leaf", "l", "pr"],
         ["pair_leaf", "r", "pr"],
         ["upstream_not_built", "j", "l"],
      ]);
   });

   it("keeps the table over a diamond when only one side's edge is read and that side is kept", () => {
      const { kept } = judge([
         {
            sourceID: "a",
            kind: "persist",

            unpredicted: true,
         },
         { sourceID: "l", kind: "persist", reads: ["a"] },
         {
            sourceID: "r",
            kind: "persist",

            reads: ["a"],
            unread: ["a"],
         },
         {
            sourceID: "j",
            kind: "persist",

            reads: ["l", "r"],
            unread: ["l"],
         },
      ]);
      expect(kept).toEqual(["r", "j"]);
   });
});
