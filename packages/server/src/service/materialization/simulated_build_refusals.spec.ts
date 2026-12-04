// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which predicted tables a simulated build takes out because a run would
 * refuse them ({@link withoutRefusedBuilds}), over a hand-made plan: the
 * relations a component spec cannot reach on demand. A `storage=` `#@ persist`
 * stacked on a pair parent in its destination (the run's
 * `buildDownstreamViaParents`) relies on its leaf key check; a drop cascades
 * down the plan's edges; a persisted view's edges only order the run; a
 * database build inlines a `storage=` upstream; an edge whose table the
 * build does not read (a join only a read applies) refuses nothing. Whether
 * a build reads an edge's table is the plan's render (`buildReadsTable`),
 * which a hand-made plan cannot make, so each fixture says it.
 */

import { describe, expect, it } from "bun:test";
import type { SimulationNote } from "./simulation_facts";
import { destinationFact, withoutRefusedBuilds } from "./simulated_build";

type Fixture = {
   sourceID: string;
   kind: "pair" | "persist" | "view";
   tier: "database" | "storage";
   reads?: string[];
   /** Of `reads`, the edges its build does not read the table of (a join only a read applies). */
   unread?: string[];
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

   it("keeps a persist whose only edge to a table taken out is a join its build does not read", () => {
      const { kept, notes } = judge([
         {
            sourceID: "a",
            kind: "persist",
            tier: "database",
            unpredicted: true,
         },
         {
            sourceID: "b",
            kind: "persist",
            tier: "database",
            reads: ["a"],
            unread: ["a"],
         },
      ]);
      expect(kept).toEqual(["b"]);
      expect(notes).toEqual([]);
   });

   it("keeps a storage= persist stacked beside a pair table whose leaf check failed, when its build does not read it", () => {
      const { kept } = judge([
         { sourceID: "pr", kind: "pair", tier: "storage", leafPassed: false },
         {
            sourceID: "q",
            kind: "persist",
            tier: "storage",
            reads: ["pr"],
            unread: ["pr"],
         },
      ]);
      expect(kept).toEqual(["pr", "q"]);
   });

   it("takes out each side of a diamond over a table taken out, and the table over both, once", () => {
      const { kept, notes } = judge([
         { sourceID: "pr", kind: "pair", tier: "storage", leafPassed: false },
         { sourceID: "l", kind: "persist", tier: "storage", reads: ["pr"] },
         { sourceID: "r", kind: "persist", tier: "storage", reads: ["pr"] },
         { sourceID: "j", kind: "persist", tier: "storage", reads: ["l", "r"] },
         { sourceID: "x", kind: "persist", tier: "storage" },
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
            tier: "database",
            unpredicted: true,
         },
         { sourceID: "l", kind: "persist", tier: "database", reads: ["a"] },
         {
            sourceID: "r",
            kind: "persist",
            tier: "database",
            reads: ["a"],
            unread: ["a"],
         },
         {
            sourceID: "j",
            kind: "persist",
            tier: "database",
            reads: ["l", "r"],
            unread: ["l"],
         },
      ]);
      expect(kept).toEqual(["r", "j"]);
   });
});

describe("a table whose destination cannot hold it locally", () => {
   it("on a proxy planned as the host, names the host's destination as not knowable here", () => {
      for (const absence of ["not_declared", "proxy"] as const) {
         const fact = destinationFact("host_lake", absence, true);
         expect(fact.basis).toBe("not_knowable_locally");
         expect(fact.value).toContain("it is the host's");
      }
      // A declared proxy compiles against the host's dialect, so it routes;
      // an undeclared name has nothing to compile against, so it is live.
      expect(destinationFact("host_lake", "proxy", true).value).toContain(
         "its queries route to this table, and their rows are read live",
      );
      expect(
         destinationFact("host_lake", "not_declared", true).value,
      ).toContain("its queries are reported answered live");
      expect(
         destinationFact("host_lake", "not_declared", true).value,
      ).toContain(
         'storage destination "host_lake" is not declared on this server',
      );
   });

   it("on a connection of this server, an undeclared destination is a configuration error, with the fix", () => {
      const fact = destinationFact("lakee", "not_declared", false);
      expect(fact.basis).toBe("exact");
      expect(fact.value).toContain(
         'storage destination "lakee" is not declared on this server',
      );
      expect(fact.value).toContain(
         'Configure a storage destination named "lakee" on the environment, or fix the name.',
      );
      expect(fact.value).not.toContain("host's");
   });

   it("a declared proxy destination is never called undeclared", () => {
      for (const proxied of [true, false]) {
         const fact = destinationFact("host_lake", "proxy", proxied);
         expect(fact.value).toContain(
            'storage destination "host_lake" is a proxy to another server\'s destination',
         );
         expect(fact.value).not.toContain("not declared");
      }
      expect(destinationFact("host_lake", "proxy", false).basis).toBe("exact");
   });

   it("a destination whose catalog is not created yet routes against its dialect", () => {
      const fact = destinationFact("lake", "catalog_missing", false);
      expect(fact.basis).toBe("not_knowable_locally");
      expect(fact.value).toContain(
         'no catalog of storage destination "lake" exists locally yet',
      );
      expect(fact.value).toContain(
         "its queries route to this table, and their rows are read live",
      );
   });
});
