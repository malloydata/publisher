// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored tables a simulated `storage=` build stacks on
 * ({@link stackedOnContracts}), whose contracts the simulated contract then
 * holds its upstream types to (`gateExactThrough`), as a run's capture does
 * with the tables it read: each stacked shape a run builds over stored
 * tables in its destination, over a hand-made plan. Whether a build reads an
 * edge's table is the plan's render, which a hand-made plan cannot make, so
 * each fixture says it.
 */

import { describe, expect, it } from "bun:test";
import { stackedOnContracts, upstreamRelationOf } from "./simulated_build";

/** A parent contract: `amount` stored not gate-exact. */
const PARENT_CONTRACT = {
   v: 1,
   dialect: "duckdb",
   columns: [
      { name: "region", nativeType: "VARCHAR", gateExact: true },
      { name: "amount", nativeType: "FLOAT", gateExact: false },
   ],
};

interface Table {
   sourceID: string;
   tier: "database" | "storage";
   destinationName?: string;
   plan: Record<string, unknown>;
   reads?: string[];
   /** Not simulated: no entry, so no contract. */
   unsimulated?: true;
}

/** The contracts `child` stacks on, by column name and gate exactness. */
function stackedOn(
   tables: Table[],
   child: string,
   reads: (sourceID: string, upstreamID: string) => boolean = () => true,
) {
   const planned = tables.map((t) => ({
      address: `addr_${t.sourceID}`,
      sourceID: t.sourceID,
      source: { name: t.sourceID },
      tier: t.tier,
      ...(t.tier === "storage"
         ? { destinationName: t.destinationName ?? "lake" }
         : {}),
   }));
   const runPlan = {
      builds: [
         {
            connectionName: "c",
            order: [],
            dependsOn: Object.fromEntries(
               tables.map((t) => [t.sourceID, t.reads ?? []]),
            ),
         },
      ],
      tables: Object.fromEntries(
         tables.map((t) => [
            t.sourceID,
            { source: { name: t.sourceID }, ...t.plan },
         ]),
      ),
      addresses: Object.fromEntries(
         tables.map((t) => [t.sourceID, `addr_${t.sourceID}`]),
      ),
   };
   const entries = Object.fromEntries(
      tables
         .filter((t) => !t.unsimulated)
         .map((t) => [`addr_${t.sourceID}`, { contract: PARENT_CONTRACT }]),
   );
   const relation = upstreamRelationOf(
      planned as never,
      runPlan as never,
      reads,
   );
   const target = planned.find((p) => p.sourceID === child)!;
   return stackedOnContracts(target as never, relation, entries as never)?.map(
      (c) =>
         c === undefined
            ? undefined
            : Object.fromEntries(
                 c.columns.map((col) => [col.name, col.gateExact]),
              ),
   );
}

const PARENT: Table = {
   sourceID: "parent",
   tier: "storage",
   plan: { kind: "persist" },
};
const RECORDED = [{ region: true, amount: false }];

describe("the tables a simulated storage= build stacks on", () => {
   it("is a build compiled over its stored upstreams in its destination (storedInDestination)", () => {
      expect(
         stackedOn(
            [
               PARENT,
               {
                  sourceID: "child",
                  tier: "storage",
                  plan: {
                     kind: "persist",
                     storedInDestination: {
                        upstreams: [{ sourceID: "parent" }],
                     },
                  },
               },
            ],
            "child",
         ),
      ).toEqual(RECORDED);
   });

   it("is a view built over its stored base (overStoredBase)", () => {
      expect(
         stackedOn(
            [
               PARENT,
               {
                  sourceID: "child",
                  tier: "storage",
                  plan: {
                     kind: "view",
                     overStoredBase: { upstreamSourceIDs: ["parent"] },
                  },
               },
            ],
            "child",
         ),
      ).toEqual(RECORDED);
   });

   it("is a rollup grouped over its base's stored table (storedBase)", () => {
      for (const storedBase of [
         { baseSourceID: "parent" },
         // The base's table is another source's (a base served through it).
         { baseSourceID: "a_base", tableSourceID: "parent" },
      ]) {
         expect(
            stackedOn(
               [
                  PARENT,
                  {
                     sourceID: "child",
                     tier: "storage",
                     plan: { kind: "rollup", storedBase, rollup: {} },
                  },
               ],
               "child",
            ),
         ).toEqual(RECORDED);
      }
   });

   it("is an extension built over its parent's table (buildsOver)", () => {
      expect(
         stackedOn(
            [
               PARENT,
               {
                  sourceID: "child",
                  tier: "storage",
                  plan: {
                     kind: "persist",
                     materialize: {
                        buildsOver: { sourceID: "parent", mode: {} },
                     },
                  },
               },
            ],
            "child",
         ),
      ).toEqual(RECORDED);
   });

   it("is a #@ persist source over its stored edges whose tables its build reads", () => {
      const tables: Table[] = [
         PARENT,
         {
            sourceID: "child",
            tier: "storage",
            plan: { kind: "persist" },
            reads: ["parent"],
         },
      ];
      expect(stackedOn(tables, "child")).toEqual(RECORDED);
      // A join only a read applies: its build never reads the table.
      expect(stackedOn(tables, "child", () => false)).toBeUndefined();
   });

   it("leaves out an upstream in another destination or at the database tier", () => {
      for (const parent of [
         { ...PARENT, destinationName: "other" },
         { ...PARENT, tier: "database" as const },
      ]) {
         expect(
            stackedOn(
               [
                  parent,
                  {
                     sourceID: "child",
                     tier: "storage",
                     plan: {
                        kind: "persist",
                        storedInDestination: {
                           upstreams: [{ sourceID: "parent" }],
                        },
                     },
                  },
               ],
               "child",
            ),
         ).toBeUndefined();
      }
   });

   it("stacks a database build on nothing", () => {
      expect(
         stackedOn(
            [
               PARENT,
               {
                  sourceID: "child",
                  tier: "database",
                  plan: {
                     kind: "view",
                     overStoredBase: { upstreamSourceIDs: ["parent"] },
                  },
               },
            ],
            "child",
         ),
      ).toBeUndefined();
   });

   it("holds an upstream that was not simulated to no contract", () => {
      expect(
         stackedOn(
            [
               { ...PARENT, unsimulated: true },
               {
                  sourceID: "child",
                  tier: "storage",
                  plan: {
                     kind: "persist",
                     storedInDestination: {
                        upstreams: [{ sourceID: "parent" }],
                     },
                  },
               },
            ],
            "child",
         ),
      ).toEqual([undefined]);
   });
});
