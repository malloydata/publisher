// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rendering a recorded reach into `BuildPlan.indexes` against the plan in
 * force, as a re-derivation after a connection edit leaves it: the
 * fail-closed rules for a source the plan no longer plans.
 */
import { describe, expect, it } from "bun:test";
import type { IndexUpstreamsEntry } from "../domain/index_upstreams";
import type { BuildPlan } from "../domain/types";
import { indexReaches, renderIndexes } from "./index_upstreams";
import { testFileURL, testSourceID } from "../../../test_helpers/test_file_url";

const A = testSourceID("a", "p", "m.malloy");
const B = testSourceID("b", "p", "m.malloy");
const R = testSourceID("a__rollup", "p", "m.malloy.preaggregate.malloy");

function plan(over: Partial<BuildPlan> = {}): BuildPlan {
   return { graphs: [], sources: {}, refusedSources: {}, ...over };
}

function planned(
   ids: Record<string, string>,
): NonNullable<BuildPlan["sources"]> {
   return Object.fromEntries(
      Object.entries(ids).map(([sourceID, sourceEntityId]) => [
         sourceID,
         {
            name: sourceID.split("@")[0],
            sourceID,
            connectionName: "duckdb",
            sourceEntityId,
            sql: "select 1",
            columns: [],
         },
      ]),
   ) as NonNullable<BuildPlan["sources"]>;
}

function entry(reach: IndexUpstreamsEntry["reach"]): IndexUpstreamsEntry {
   return {
      dimension: {
         modelPath: "m.malloy",
         sourceName: "x",
         fieldName: "f",
         sqlHash: "h",
         requiredFilterDimensions: ["k"],
      },
      reach,
   };
}

const bound = (sourceID: string, connectionName = "duckdb") => ({
   sourceID,
   connectionName,
});

const inputs = {
   resolvedConnections: new Set(["duckdb"]),
   rollupBases: {} as Record<string, string | null>,
};

function render(e: IndexUpstreamsEntry, p: BuildPlan, i = inputs) {
   return renderIndexes([e], p, i).indexes[0].readsSourceEntityIds;
}

describe("renderIndexes", () => {
   it("renders each bound source's address in the plan in force, so a re-derived plan lists the moved ids", () => {
      const e = entry({ bound: [bound(A)], reachable: [A] });
      expect(render(e, plan({ sources: planned({ [A]: "old" }) }))).toEqual([
         "old",
      ]);
      // A connection edit re-derived the plan: same sourceID, new address.
      expect(render(e, plan({ sources: planned({ [A]: "new" }) }))).toEqual([
         "new",
      ]);
   });

   it("carries the dimension's identity and the indexEntityId inputs", () => {
      const [wire] = renderIndexes(
         [entry({ bound: [], reachable: [] })],
         plan(),
         inputs,
      ).indexes;
      expect(wire).toEqual({
         modelPath: "m.malloy",
         sourceName: "x",
         fieldName: "f",
         sqlHash: "h",
         requiredFilterDimensions: ["k"],
         readsSourceEntityIds: [],
      });
   });

   it("drops a bound source the plan now refuses: it has no table", () => {
      const e = entry({ bound: [bound(A), bound(B)], reachable: [A, B] });
      expect(
         render(
            e,
            plan({
               sources: planned({ [B]: "b1" }),
               refusedSources: {
                  [A]: { reason: "x" } as never,
               },
            }),
         ),
      ).toEqual(["b1"]);
   });

   it("drops a bound source the plan skipped, its connection unresolved", () => {
      const e = entry({ bound: [bound(A, "gone")], reachable: [A] });
      expect(
         render(
            e,
            plan({ omittedSources: [{ sourceID: A, reason: "unkeyable" }] }),
         ),
      ).toEqual([]);
   });

   it("is null for a bound source the plan omits (unaddressable, a failed projection)", () => {
      const e = entry({ bound: [bound(A)], reachable: [A] });
      expect(
         render(
            e,
            plan({ omittedSources: [{ sourceID: A, reason: "unkeyable" }] }),
         ),
      ).toBeNull();
   });

   it("is null for a bound source that is simply gone", () => {
      expect(
         render(entry({ bound: [bound(A)], reachable: [A] }), plan()),
      ).toBeNull();
   });

   it("is null for a reachable source the plan omits, or one declared in an omitted file", () => {
      expect(
         render(
            entry({ bound: [], reachable: [A] }),
            plan({
               omittedSources: [{ sourceID: A, reason: "projection_failed" }],
            }),
         ),
      ).toBeNull();
      expect(
         render(
            entry({ bound: [], reachable: [A] }),
            plan({
               omittedFiles: [
                  { file: testFileURL("p", "m.malloy"), reason: "x" },
               ],
            }),
         ),
      ).toBeNull();
   });

   it("lists a reachable planned source (a #(materialize) or storage= table) and every rollup over the reach", () => {
      const e = entry({
         bound: [],
         reachable: [A, testSourceID("plain", "p", "m.malloy")],
      });
      expect(
         render(e, plan({ sources: planned({ [A]: "a1", [R]: "r1" }) }), {
            ...inputs,
            rollupBases: { [R]: A },
         }),
      ).toEqual(["a1", "r1"]);
      // A rollup over a base off the reach is not listed.
      expect(
         render(e, plan({ sources: planned({ [R]: "r1" }) }), {
            ...inputs,
            rollupBases: { [R]: B },
         }),
      ).toEqual([]);
      // One whose base the compiler did not name is, to be safe.
      expect(
         render(e, plan({ sources: planned({ [R]: "r1" }) }), {
            ...inputs,
            rollupBases: { [R]: null },
         }),
      ).toEqual(["r1"]);
   });

   it("is null for an unknown reach, and sorts the entries by model, source and field", () => {
      const out = renderIndexes(
         [
            {
               ...entry({ unknown: "composite" }),
               dimension: {
                  ...entry({ unknown: "composite" }).dimension,
                  fieldName: "z",
               },
            },
            entry({ bound: [], reachable: [] }),
         ],
         plan(),
         inputs,
      );
      expect(out.indexes.map((e) => e.fieldName)).toEqual(["f", "z"]);
      expect(out.indexes[1].readsSourceEntityIds).toBeNull();
      expect(out.unknown).toEqual(["composite"]);
   });
});

describe("indexReaches", () => {
   it("is unknown for a source its model does not hold, and for a fingerprint that recorded none", () => {
      const dimension = {
         modelPath: "m.malloy",
         sourceName: "missing",
         fieldName: "f",
         sqlHash: "h",
         requiredFilterDimensions: [],
      };
      const reaches = indexReaches(
         [
            { ...dimension, recorded: { buildIds: [] } },
            { ...dimension, recorded: { unknown: "threw" } },
         ],
         {
            modelDefOf: () => ({ contents: {} }) as never,
            plan: null,
            compilerKeys: {},
            connectionDigests: {},
            declaredSource: () => undefined,
         },
      );
      expect(reaches.map((r) => r.reach)).toEqual([
         { unknown: "unresolved_root" },
         { unknown: "threw" },
      ]);
   });

   it("follows each reached source into the file that declares it, and is unknown when that file does not declare it", () => {
      const root = {
         type: "table",
         name: "x",
         sourceID: testSourceID("x", "p", "top.malloy"),
         extends: B,
         fields: [],
      };
      const base = {
         type: "table",
         name: "b",
         sourceID: B,
         extends: A,
         fields: [],
      };
      const dimension = {
         modelPath: "top.malloy",
         sourceName: "x",
         fieldName: "f",
         sqlHash: "h",
         requiredFilterDimensions: [],
         recorded: { buildIds: [] },
      };
      const inputs = (declared: Record<string, object>) => ({
         modelDefOf: () => ({ contents: { x: root } }) as never,
         plan: null,
         compilerKeys: {},
         connectionDigests: {},
         declaredSource: (id: string) =>
            declared[id]
               ? { struct: declared[id], modelDef: { contents: {} } as never }
               : undefined,
      });
      const [found] = indexReaches(
         [dimension],
         inputs({
            [root.sourceID]: root,
            [B]: base,
            [A]: { type: "table", name: "a", sourceID: A, fields: [] },
         }),
      );
      // `a` is reached only through `b`'s own declaration.
      expect(found.reach).toMatchObject({
         reachable: expect.arrayContaining([A, B]),
      });
      const [lost] = indexReaches(
         [dimension],
         inputs({ [root.sourceID]: root, [B]: base }),
      );
      expect(lost.reach).toEqual({ unknown: "unresolved_source" });
   });
});
