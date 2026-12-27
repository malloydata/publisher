// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rendering a recorded reach into `BuildPlan.indexes` against the plan in
 * force, as a re-derivation after a connection edit leaves it: the
 * fail-closed rules for a source the plan no longer plans.
 */
import { describe, expect, it } from "bun:test";
import type {
   IndexUpstreamsEntry,
   WorkerIndexReach,
} from "../domain/index_upstreams";
import type { BuildPlan } from "../domain/types";
import {
   computeRootReaches,
   indexedDataIdentity,
   fieldsReadAny,
   indexReaches,
   indexReachesYielding,
   planStoresNothing,
   renderIndexes,
   type RootReachInputs,
   workerRootReaches,
} from "./index_upstreams";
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

   it("finds the declaring file of a source whose name holds @", () => {
      // A backquoted name: `a@b` declared in m.malloy.
      const atName = testSourceID("a@b", "p", "m.malloy");
      expect(
         render(
            entry({ bound: [], reachable: [atName] }),
            plan({
               omittedFiles: [
                  { file: testFileURL("p", "m.malloy"), reason: "x" },
               ],
            }),
         ),
      ).toBeNull();
   });

   it("lists a reachable planned source (a #(materialize) table) and every rollup over the reach", () => {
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

   it("lists each planned extract whose address is a table the reach reads, and drops a refused one", () => {
      const X = testSourceID("orders_q", "p", "m.malloy");
      const Y = testSourceID("other_q", "p", "m.malloy");
      const extract = (sourceID: string, address: string) => ({
         ...planned({ [sourceID]: address })[sourceID],
         connectionName: "pg",
         extract: { address, target: `pg.${address}` } as never,
      });
      const e = entry({
         bound: [],
         reachable: [],
         tables: ["orders__x0123456789abcdef", "public_orders"],
      });
      const sources = {
         [X]: extract(X, "orders__x0123456789abcdef"),
         [Y]: extract(Y, "other__xfedcba9876543210"),
         // A persist source whose address equals a table name is not an extract.
         ...planned({ [A]: "public_orders" }),
      };
      expect(render(e, plan({ sources }))).toEqual([
         "orders__x0123456789abcdef",
      ]);
      // Refused: no table, so no run changes the index through it.
      expect(
         render(
            e,
            plan({
               sources: {},
               refusedSources: { [X]: { reason: "extract_finding" } as never },
            }),
         ),
      ).toEqual([]);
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
            storesNothing: false,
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
         storesNothing: false,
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

/** A model of `n` sources `s0`…, each extending `b` (declared in `base`). */
function chainModel(n: number) {
   const base = { type: "table", name: "b", sourceID: B, fields: [] };
   const contents: Record<string, object> = {};
   for (let i = 0; i < n; i++) {
      contents[`s${i}`] = {
         type: "table",
         name: `s${i}`,
         sourceID: testSourceID(`s${i}`, "p", "m.malloy"),
         extends: B,
         fields: [],
      };
   }
   return { base, contents };
}

function countingInputs(
   n: number,
   over: Partial<RootReachInputs> = {},
): RootReachInputs & { calls: { modelDefOf: number; declared: number } } {
   const { base, contents } = chainModel(n);
   const calls = { modelDefOf: 0, declared: 0 };
   return {
      calls,
      modelDefOf: () => {
         calls.modelDefOf++;
         return { contents } as never;
      },
      connectionDigests: {},
      declaredSource: (id: string) => {
         calls.declared++;
         const struct =
            id === B
               ? base
               : Object.values(contents).find(
                    (s) => (s as { sourceID: string }).sourceID === id,
                 );
         return struct
            ? { struct, modelDef: { contents } as never }
            : undefined;
      },
      storesNothing: false,
      ...over,
   };
}

const dim = (sourceName: string, fieldName: string) => ({
   modelPath: "m.malloy",
   sourceName,
   fieldName,
   sqlHash: "h",
   requiredFilterDimensions: [],
   recorded: { buildIds: [] },
});

describe("the reach of each indexed source", () => {
   it("is computed once per source, however many of its dimensions are indexed", () => {
      const inputs = countingInputs(2);
      const dims = ["a", "b", "c", "d"].flatMap((f) => [
         dim("s0", f),
         dim("s1", f),
      ]);
      const reaches = indexReaches(dims, {
         ...inputs,
         plan: null,
         compilerKeys: {},
      });
      expect(inputs.calls.modelDefOf).toBe(2);
      // Each source reached (`s0`, `s1`, and `b` for both) is read once.
      expect(inputs.calls.declared).toBe(3);
      expect(reaches.every((r) => "bound" in r.reach)).toBe(true);
   });

   it("walks nothing when the plan stores nothing: every reach is empty", () => {
      const inputs = countingInputs(3, { storesNothing: true });
      const roots = computeRootReaches(
         [dim("s0", "f"), dim("s2", "f")],
         inputs,
      );
      expect(roots.map(([, reach]) => reach)).toEqual([
         { buildIds: [], reachable: [] },
         { buildIds: [], reachable: [] },
      ]);
      expect(inputs.calls.declared).toBe(0);
      // A source its model does not hold is still unresolved.
      expect(computeRootReaches([dim("nope", "f")], inputs)).toEqual([
         ["m.malloy\0nope", { unknown: "unresolved_root" }],
      ]);
   });

   it("is what the main thread computes, when the worker's is used (worker and fallback agree)", async () => {
      const worker = computeRootReaches(
         [dim("s0", "f"), dim("s1", "f")],
         countingInputs(2),
      );
      const inputs = countingInputs(2);
      const used = workerRootReaches(
         { connectionDigests: {}, storesNothing: false, roots: worker },
         inputs,
      );
      expect(used).toBeDefined();
      const dims = [dim("s0", "f"), dim("s1", "g")];
      const fromWorker = indexReaches(
         dims,
         { ...inputs, plan: null, compilerKeys: {} },
         used,
      );
      // Nothing walked on this thread.
      expect(inputs.calls.modelDefOf).toBe(0);
      const fallback = await indexReachesYielding(dims, {
         ...countingInputs(2),
         plan: null,
         compilerKeys: {},
      });
      expect(fromWorker).toEqual(fallback);
   });

   it("is not taken from the worker when its digests or its stored-nothing verdict differ from the plan in force", () => {
      const roots: [string, never][] = [];
      const inForce = { connectionDigests: { c: "d1" }, storesNothing: false };
      expect(
         workerRootReaches(
            { connectionDigests: { c: "d1" }, storesNothing: false, roots },
            inForce,
         ),
      ).toBeDefined();
      const variants: WorkerIndexReach[] = [
         { connectionDigests: { c: "d2" }, storesNothing: false, roots },
         { connectionDigests: {}, storesNothing: false, roots },
         {
            connectionDigests: { c: "d1", e: "d" },
            storesNothing: false,
            roots,
         },
         { connectionDigests: { c: "d1" }, storesNothing: true, roots },
      ];
      for (const computed of variants) {
         expect(workerRootReaches(computed, inForce)).toBeUndefined();
      }
      expect(workerRootReaches(undefined, inForce)).toBeUndefined();
   });

   it("on the main thread, walks one source per task, so other work runs between them", async () => {
      const inputs = countingInputs(5);
      const seen: number[] = [];
      const pending = indexReachesYielding(
         [0, 1, 2, 3, 4].map((i) => dim(`s${i}`, "f")),
         { ...inputs, plan: null, compilerKeys: {} },
      );
      // Queued before the walk starts; each runs between two sources.
      for (let i = 0; i < 4; i++) {
         setImmediate(() => seen.push(inputs.calls.modelDefOf));
      }
      await pending;
      expect(inputs.calls.modelDefOf).toBe(5);
      expect(seen.some((n) => n > 0 && n < 5)).toBe(true);
   });
});

describe("planStoresNothing", () => {
   it("is true only for a derived plan with no stored source of any kind", () => {
      expect(planStoresNothing(true, null, [], {}, false)).toBe(true);
      expect(planStoresNothing(true, plan(), [], {}, false)).toBe(true);
      expect(planStoresNothing(false, null, [], {}, false)).toBe(false);
      expect(
         planStoresNothing(
            true,
            plan({ sources: planned({ [A]: "x" }) }),
            [],
            {},
            false,
         ),
      ).toBe(false);
      expect(
         planStoresNothing(
            true,
            plan({ refusedSources: { [A]: { reason: "x" } as never } }),
            [],
            {},
            false,
         ),
      ).toBe(false);
      expect(
         planStoresNothing(
            true,
            plan({ omittedSources: [{ sourceID: A } as never] }),
            [],
            {},
            false,
         ),
      ).toBe(false);
      expect(
         planStoresNothing(
            true,
            plan({
               omittedFiles: [{ file: testFileURL("p", "m.malloy") } as never],
            }),
            [],
            {},
            false,
         ),
      ).toBe(false);
      // A source skipped because its connection did not resolve.
      expect(planStoresNothing(true, null, ["warehouse"], {}, false)).toBe(
         false,
      );
      expect(planStoresNothing(true, null, [], { [R]: A }, false)).toBe(false);
      // An extract, planned or refused: an index reading it must be walked.
      expect(planStoresNothing(true, null, [], {}, true)).toBe(false);
   });
});

describe("the bound data an index reads", () => {
   const wire = (
      sourceName: string,
      fieldName: string,
      reads: string[] | null,
   ) => ({
      modelPath: "m.malloy",
      sourceName,
      fieldName,
      sqlHash: "h",
      requiredFilterDimensions: [],
      readsSourceEntityIds: reads,
   });
   const field = (sourceName: string, fieldName: string) => ({
      modelPath: "m.malloy",
      sourceName,
      fieldName,
   });
   const indexes = [
      wire("orders_live", "region", ["orders__x1"]),
      wire("cities", "name", []),
      wire("blind", "f", null),
   ];
   const identities = new Map([
      ["orders__x1", "g1"],
      ["other__x2", "t1"],
   ]);

   it("is the identity of each bound table a dimension's entry lists, and empty for one that lists none", () => {
      const live = indexedDataIdentity(
         indexes,
         identities,
         field("orders_live", "region"),
      );
      expect(live).toBe(JSON.stringify([["orders__x1", "g1"]]));
      expect(
         indexedDataIdentity(
            indexes,
            new Map([...identities, ["orders__x1", "g2"]]),
            field("orders_live", "region"),
         ),
      ).not.toBe(live);
      // Another table's new data leaves it as it was.
      expect(
         indexedDataIdentity(
            indexes,
            new Map([...identities, ["other__x2", "t2"]]),
            field("orders_live", "region"),
         ),
      ).toBe(live);
      expect(
         indexedDataIdentity(indexes, identities, field("cities", "name")),
      ).toBe("");
   });

   it("is every bound table's for a dimension whose reach is not known: null, not listed, or no plan", () => {
      const all = JSON.stringify([
         ["orders__x1", "g1"],
         ["other__x2", "t1"],
      ]);
      expect(
         indexedDataIdentity(indexes, identities, field("blind", "f")),
      ).toBe(all);
      expect(indexedDataIdentity(indexes, identities, field("gone", "f"))).toBe(
         all,
      );
      expect(
         indexedDataIdentity(undefined, identities, field("cities", "name")),
      ).toBe(all);
      // A field the plan does not list reads what its source's entries do.
      expect(
         indexedDataIdentity(
            indexes,
            identities,
            field("orders_live", "other"),
         ),
      ).toBe(JSON.stringify([["orders__x1", "g1"]]));
   });

   it("says whether new data reaches any field, by the rule its values are keyed on", () => {
      const live = [field("orders_live", "region")];
      const changed = (id: string) => new Set([id]);
      expect(fieldsReadAny(indexes, live, changed("orders__x1"))).toBe(true);
      expect(fieldsReadAny(indexes, live, changed("other__x2"))).toBe(false);
      expect(
         fieldsReadAny(
            indexes,
            [field("cities", "name")],
            changed("orders__x1"),
         ),
      ).toBe(false);
      // Unknown reach: a null entry, no entry (a fingerprint that did not
      // compile), or no plan, reads every bound table.
      for (const f of [field("blind", "f"), field("unlisted", "f")]) {
         expect(fieldsReadAny(indexes, [f], changed("other__x2"))).toBe(true);
      }
      expect(fieldsReadAny(undefined, live, changed("other__x2"))).toBe(true);
      expect(fieldsReadAny(indexes, [], changed("orders__x1"))).toBe(false);
      expect(fieldsReadAny(indexes, live, new Set())).toBe(false);
   });
});
