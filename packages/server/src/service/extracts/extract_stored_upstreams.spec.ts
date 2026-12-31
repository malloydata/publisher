// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which stored tables an extract's query reads (extract_stored_upstreams.ts),
 * and the refusal of one whose stored upstream the build plan refused.
 */

import { describe, expect, it } from "bun:test";
import type { BuildPlan } from "../materialization/domain/types";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import {
   type UpstreamSchemaReading,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import {
   EXTRACT_UPSTREAM_REFUSED,
   mayPassAnother,
   storedUpstreamsOf,
   withStoredUpstreams,
   withUntypedReads,
} from "./extract_stored_upstreams";

type Source = NonNullable<BuildPlan["sources"]>[string];
type Refused = NonNullable<BuildPlan["refusedSources"]>[string];

const source = (over: Partial<Source> & { name: string }): Source => ({
   sourceID: `${over.name}@m.malloy`,
   connectionName: "pg",
   sourceEntityId: `${over.name}_address`,
   sql: "SELECT 1",
   columns: [],
   modelPath: "m.malloy",
   origin: "materialize",
   ...over,
});

const refused = (over: Partial<Refused> & { name: string }): Refused => ({
   sourceID: `${over.name}@m.malloy`,
   modelPath: "m.malloy",
   tier: "database",
   reason: "reads_given",
   message: "refused",
   origin: "materialize",
   ...over,
});

const extract = (
   reads: { name: string; text?: string; modelPath?: string }[],
   queryExpression = "",
) => ({
   target: "credible.e",
   queryExpression,
   reads: reads.map((r) => ({
      name: r.name,
      modelPath: r.modelPath ?? "m.malloy",
      text: r.text ?? "",
   })),
});

const plan = (sources: Source[], refusedSources: Refused[] = []) => ({
   sources: Object.fromEntries(sources.map((s) => [s.sourceID, s])),
   refusedSources: Object.fromEntries(
      refusedSources.map((r) => [r.sourceID, r]),
   ),
});

describe("which stored upstreams an extract reads only inside another", () => {
   const read = (is: string[], runs?: number, mayBe: string[] = []) => ({
      is,
      mayBe,
      ...(runs !== undefined && { runs }),
   });
   type Reads = ReturnType<typeof read>[][];
   /** `outer` is a stored source over the stored `inner`. */
   const nestedOf = (
      sourceReads: Reads | undefined,
      names: { name: string; modelPath?: string }[] = [],
   ) =>
      storedUpstreamsOf(
         {
            ...extract([{ name: "inner" }, { name: "outer" }, ...names]),
            ...(sourceReads && {
               sourceReads: sourceReads.map((reads) => ({ reads })),
            }),
         },
         plan([source({ name: "inner" }), source({ name: "outer" })]),
      )
         .upstreams.filter((u) => u.nested)
         .map((u) => u.label);

   it("is the one the other was built from", () => {
      expect(nestedOf([[read(["outer"], 1)], [read(["inner"])]])).toEqual([
         "inner",
      ]);
      // An extension of a table's source: Malloy does not show its base.
      expect(nestedOf([[read(["outer"], undefined, ["inner"])]])).toEqual([
         "inner",
      ]);
   });

   it("is none that the query also reads itself, or may", () => {
      const inside = [read(["inner"])];
      for (const also of [
         read(["inner"]),
         read(["mine", "inner"]),
         read(["mine"], undefined, ["inner"]),
      ]) {
         expect(nestedOf([[read(["outer"], 1), also], inside])).toEqual([]);
      }
      // The same query, run by a source that no table answers too.
      expect(
         nestedOf([[read(["outer"], 1), read(["plain"], 1)], inside]),
      ).toEqual([]);
      // A query that no source is known to compute.
      expect(nestedOf([[read(["outer"])], inside])).toEqual([]);
   });

   it("is none where the reads are not known, or a name is another file's too", () => {
      expect(nestedOf(undefined)).toEqual([]);
      expect(
         nestedOf(
            [[read(["outer"], 1)], [read(["inner"])]],
            [{ name: "outer", modelPath: "n.malloy" }],
         ),
      ).toEqual([]);
   });
});

describe("an extract's stored upstreams", () => {
   it("reads a #(materialize) or #(materialize) source it names, in its declaring file", () => {
      const p = plan([
         source({ name: "m" }),
         source({ name: "old", origin: "materialize" }),
         source({ name: "other", modelPath: "n.malloy" }),
      ]);
      expect(
         storedUpstreamsOf(
            extract([{ name: "m" }, { name: "old" }, { name: "other" }]),
            p,
         ).upstreams.map((u) => [u.label, u.origin]),
      ).toEqual([
         ["m", "materialize"],
         ["old", "materialize"],
      ]);
   });

   it("reads every rollup of a base it names", () => {
      const p = plan([
         source({
            name: "r__rollup__id__1",
            origin: "rollup",
            preaggregate: {
               baseSourceName: "r",
               grainDimensions: ["id"],
               measures: ["total"],
            },
         }),
      ]);
      expect(storedUpstreamsOf(extract([{ name: "r" }]), p).upstreams).toEqual([
         {
            sourceEntityId: "r__rollup__id__1_address",
            sourceID: "r__rollup__id__1@m.malloy",
            label: "the rollups of r",
            origin: "rollup",
         },
      ]);
   });

   it("reads a persisted query it names, and a persisted view only when it calls it", () => {
      const p = plan([
         source({ name: "pq__query", origin: "query" }),
         source({ name: "v__by_id__view", origin: "view" }),
      ]);
      const names = {
         persistedViews: {
            "v__by_id__view@m.malloy": { sourceName: "v", viewName: "by_id" },
         },
      };
      expect(
         storedUpstreamsOf(extract([{ name: "pq" }]), p, names).upstreams.map(
            (u) => u.label,
         ),
      ).toEqual(["pq"]);
      // Naming the source alone reads the source, not its view's table.
      const viewDef = "source: v is pg.table('t') extend { view: by_id is {} }";
      expect(
         storedUpstreamsOf(
            extract([{ name: "v", text: viewDef }], "v -> { select: * }"),
            p,
            names,
         ).upstreams,
      ).toEqual([]);
      expect(
         storedUpstreamsOf(
            extract([{ name: "v", text: viewDef }], "v -> by_id"),
            p,
            names,
         ).upstreams.map((u) => u.label),
      ).toEqual(["v.by_id"]);
      // A query it reads that calls the view reads its table too.
      expect(
         storedUpstreamsOf(
            extract(
               [
                  { name: "v", text: viewDef },
                  { name: "q", text: "query: q is v -> by_id" },
               ],
               "q -> { select: * }",
            ),
            p,
            names,
         ).upstreams.map((u) => u.label),
      ).toEqual(["v.by_id"]);
   });

   it("refuses an extract whose stored upstream the plan refused, naming it", () => {
      const found = storedUpstreamsOf(
         extract([{ name: "m" }]),
         plan([], [refused({ name: "m" })]),
      );
      expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(found.refused?.message).toContain("reads m, a stored source");
      expect(found.refused?.message).toContain("(reads_given)");
   });

   it("reads a stored source declared under a dot-directory as an unstored one", () => {
      const found = storedUpstreamsOf(
         extract([{ name: "b", modelPath: ".shared/b.malloy" }]),
         plan(
            [],
            [
               refused({
                  name: "b",
                  sourceID: "b@.shared/b.malloy",
                  modelPath: ".shared/b.malloy",
                  reason: "dot_directory",
               }),
            ],
         ),
      );
      expect(found.refused).toBeUndefined();
      expect(found.upstreams).toEqual([]);
   });

   it("refuses an extract over a rollup base only when no rollup of that base is planned", () => {
      const refusedRollup = refused({
         name: "r.total",
         sourceID: "r.total[id]@m.malloy.preaggregate.malloy",
         origin: "rollup",
      });
      const names = {
         refusedRollups: {
            "r.total[id]@m.malloy.preaggregate.malloy": { baseSourceName: "r" },
         },
      };
      expect(
         storedUpstreamsOf(
            extract([{ name: "r" }]),
            plan([], [refusedRollup]),
            names,
         ).refused?.message,
      ).toContain("reads the rollups of r, a stored rollup");
      const planned = source({
         name: "r__rollup__id__1",
         origin: "rollup",
         preaggregate: {
            baseSourceName: "r",
            grainDimensions: ["id"],
            measures: ["n"],
         },
      });
      expect(
         storedUpstreamsOf(
            extract([{ name: "r" }]),
            plan([planned], [refusedRollup]),
            names,
         ).refused,
      ).toBeUndefined();
   });

   it("refuses an extract when a refused rollup with no recorded base has more than one candidate base", () => {
      const refusedRollup = refused({
         name: "r.s.total",
         sourceID: "r.s.total[id]@m.malloy.preaggregate.malloy",
         origin: "rollup",
      });
      expect(
         storedUpstreamsOf(
            extract([{ name: "r" }, { name: "r.s" }]),
            plan([], [refusedRollup]),
         ).refused?.code,
      ).toBe(EXTRACT_UPSTREAM_REFUSED);
   });

   it("refuses, at plan time, a refined call of a stored query, and reads one called as written", () => {
      const p = plan([source({ name: "pq__query", origin: "query" })]);
      const refined = storedUpstreamsOf(
         extract([{ name: "pq" }], "pq + { limit: 10 }"),
         p,
      );
      expect(refined.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(refined.refused?.message).toContain("refines the stored query pq");
      const asWritten = storedUpstreamsOf(
         extract([{ name: "pq" }], "pq -> { limit: 10 }"),
         p,
      );
      expect(asWritten.refused).toBeUndefined();
      expect(asWritten.upstreams.map((u) => u.label)).toEqual(["pq"]);
   });

   it("leaves a stored query's own reads with an argument to its table, never those of a join a later stage adds", () => {
      const p = plan([
         source({ name: "pq__query", origin: "query" }),
         source({ name: "s" }),
      ]);
      const over = (query: string) =>
         storedUpstreamsOf(
            {
               ...extract([{ name: "pq" }, { name: "s" }], query),
               argumentReads: [
                  {
                     source: "s",
                     modelPath: "m.malloy",
                     arguments: ["who"],
                     within: [],
                  },
               ],
            },
            p,
         ).refused?.code;
      expect(over("pq -> { group_by: id }")).toBeUndefined();
      expect(
         over(
            "pq -> { extend: { join_cross: b is s(who is 'Other') } group_by: b.id }",
         ),
      ).toBe(EXTRACT_UPSTREAM_REFUSED);
   });

   describe("a stored view, by the calls the query makes", () => {
      const p = plan([source({ name: "v__by__id__view", origin: "view" })]);
      const names = {
         persistedViews: {
            "v__by__id__view@m.malloy": { sourceName: "v", viewName: "by__id" },
         },
      };
      const v = {
         name: "v",
         text: "v is pg.table('t') extend { view: by__id is { group_by: id } }",
      };

      it("is not read when the compiled query reaches it nowhere", () => {
         const found = storedUpstreamsOf(
            {
               ...extract(
                  [v, { name: "w", text: "w is v -> by__id" }],
                  "v -> { select: * }",
               ),
               viewReads: [],
            },
            p,
            names,
         );
         expect(found).toEqual({ upstreams: [] });
      });

      it("refuses, without a compiled read, a view any text it reads names other than by a call at its head", () => {
         const found = storedUpstreamsOf(
            extract(
               [v, { name: "w", text: "w is v -> by__id" }],
               "v -> { select: * }",
            ),
            p,
            names,
         );
         expect(found.upstreams).toEqual([]);
         expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      });

      it("refuses, at plan time, every read of a view that is not a call at the head", () => {
         const ir = (head: boolean, other: boolean) => [
            { modelPath: "m.malloy", source: "v", view: "by__id", head, other },
         ];
         for (const [expression, viewReads] of [
            // An inline extension, then the view.
            ["v extend { measure: z is count() } -> by__id", ir(true, false)],
            // A nest, then a regroup.
            [
               "v -> { nest: by__id } -> { group_by: id is by__id.id }",
               ir(false, true),
            ],
            // A join to the view.
            ["s2 -> { group_by: id, jid is j.id }", ir(false, true)],
            // Another view built on it.
            ["v -> w", ir(true, false)],
            // A query-shaped source over it.
            ["s -> { group_by: id }", ir(false, true)],
         ] as const) {
            const found = storedUpstreamsOf(
               {
                  ...extract(
                     [
                        v,
                        { name: "s", text: "s is v -> by__id" },
                        {
                           name: "s2",
                           text: "s2 is pg.table('t') extend { join_one: j is v -> by__id on id = j.id }",
                        },
                     ],
                     expression,
                  ),
                  viewReads: [...viewReads],
               },
               p,
               names,
            );
            expect(found.upstreams).toEqual([]);
            expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
            expect(found.refused?.message).toContain("v.by__id");
         }
      });

      it("refuses, at plan time, a call through an extension", () => {
         const found = storedUpstreamsOf(
            extract(
               [v, { name: "ve", text: "ve is v extend {}" }],
               "ve -> by__id",
            ),
            p,
            names,
         );
         expect(found.upstreams).toEqual([]);
         expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
         expect(found.refused?.message).toContain(
            "calls the stored view v.by__id through ve",
         );
         expect(found.refused?.message).toContain("call the view on v");
      });

      it("refuses, at plan time, a refined call, and reads a later stage", () => {
         const found = storedUpstreamsOf(
            extract([v], "v -> by__id + { limit: 3 }"),
            p,
            names,
         );
         expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
         expect(found.refused?.message).toContain(
            "refines the stored view v.by__id",
         );
         // A query that goes on from the view is the view leg's to answer.
         const staged = storedUpstreamsOf(
            extract([v], "v -> by__id -> { select: id }"),
            p,
            names,
         );
         expect(staged.refused).toBeUndefined();
         expect(staged.upstreams.map((u) => u.label)).toEqual(["v.by__id"]);
      });

      it("refuses a refined call through a query it reads", () => {
         const found = storedUpstreamsOf(
            extract(
               [v, { name: "q", text: "q is v -> by__id + { limit: 3 }" }],
               "q -> { select: * }",
            ),
            p,
            names,
         );
         expect(found.refused?.message).toContain(
            "refines the stored view v.by__id",
         );
      });

      it("refuses, at plan time, a call through an import alias", () => {
         // `import { vv is v }`: the extract reads `v`, called as `vv`.
         const found = storedUpstreamsOf(
            extract([{ ...v, modelPath: "m.malloy" }], "vv -> by__id"),
            p,
            names,
         );
         expect(found.refused?.message).toContain(
            "calls the stored view v.by__id through vv",
         );
      });

      it("decides a view the compiled query cannot locate from its text: refused unless it is the head call", () => {
         const unlocated = [
            {
               modelPath: "m.malloy",
               source: "v",
               view: "by__id",
               head: false,
               other: false,
               unlocated: true,
            },
         ];
         const reads = [
            v,
            {
               name: "s2",
               text: "s2 is pg.table('t') extend { join_one: j is v -> by__id on id = j.id }",
            },
         ];
         for (const expression of [
            "v -> { nest: by__id } -> { group_by: id is by__id.id }",
            "s2 -> { group_by: id, jid is j.id }",
         ]) {
            const found = storedUpstreamsOf(
               { ...extract(reads, expression), viewReads: unlocated },
               p,
               names,
            );
            expect(found.upstreams).toEqual([]);
            expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
         }
         const called = storedUpstreamsOf(
            { ...extract([v], "v -> by__id"), viewReads: unlocated },
            p,
            names,
         );
         expect(called.refused).toBeUndefined();
         expect(called.upstreams.map((u) => u.label)).toEqual(["v.by__id"]);
      });

      it("leaves a same-named view of another declaring source alone, by the compiled query", () => {
         // h declares its own by__id; inherits takes one from another base:
         // neither is v's, though v is read and the name is the same.
         for (const [head, declaring] of [
            ["h", "h"],
            ["inherits", "other_base"],
         ]) {
            const found = storedUpstreamsOf(
               {
                  ...extract(
                     [
                        v,
                        {
                           name: "h",
                           text: "h is v extend { view: by__id is { group_by: id } }",
                        },
                        {
                           name: "inherits",
                           text: "inherits is other_base extend {}",
                        },
                        {
                           name: "other_base",
                           text: "other_base is pg.table('t') extend { view: by__id is { group_by: id } }",
                        },
                     ],
                     `${head} -> by__id`,
                  ),
                  viewReads: [
                     {
                        modelPath: "m.malloy",
                        source: declaring,
                        view: "by__id",
                        head: true,
                        other: false,
                     },
                  ],
               },
               p,
               names,
            );
            expect(found).toEqual({ upstreams: [] });
         }
      });
   });

   it("leaves an extract that reads no stored table as it was, and keeps an earlier refusal", () => {
      const base = {
         target: "credible.e",
         reads: [{ name: "m", modelPath: "m.malloy", text: "" }],
      } as unknown as PlannedExtract;
      expect(withStoredUpstreams([base], plan([]))).toEqual([base]);
      const earlier = {
         ...base,
         refusal: { code: "extract-caller-dependent", message: "x" },
      } as PlannedExtract;
      const [out] = withStoredUpstreams(
         [earlier],
         plan([], [refused({ name: "m" })]),
      );
      expect(out.refusal?.code).toBe("extract-caller-dependent");
   });

   it("names a view, a query and a source by the plan's records, whatever `__` their names hold", () => {
      // source v, view by__id: its build source is v__by__id__view, which a
      // split of the name would read as source v__by, view id.
      const p = plan([
         source({ name: "v__by__id__view", origin: "view" }),
         source({ name: "p__q__query", origin: "query" }),
         source({ name: "my__src", origin: "materialize" }),
      ]);
      const names = {
         persistedViews: {
            "v__by__id__view@m.malloy": { sourceName: "v", viewName: "by__id" },
         },
      };
      const viewDef = "source: v is pg.table('public.orders') extend {}";
      expect(
         storedUpstreamsOf(
            extract([{ name: "v", text: viewDef }], "v -> by__id"),
            p,
            names,
         ).upstreams.map((u) => [u.label, u.origin]),
      ).toEqual([["v.by__id", "view"]]);
      expect(
         storedUpstreamsOf(extract([{ name: "p__q" }]), p, names).upstreams.map(
            (u) => [u.label, u.origin],
         ),
      ).toEqual([["p__q", "query"]]);
      expect(
         storedUpstreamsOf(
            extract([{ name: "my__src" }]),
            p,
            names,
         ).upstreams.map((u) => [u.label, u.origin]),
      ).toEqual([["my__src", "materialize"]]);
   });

   it("names a refused view by the plan's records, whatever `__` its names hold", () => {
      const found = storedUpstreamsOf(
         extract([{ name: "v" }], "v -> by__id"),
         plan(
            [],
            [
               refused({
                  name: "v__by__id__view",
                  sourceID: "v__by__id__view@m.malloy",
                  origin: "view",
               }),
            ],
         ),
         {
            persistedViews: {
               "v__by__id__view@m.malloy": {
                  sourceName: "v",
                  viewName: "by__id",
               },
            },
         },
      );
      expect(found.refused?.message).toContain("reads v.by__id, a stored view");
   });

   it("refuses an extract that may read a stored table the plan does not name, and only then", () => {
      // A view whose names the plan does not record: it may be the one read.
      const p = plan([source({ name: "v__by__id__view", origin: "view" })]);
      const found = storedUpstreamsOf(
         extract([{ name: "v" }], "v -> by__id"),
         p,
      );
      expect(found.refused?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(found.refused?.message).toContain("v__by__id__view");
      // Nothing it reads could own it.
      expect(
         storedUpstreamsOf(extract([{ name: "w", modelPath: "n.malloy" }]), p)
            .refused,
      ).toBeUndefined();
      expect(
         storedUpstreamsOf(extract([{ name: "w" }]), p).refused,
      ).toBeUndefined();
      // A rollup refused before it was planned, with no recorded base: its
      // record's name starts with the base the extract reads.
      expect(
         storedUpstreamsOf(
            extract([{ name: "r" }]),
            plan([], [refused({ name: "r.total", origin: "rollup" })]),
         ).refused?.message,
      ).toContain("reads the rollups of r, a stored rollup");
      // One it does not read, beside it in the file, decides nothing.
      expect(
         storedUpstreamsOf(
            extract([{ name: "rr" }]),
            plan([], [refused({ name: "r.total", origin: "rollup" })]),
         ).refused,
      ).toBeUndefined();
   });

   it("refuses, through the plan, an extract whose stored upstream the plan refused", () => {
      const base = {
         target: "credible.e",
         reads: [{ name: "m", modelPath: "m.malloy", text: "" }],
      } as unknown as PlannedExtract;
      const [out] = withStoredUpstreams(
         [base],
         plan([], [refused({ name: "m" })]),
      );
      expect(out.refusal?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(out.storedUpstreams).toEqual([]);
   });

   it("refuses, at plan time, an extract that reads both another extract and a stored table", () => {
      const mixed = {
         target: "credible.e",
         upstreams: ["credible.other"],
         reads: [{ name: "m", modelPath: "m.malloy", text: "" }],
      } as unknown as PlannedExtract;
      const [out] = withStoredUpstreams([mixed], plan([source({ name: "m" })]));
      expect(out.refusal?.code).toBe(EXTRACT_UPSTREAM_REFUSED);
      expect(out.refusal?.message).toContain(
         "reads both the extract credible.other and the stored table of m",
      );
      expect(out.storedUpstreams?.map((u) => u.label)).toEqual(["m"]);
      // Either kind alone builds.
      const [chained] = withStoredUpstreams(
         [{ ...mixed, reads: [] } as PlannedExtract],
         plan([source({ name: "m" })]),
      );
      expect(chained.refusal).toBeUndefined();
      const [stored] = withStoredUpstreams(
         [{ ...mixed, upstreams: [] } as PlannedExtract],
         plan([source({ name: "m" })]),
      );
      expect(stored.refusal).toBeUndefined();
   });
});

describe("an extract that reads a stored source with another argument", () => {
   const m = { modelPath: "m.malloy" };
   const read = (within: string[] = [], source = "s") => ({
      ...m,
      source,
      arguments: ["cat"],
      within: within.map((w) => ({ ...m, source: w })),
   });
   const planned = (
      target: string,
      over: Partial<PlannedExtract>,
   ): PlannedExtract =>
      ({
         target,
         upstreams: [],
         reads: ["s", "d"].map((name) => ({ ...m, name, text: "" })),
         ...over,
      }) as unknown as PlannedExtract;
   const stored = plan([source({ name: "s" }), source({ name: "d" })]);
   const refusals = (extracts: PlannedExtract[], of = stored) =>
      withStoredUpstreams(extracts, of).map((p) => p.refusal);

   it("is refused, naming the source, its parameter and what to write instead", () => {
      const [refusal] = refusals([
         planned("credible.e", { argumentReads: [read()] }),
      ]);
      expect(refusal).toMatchObject({ code: EXTRACT_UPSTREAM_REFUSED });
      expect(refusal?.message).toBe(
         "credible.e reads s with an argument other than its default (cat), and the stored table of s holds the rows of the default: an extract is built over the stored table its query reads, never from the origin's raw rows, so it is not built. Write the extract over what s is built from, with a `where:` for the rows it needs, or read s at its default",
      );
   });

   it("is not refused where another stored source's table answers, or the source is not stored", () => {
      expect(
         refusals([planned("credible.e", { argumentReads: [read(["d"])] })]),
      ).toEqual([undefined]);
      expect(
         refusals(
            [planned("credible.e", { argumentReads: [read(["d"])] })],
            plan([source({ name: "s" })]),
         ).map((r) => r?.code),
      ).toEqual([EXTRACT_UPSTREAM_REFUSED]);
      expect(
         refusals(
            [planned("credible.e", { argumentReads: [read()] })],
            plan([source({ name: "d" })]),
         ),
      ).toEqual([undefined]);
   });

   it("refuses each extract built from its copy, through a chain, and no other", () => {
      const chained = (target: string, upstream: string) =>
         planned(target, { reads: [], upstreams: [upstream] });
      const out = refusals([
         chained("credible.a", "credible.b"),
         chained("credible.b", "credible.e"),
         planned("credible.e", { argumentReads: [read()] }),
         planned("credible.ok", {}),
         chained("credible.z", "credible.ok"),
      ]);
      expect(out.map((r) => r?.code)).toEqual([
         EXTRACT_UPSTREAM_REFUSED,
         EXTRACT_UPSTREAM_REFUSED,
         EXTRACT_UPSTREAM_REFUSED,
         undefined,
         undefined,
      ]);
      expect(out[0]?.message).toContain(
         "credible.a reads the extract credible.b, which is refused",
      );
   });
});

describe("an extract that reads a table directly", () => {
   const planned = (over: Partial<PlannedExtract>) =>
      ({ target: "lake.x", ...over }) as PlannedExtract;
   const read = (columns: string[] | "all", table = "t") => ({
      connectionName: "wh",
      table,
      columns,
      ...(columns === "all" ? { tableColumns: ["h", "id"] } : {}),
   });
   const refusalOver = (
      reads: PlannedExtract["tableReads"],
      reading: UpstreamSchemaReading,
      table = "t",
   ) =>
      withUntypedReads([planned({ tableReads: reads })], {
         [upstreamTableKey({ connectionName: "wh", table })]: reading,
      })[0].refusal;
   const hides = { columns: [{ name: "id", nativeType: "INTEGER" }] };

   // The same for every case: it tells of no column that the login may not see.
   const message =
      "Something that lake.x reads has a type that no database gives, so a change of it would go unseen: no table is built for it. Read only tables whose columns the database lists in full, by their full name and through a connection to the database itself, and publish again";

   it("is refused where no database gives the types of the table's columns", () => {
      for (const unread of ["not_found", "ambiguous", "unparseable"] as const) {
         expect(refusalOver([read(["id"])], { unread })).toEqual({
            code: EXTRACT_UPSTREAM_REFUSED,
            message,
            detail:
               'no database gives the column types of "t" on connection wh, so a change of one would go unseen. Read the table by its full name, with its schema, through a connection to the database itself, or read a table that the database lists, and publish again',
            fixedBy: "author",
            why: "an extract is built only from columns whose types a database gives",
            fix: [],
         });
      }
   });

   it("is refused where the catalog hides a column that it reads", () => {
      for (const columns of [["id", "h"], "all"] as const) {
         expect(
            refusalOver([read(columns as string[] | "all")], hides),
         ).toMatchObject({
            message,
            detail:
               'the type of column h of "t" on connection wh is not in the database\'s catalog, so a change of it would go unseen. Let the login see every column there, or read a table that the database lists, and publish again',
         });
      }
   });

   it("is not refused over columns with types, over none, or after a failed read", () => {
      expect(refusalOver([read(["id"])], hides)).toBeUndefined();
      expect(refusalOver([read([])], { unread: "not_found" })).toBeUndefined();
      for (const unread of ["catalog_query_failed", "not_read"] as const) {
         expect(refusalOver([read(["id"])], { unread })).toBeUndefined();
      }
      expect(withUntypedReads([planned({})], {})[0].refusal).toBeUndefined();
   });

   it("is refused where nobody read the table, but for a file of the package", () => {
      const over = (columns: string[], packageFiles?: string[], table = "t") =>
         withUntypedReads(
            [planned({ tableReads: [read(columns, table)], packageFiles })],
            {},
         )[0].refusal;
      expect(over(["id"])).toMatchObject({
         message,
         detail:
            'the columns of "t" on connection wh were not read when this version was published, so a change of a type would go unseen. Publish again when the database answers',
      });
      expect(over(["id"], ["other.csv"])).toBeDefined();
      expect(over(["id"], ["t"])).toBeUndefined();
      for (const written of ["./d/t.csv", "d/x/../t.csv"]) {
         expect(over(["id"], ["d/t.csv"], written)).toBeUndefined();
      }
      expect(over([])).toBeUndefined();
   });

   it("keeps a refusal that it has, and names no signature of a link", () => {
      const refusal = { code: "extract-unnamed-column", message: "m", fix: [] };
      expect(
         withUntypedReads([planned({ refusal, tableReads: [read(["id"])] })], {
            [upstreamTableKey(read([]))]: { unread: "not_found" },
         })[0].refusal,
      ).toBe(refusal as never);
      const link = "https://h/f.csv?X-Amz-Signature=SEAL";
      const found = refusalOver(
         [read(["id"], link)],
         { unread: "not_found" },
         link,
      );
      expect(found?.message).not.toContain("h/f.csv");
      expect(found?.detail).toContain("<storage path>");
      expect(JSON.stringify(found)).not.toContain("SEAL");
   });
});

describe("an argument other than a stored source's default, by text alone", () => {
   const S =
      "source: s(who::string is 'Acme') is raw extend { where: name = who }";
   const may = (
      queryExpression: string | undefined,
      stored: string[] = [S],
      others: string[] = [],
   ) => {
      const read = (text: string) => ({
         modelPath: "m.malloy",
         name: /^source: ([^\s(]+)/.exec(text)![1],
         text,
      });
      return mayPassAnother(
         { queryExpression, reads: [...stored, ...others].map(read) },
         new Set(stored.map((t) => `m.malloy\0${read(t).name}`)),
      );
   };

   it("is none where the default is written out, or the name is no parameter of it", () => {
      expect(may("s -> { select: id }")).toBe(false);
      expect(may("s(who is 'Acme') -> { select: id }")).toBe(false);
      expect(may("pp(least is 3) -> { select: id }")).toBe(false);
      expect(may("s -> { select: id }", ["source: s is raw"])).toBe(false);
   });

   it("is one for another value, however it is written", () => {
      for (const query of [
         "s(who is 'Other') -> { select: id }",
         "s(who IS 'Other') -> { select: id }",
         "s(`who` is 'Other') -> { select: id }",
         "s(who is'Other') -> { select: id }",
         "s(who is 'Acme' + 'x') -> { select: id }",
         "s(who is $WHO) -> { select: id }",
      ]) {
         expect([query, may(query)]).toEqual([query, true]);
      }
      const n =
         "source: s(least::number is 50) is raw extend { where: id > least }";
      expect(may("s(least is 50.0) -> { select: id }", [n])).toBe(true);
      const accent =
         "source: s(été::number is 1) is raw extend { where: id > été }";
      expect(may("s(été is 2) -> { select: id }", [accent])).toBe(true);
      expect(may("s(été is 1) -> { select: id }", [accent])).toBe(false);
   });

   it("is one through a parameter of its name with another default, passed on by name", () => {
      const own = (value: string) => [
         `source: own(who::string is ${value}) is s(who) extend {}`,
      ];
      expect(may("own -> { select: id }", [S], own("'Other'"))).toBe(true);
      expect(may("own -> { select: id }", [S], own("'Acme'"))).toBe(false);
   });

   it("is one in a stored source's body, or in what it is built on", () => {
      const body =
         "source: j is raw extend { join_cross: z is s(who is 'Other') }";
      expect(may("j -> { select: id }", [S, body])).toBe(true);
      const base = "source: j is s(who is 'Other')";
      expect(may("j -> { select: id }", [S, base])).toBe(true);
      const asDeclared = "source: j is s(who is 'Acme')";
      expect(may("j -> { select: id }", [S, asDeclared])).toBe(false);
   });

   it("is one where a quoted name holds an escape", () => {
      const escaped = S.replace("s(", "`a\\`b`(");
      expect(may("s(who is 'Other') -> { select: id }", [escaped])).toBe(true);
   });

   it("is one where the text cannot tell", () => {
      expect(may(undefined)).toBe(true);
      const two =
         "source: s2(who::string is 'Other') is raw extend { where: name = who }";
      expect(may("s(who is 'Acme') -> { select: id }", [S, two])).toBe(true);
   });
});
