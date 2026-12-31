// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import { computeServeVerdicts, type ServeVerdictFacts } from "./serve_verdict";
import { reachableSourceIDs } from "../text/source_map";

type PersistSourcePlan = components["schemas"]["PersistSourcePlan"];

function plan(
   name: string,
   extra: Partial<PersistSourcePlan> = {},
): [string, PersistSourcePlan] {
   const sourceID = `${name}@file:///pkg/m.malloy`;
   return [
      sourceID,
      {
         name,
         sourceID,
         connectionName: "duckdb",
         sourceEntityId: `entity-${name}`,
         sql: "SELECT 1",
         columns: [],
         modelPath: "m.malloy",
         ...extra,
      } as PersistSourcePlan,
   ];
}

function facts(
   sources: [string, PersistSourcePlan][],
   overrides: Partial<ServeVerdictFacts> = {},
): ServeVerdictFacts {
   return {
      plan: { graphs: [], sources: Object.fromEntries(sources) },
      reachable: () => true,
      gated: () => false,
      keepsGate: () => false,
      boundEntityIds: new Set(),
      // The bind keeps every source, none is a #(materialize) source or a
      // persisted result, and every deployment fact is unknown.
      refusedAtBind: () => undefined,
      materialize: () => undefined,
      persistedViewOf: () => undefined,
      connectionCanHoldTable: () => undefined,
      ...overrides,
   };
}

describe("computeServeVerdicts", () => {
   it("names each verdict's origin by the mechanism that declared it", () => {
      const view = `ops__by_carrier__view@file:///pkg/m.malloy.persist-view.malloy`;
      const query = `top__query@file:///pkg/m.malloy.persist-view.malloy`;
      const sources: [string, PersistSourcePlan][] = [
         plan("orders"),
         plan("mat"),
         [view, { ...plan("ops__by_carrier__view")[1], sourceID: view }],
         [query, { ...plan("top__query")[1], sourceID: query }],
         plan("roll", { origin: "rollup" }),
      ];
      const verdicts = computeServeVerdicts({
         ...facts(sources, {
            materialize: (id) => (id.startsWith("mat@") ? "serves" : undefined),
            declaredMaterialize: (id) => id.startsWith("refused_mat@"),
         }),
         plan: {
            graphs: [],
            sources: Object.fromEntries(sources),
            refusedSources: {
               "refused_mat@file:///pkg/m.malloy": {
                  name: "refused_mat",
                  sourceID: "refused_mat@file:///pkg/m.malloy",
                  tier: "database",
                  reason: "access_filter",
                  message: "gated",
               },
            },
         } as never,
      });
      expect(verdicts.map((v) => [v.sourceName, v.origin])).toEqual([
         ["orders", "materialize"],
         ["mat", "materialize"],
         ["ops__by_carrier__view", "view"],
         ["top__query", "query"],
         ["roll", "rollup"],
         ["refused_mat", "materialize"],
      ]);
   });

   it("says a database source serves once bound, and will serve before", () => {
      const [unbound] = computeServeVerdicts(facts([plan("orders")]));
      expect(unbound).toMatchObject({
         sourceName: "orders",
         tier: "database",
         origin: "materialize",
         verdict: "awaiting_build",
      });
      const [bound] = computeServeVerdicts(
         facts([plan("orders")], {
            boundEntityIds: new Set(["entity-orders"]),
         }),
      );
      expect(bound.verdict).toBe("serves");
      expect(bound.reason).toBeUndefined();
   });

   it("names a source no published query reaches, with the fix", () => {
      const [verdict] = computeServeVerdicts(
         facts([plan("staging")], {
            reachable: (_id, name) => name !== "staging",
         }),
      );
      expect(verdict).toMatchObject({ verdict: "live", reason: "unreachable" });
      expect(verdict.fixes?.[0]).toContain("index.malloy");
   });

   it("says that a table may be built where the manifest that would name it is unread", () => {
      const [id, strict] = plan("strict");
      const refusing = {
         ...strict,
         freshness: { fallback: "refuse" as const },
      };
      const verdicts = computeServeVerdicts(
         facts([plan("orders"), [id, refusing]], {
            manifestUnread: true,
         }),
      );
      expect(verdicts.map((v) => [v.verdict, v.reason])).toEqual([
         ["awaiting_build", "manifest_unread"],
         ["awaiting_build", "manifest_unread"],
      ]);
      expect(verdicts[0].message).toContain("its queries are answered live");
      expect(verdicts[1].message).toContain("503 PACKAGE_MANIFEST_UNAVAILABLE");
   });

   it("sends a gated source live unless the gate policy keeps its gate", () => {
      const gated = (keeps: boolean) =>
         computeServeVerdicts(
            facts([plan("orders")], {
               gated: () => true,
               keepsGate: () => keeps,
            }),
         )[0];
      expect(gated(false)).toMatchObject({
         verdict: "live",
         reason: "row_level_gate",
      });
      expect(gated(true).verdict).toBe("awaiting_build");
   });

   it("serves a gated source plan admitted past its own gate (G3), and no other", () => {
      const bound = {
         gated: () => true,
         boundEntityIds: new Set(["entity-orders", "entity-other"]),
         keepsGate: (id: string) => id.startsWith("orders@"),
      };
      const verdicts = computeServeVerdicts(
         facts([plan("orders"), plan("other")], bound),
      );
      expect(verdicts.map((v) => [v.sourceName, v.verdict, v.reason])).toEqual([
         ["orders", "serves", undefined],
         ["other", "live", "row_level_gate"],
      ]);
   });

   it("serves a gated source when the served copy keeps its gates (R3), never a gated rollup", () => {
      // Gated sources on: the served copy keeps every table's gate, and no
      // rollup here was proven at plan.
      const keeps = {
         gated: () => true,
         keepsGate: (id: string) => !id.startsWith("orders_rollup"),
         boundEntityIds: new Set(["entity-orders"]),
      };
      const [stored] = computeServeVerdicts(facts([plan("orders")], keeps));
      expect(stored.verdict).toBe("serves");
      const rollup = plan("orders_rollup_1", {
         origin: "rollup",
         preaggregate: {
            baseSourceName: "orders",
            grainDimensions: ["region"],
            measures: [],
         } as unknown as PersistSourcePlan["preaggregate"],
      });
      const [rolled] = computeServeVerdicts(facts([rollup], keeps));
      expect(rolled).toMatchObject({
         verdict: "live",
         reason: "row_level_gate",
      });
   });

   it("does not call a gated #(rollup) rollup gated out when its variant keeps the gates (row 1)", () => {
      const rollup = plan("orders_rollup_1", {
         origin: "rollup",
         preaggregate: {
            baseSourceName: "orders",
            grainDimensions: ["region"],
            measures: [],
         } as unknown as PersistSourcePlan["preaggregate"],
      });
      const keeping = (keeps: boolean) =>
         computeServeVerdicts(
            facts([rollup], {
               gated: () => true,
               keepsGate: () => keeps,
            }),
         )[0];
      expect(keeping(true)?.reason).not.toBe("row_level_gate");
      expect(keeping(false)).toMatchObject({
         verdict: "live",
         reason: "row_level_gate",
      });
   });

   it("reads a rollup's reach and gate through its base, by name", () => {
      const asked: [string | undefined, string, string | undefined][] = [];
      const rollup = plan("orders_rollup_1", {
         origin: "rollup",
         preaggregate: {
            baseSourceName: "orders",
            grainDimensions: ["region"],
            measures: [],
         } as unknown as PersistSourcePlan["preaggregate"],
      });
      const [verdict] = computeServeVerdicts(
         facts([rollup], {
            reachable: (id, name) => {
               asked.push([id, name, undefined]);
               return true;
            },
            gated: (id, name, modelPath) => {
               asked.push([id, name, modelPath]);
               return true;
            },
         }),
      );
      expect(asked).toEqual([
         [undefined, "orders", undefined],
         [undefined, "orders", "m.malloy"],
      ]);
      expect(verdict).toMatchObject({
         origin: "rollup",
         verdict: "live",
         reason: "row_level_gate",
      });
      expect(verdict.message).toContain("rollup of `orders` at (region)");
   });

   it("reports refused sources", () => {
      const verdicts = computeServeVerdicts({
         ...facts([plan("orders")]),
         plan: {
            graphs: [],
            sources: Object.fromEntries([plan("orders")]),
            refusedSources: {
               "gated@file:///pkg/m.malloy": {
                  name: "gated",
                  sourceID: "gated@file:///pkg/m.malloy",
                  modelPath: "m.malloy",
                  tier: "database",
                  reason: "authorize",
                  message: "it is gated by #(authorize)",
               },
               // A rollup's refusal beside its planned entry adds nothing.
               "orders@file:///pkg/m.malloy": {
                  name: "orders",
                  sourceID: "orders@file:///pkg/m.malloy",
                  origin: "rollup",
                  tier: "database",
                  reason: "authorize",
                  message: "x",
               },
            },
         } as unknown as components["schemas"]["BuildPlan"],
      });
      expect(verdicts.map((v) => [v.sourceName, v.verdict, v.reason])).toEqual([
         ["orders", "awaiting_build", undefined],
         ["gated", "live", "refused"],
      ]);
      expect(verdicts[1].message).toContain("gated by #(authorize)");
   });

   it("says a stored source refused over an extract's reader is answered from the extract, never live", () => {
      const [verdict] = computeServeVerdicts({
         ...facts([]),
         plan: {
            graphs: [],
            sources: {},
            refusedSources: {
               "recent@file:///pkg/m.malloy": {
                  name: "recent",
                  sourceID: "recent@file:///pkg/m.malloy",
                  modelPath: "m.malloy",
                  origin: "materialize",
                  tier: "database",
                  reason: "extract_reader_stored",
                  message: "it reads the extract's reader `orders`.",
               },
            },
         } as unknown as components["schemas"]["BuildPlan"],
      });
      expect(verdict).toMatchObject({
         sourceName: "recent",
         verdict: "extract",
      });
      expect(verdict.reason).toBeUndefined();
      expect(verdict.fixes).toBeUndefined();
      expect(verdict.message).toContain("reads the extract's reader `orders`.");
      expect(verdict.message).toContain("from the extract's copy, never live");
      expect(verdict.message).not.toContain("answered live");
   });

   it("says that a held refusal is refused, or answered by the table of the stored source it refines, and never live", () => {
      const sourceID = "s@file:///pkg/m.malloy";
      const verdictOf = (
         fallback: "refuse" | "live",
         reason: string,
         base = false,
      ) =>
         computeServeVerdicts({
            ...facts([]),
            ...(base && {
               readThroughBase: () => ({ sourceName: "base", sourceID: "b" }),
            }),
            plan: {
               graphs: [],
               sources: {},
               refusedSources: {
                  [sourceID]: {
                     name: "s",
                     sourceID,
                     modelPath: "m.malloy",
                     tier: "database",
                     origin: "materialize",
                     reason,
                     message: "x",
                     freshness: { window: "1d", fallback },
                     ...(fallback === "refuse" ? { neverLive: true } : {}),
                  },
               },
            } as unknown as components["schemas"]["BuildPlan"],
         })[0];
      // One that a later plan can clear, and one that only a changed model does.
      for (const reason of ["address_unresolved", "reads_given"]) {
         const held = verdictOf("refuse", reason);
         expect(held.message).toBe(
            "Refused (409 SOURCE_REFUSED, load-table-unbuilt): x",
         );
         expect(held.readsThrough).toBeUndefined();
         const over = verdictOf("refuse", reason, true);
         expect(over.message).not.toContain("answered live");
         expect(over.message).toContain("read the table of `base`");
         expect(over.readsThrough?.sourceName).toBe("base");
         const live = verdictOf("live", reason);
         expect(live.message).toBe(
            "Not built, so queries on it are answered live: x",
         );
         expect(verdictOf("live", reason, true).readsThrough?.sourceName).toBe(
            "base",
         );
      }
      expect(verdictOf("refuse", "address_unresolved").fixes).toEqual([
         "Reload the package, or refresh its plan, once what the refusal names is cleared; or drop the annotation if the source is not meant to be materialized.",
      ]);
      expect(verdictOf("refuse", "reads_given").fixes).toEqual([
         'Remove what the refusal names, or set freshness.fallback="live" if its queries may run on the source\'s own database.',
      ]);
      // The connection holds no table: the declaration means nothing there.
      expect(verdictOf("refuse", "connection_cannot_hold_table").message).toBe(
         "Not built, so queries on it are answered live: x",
      );
   });

   it("gives a refused rollup the database tier", () => {
      const refused = (name: string, tier: string, origin?: string) => ({
         name,
         sourceID: `${name}@file:///pkg/m.preaggregate.malloy`,
         modelPath: "m.malloy",
         tier,
         ...(origin ? { origin } : {}),
         reason: "hidden_field",
         message: "x",
      });
      const verdicts = computeServeVerdicts({
         ...facts([]),
         plan: {
            graphs: [],
            sources: {},
            refusedSources: Object.fromEntries(
               [refused("in_db", "database", "rollup")].map((r) => [
                  r.sourceID,
                  r,
               ]),
            ),
         } as unknown as components["schemas"]["BuildPlan"],
      });
      expect(verdicts.map((v) => [v.sourceName, v.origin, v.tier])).toEqual([
         ["in_db", "rollup", "database"],
      ]);
   });

   it("gives a rollup over a stored base its own verdict, beside its base's", () => {
      // A `#(rollup)` is planned over the author's rows, so a stored base
      // does not leave its rollups out: each is a planned source, bound and
      // served on its own.
      const base = plan("daily");
      const rollup = plan("daily__rollup__category__1a2b3c4d", {
         origin: "rollup",
         preaggregate: {
            baseSourceName: "daily",
            grainDimensions: ["category"],
            measures: ["total"],
         } as unknown as PersistSourcePlan["preaggregate"],
      });
      const verdicts = computeServeVerdicts(
         facts([base, rollup], {
            boundEntityIds: new Set([
               "entity-daily",
               "entity-daily__rollup__category__1a2b3c4d",
            ]),
         }),
      );
      expect(
         verdicts.map((v) => [v.sourceName, v.origin, v.verdict, v.reason]),
      ).toEqual([
         ["daily", "materialize", "serves", undefined],
         ["daily__rollup__category__1a2b3c4d", "rollup", "serves", undefined],
      ]);
   });

   it("sends a planned source the bind refuses live, naming why", () => {
      const [verdict] = computeServeVerdicts(
         facts([plan("orders")], {
            refusedAtBind: () => "two models' rollups share this name",
         }),
      );
      expect(verdict).toMatchObject({ verdict: "live", reason: "refused" });
      expect(verdict.message).toContain("two models' rollups share this name");
   });

   it("says a bound table past its freshness window is not served", () => {
      const verdicts = computeServeVerdicts(
         facts([plan("orders"), plan("events")], {
            boundEntityIds: new Set(["entity-orders", "entity-events"]),
            freshEntityIds: new Set(["entity-events"]),
         }),
      );
      expect(verdicts.map((v) => [v.sourceName, v.verdict, v.reason])).toEqual([
         ["orders", "live", "stale"],
         ["events", "serves", undefined],
      ]);
   });

   // P13: a deployment the source cannot be written into is a publish
   // warning, and the source serves live.
   describe("deployment facts", () => {
      it("never calls a bound table unbuildable: what serves is reported as serving", () => {
         const [database] = computeServeVerdicts(
            facts([plan("orders")], {
               boundEntityIds: new Set(["entity-orders"]),
               connectionCanHoldTable: () => false,
            }),
         );
         expect(database.verdict).toBe("serves");
      });

      it("a database source on a connection that cannot hold a table is live, naming the connection", () => {
         const [v] = computeServeVerdicts(
            facts([plan("orders")], {
               connectionCanHoldTable: (name) => name !== "duckdb",
            }),
         );
         expect(v).toMatchObject({
            tier: "database",
            verdict: "live",
            reason: "connection_cannot_hold_table",
         });
         expect(v.message).toContain("'duckdb'");
         expect(v.fixes?.[0]).toContain("#(extract)");
      });

      it("never warns on a connection whose capability is unknown", () => {
         const [unknown] = computeServeVerdicts(
            facts([plan("orders")], {
               connectionCanHoldTable: () => undefined,
            }),
         );
         expect(unknown.verdict).toBe("awaiting_build");
      });
   });

   it("is empty for a package that materializes nothing", () => {
      expect(computeServeVerdicts({ ...facts([]), plan: null })).toEqual([]);
   });
});

describe("reachableSourceIDs", () => {
   it("collects every sourceID and referenceID in a structure, joins included, once", () => {
      const joined = { type: "table", sourceID: "dim@b", fields: [] };
      const root = {
         type: "query_source",
         sourceID: "fact@a",
         referenceID: "base@a",
         fields: [{ ...joined, join: "one" }],
      };
      // A cycle, as compiled structures can share nodes.
      (root as Record<string, unknown>).self = root;
      expect([...reachableSourceIDs([root])].sort()).toEqual([
         "base@a",
         "dim@b",
         "fact@a",
      ]);
   });

   // A source no model's copy reads, as the facade's outcome reports it.
   const NOT_READ = {
      serves: false,
      notServedIn: [{ model: "m.malloy", reasons: ["compile_failed"] }],
   };

   it("judges a #(materialize) and a #(materialize) source alike when no copy reads its table", () => {
      const judged = (materialize: "serves" | undefined) =>
         computeServeVerdicts(
            facts([plan("orders")], {
               boundEntityIds: new Set(["entity-orders"]),
               materialize: () => materialize,
               servedCopyOutcome: () => NOT_READ,
            }),
         )[0];
      const shape = (v: ReturnType<typeof judged>) => ({
         verdict: v.verdict,
         reason: v.reason,
         notServedIn: v.notServedIn,
      });
      expect(shape(judged("serves"))).toEqual(shape(judged(undefined)));
      expect(shape(judged(undefined))).toEqual({
         verdict: "live",
         reason: "served_copy",
         notServedIn: NOT_READ.notServedIn,
      });
   });

   it("says what each unwarned reason means, and points at a warning only when one names a reason", () => {
      const judged = (reasons: string[]) =>
         computeServeVerdicts(
            facts([plan("orders")], {
               boundEntityIds: new Set(["entity-orders"]),
               materialize: () => undefined,
               servedCopyOutcome: () => ({
                  serves: false,
                  notServedIn: [{ model: "m.malloy", reasons }],
               }),
            }),
         )[0];
      const ungrafted = judged(["inherited_gate"]);
      expect(ungrafted).toMatchObject({
         verdict: "live",
         reason: "served_copy",
      });
      expect(ungrafted.message).toContain("answered live, under that gate");
      expect(ungrafted.message).not.toContain("whose own table answers");
      expect(ungrafted.message).not.toContain("warning");
      expect(ungrafted.message).not.toContain("Publisher defect");
      expect(ungrafted.fixes).toEqual([
         "Declare the gate on the source itself, so the served copy keeps it where it serves the source from its table.",
      ]);
      const byDesign = judged(["through_base"]);
      expect(byDesign.message).toContain("by design");
      expect(byDesign.message).not.toContain("Publisher defect");
      expect(judged(["not_rerooted"]).message).toContain("Publisher defect");
      expect(judged(["column_types"]).message).toContain(
         "served-copy-not-served warning on each model says why",
      );
   });

   it("keeps a source another model serves serves, naming the models that do not", () => {
      const v = computeServeVerdicts(
         facts([plan("orders")], {
            boundEntityIds: new Set(["entity-orders"]),
            materialize: () => undefined,
            servedCopyOutcome: () => ({ ...NOT_READ, serves: true }),
         }),
      )[0];
      expect(v).toMatchObject({
         verdict: "serves",
         notServedIn: NOT_READ.notServedIn,
      });
   });

   it("judges a #(materialize) source by the served copy", () => {
      // Its table is in the source's own connection, and only the served
      // copy reads it.
      const verdictWith = (
         state: "serves" | "off" | "not_served",
         bound = new Set(["entity-orders"]),
      ) =>
         computeServeVerdicts(
            facts([plan("orders")], {
               boundEntityIds: bound,
               materialize: () => (state === "not_served" ? "serves" : state),
               servedCopyOutcome: () =>
                  state === "not_served" ? NOT_READ : undefined,
            }),
         )[0];
      expect(verdictWith("serves")).toMatchObject({ verdict: "serves" });
      expect(verdictWith("serves").message).toContain("served copy");
      expect(verdictWith("not_served")).toMatchObject({
         verdict: "live",
         reason: "served_copy",
      });
      expect(verdictWith("serves", new Set())).toMatchObject({
         verdict: "awaiting_build",
      });
      // Two causes, two names: the served copy is off, against a bound
      // table no served copy re-roots. Its fix names no storage setting.
      expect(verdictWith("off")).toMatchObject({
         verdict: "live",
         reason: "materialization_off",
      });
      expect(JSON.stringify(verdictWith("off"))).not.toContain(
         "PERSIST_STORAGE_MODE",
      );
   });
});
