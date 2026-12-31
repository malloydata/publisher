// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { accessPathOf } from "../../governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import {
   readPreparedQuery,
   resolveStructRefSource,
} from "../../model/ir/prepared_query";
import {
   buildQueryPath as buildQueryPathWithOrigins,
   MAX_NOT_CONSIDERED,
   type MaterializedTableCatalog,
   type PlannedTable,
   type QueryPathInput,
   queryShapeOf,
   type ServedCopyTable,
   type LiveTableVerdict,
} from "./query_path";
import { verdictReasonFacts } from "./serve_verdict";
import { sourceChain } from "../text/source_map";

/**
 * The report with every `origin`, and each candidate's name, set aside: the
 * cases below pin what each table's kind, outcome and reason are; `origin`
 * and the name have cases of their own ("names each table's origin", "names
 * each candidate's source").
 */
function buildQueryPath(
   ...args: Parameters<typeof buildQueryPathWithOrigins>
): ReturnType<typeof buildQueryPathWithOrigins> {
   return JSON.parse(
      JSON.stringify(
         buildQueryPathWithOrigins(...args),
         function (this: object, k: string, v: unknown) {
            if (k === "origin") return undefined;
            const candidate = "outcome" in this;
            return candidate && (k === "sourceName" || k === "grain")
               ? undefined
               : v;
         },
      ),
   );
}

const shape = {
   sourceName: "daily",
   groupedBy: ["region"],
   filteredBy: [],
   measures: ["total"],
};

const planned = (
   name: string,
   origin: PlannedTable["origin"] = "materialize",
): PlannedTable => ({
   sourceID: `${name}@file:///m.malloy`,
   name,
   sourceEntityId: `id_${name}`,
   origin,
});

function catalog(
   tables: PlannedTable[],
   bound: Record<string, string> = {},
): MaterializedTableCatalog {
   return {
      planned: new Map(tables.map((t) => [t.sourceID, t])),
      bound: Object.fromEntries(
         Object.entries(bound).map(([id, tableName]) => [id, { tableName }]),
      ),
   };
}

const storageOf = (name: string): ServedCopyTable => ({
   sourceName: name,
   sourceIDs: [`${name}@file:///m.malloy`],
   origin: "materialize",
   tablePath: `lake.t_${name}`,
});

function input(overrides: Partial<QueryPathInput>): QueryPathInput {
   return {
      shape,
      chain: ["daily@file:///m.malloy", "orders@file:///m.malloy"],
      catalog: undefined,
      storage: { all: [], fresh: [] },
      rollups: [],
      considered: [],
      chains: new Map(),
      ...overrides,
   };
}

describe("a table the plan refused to build before it had an address", () => {
   const DETAIL = "This table is not built: the package's warnings say why.";
   const at = (name: string) => `${name}@file:///m.malloy`;
   const refused = {
      outcome: "skipped" as const,
      reason: "REFUSED" as const,
      detail: DETAIL,
   };
   type Refusals = NonNullable<MaterializedTableCatalog["refused"]>;
   const withRefusals = (
      entries: [string, Omit<ReturnType<Refusals["get"]> & {}, "tier">][],
      tables: PlannedTable[] = [],
      bound: Record<string, string> = {},
   ): MaterializedTableCatalog => ({
      ...catalog(tables, bound),
      refused: new Map(
         entries.map(([id, t]) => [id, { tier: "database" as const, ...t }]),
      ),
   });

   it("names a stored source with no tableId, and its name only when the caller may see it", () => {
      const refusals = withRefusals([
         [at("daily"), { name: "daily", origin: "materialize" }],
      ]);
      const report = buildQueryPathWithOrigins(input({ catalog: refusals }));
      expect(report).toEqual({
         query: shape,
         servedBy: { kind: "live" },
         considered: [
            {
               kind: "materialized",
               origin: "materialize",
               sourceName: "daily",
               ...refused,
            },
         ],
         notConsidered: [],
         warnings: [],
      });
      const hidden = buildQueryPathWithOrigins(
         input({ catalog: refusals, isVisibleSource: () => false }),
      );
      expect(hidden.considered).toEqual([
         { kind: "materialized", origin: "materialize", ...refused },
      ]);
      expect(accessPathOf(report)?.considered).toEqual([
         {
            kind: "materialized",
            outcome: "skipped",
            reason: "REFUSED",
         },
      ]);
   });

   it("is listed after the table of the source's base, which answered", () => {
      const report = buildQueryPath(
         input({
            catalog: withRefusals(
               [[at("daily"), { name: "daily", origin: "materialize" }]],
               [planned("orders")],
               { id_orders: "orders_built" },
            ),
            databaseRead: new Set(["id_orders"]),
         }),
      );
      expect(report.servedBy.tableId).toBe("id_orders");
      expect(report.considered).toEqual([
         { tableId: "id_orders", kind: "materialized", outcome: "used" },
         { kind: "materialized", ...refused },
      ]);
   });

   it("is not listed for a source off the chain, nor for an extract, nor beside its planned table", () => {
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("orders")]),
               refused: new Map([
                  [at("other"), { name: "other", tier: "database" }],
                  [at("daily"), { name: "daily", tier: "extract" }],
                  [at("orders"), { name: "orders", tier: "database" }],
               ]),
            },
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_orders",
            kind: "materialized",
            outcome: "skipped",
            reason: "NOT_BUILT",
         },
      ]);
   });

   it("names a rollup by its base and grain, this model's own when several share the name", () => {
      const companion = (file: string) =>
         `r@file:///${file}.preaggregate.malloy`;
      const rollup = {
         rollupSourceName: "r",
         baseSourceName: "orders",
         baseSourceID: at("orders"),
         grain: ["region"],
      };
      const considered = (files: string[]) =>
         buildQueryPathWithOrigins(
            input({
               modelPath: "m.malloy",
               rollups: [rollup],
               catalog: withRefusals(
                  files.map((modelPath) => [
                     companion(modelPath),
                     { name: "r", origin: "rollup", modelPath },
                  ]),
               ),
            }),
         ).considered;
      const entry = {
         kind: "rollup" as const,
         origin: "rollup" as const,
         sourceName: "orders",
         grain: ["region"],
         ...refused,
      };
      expect(considered(["a.malloy"])).toEqual([entry]);
      expect(considered(["a.malloy", "m.malloy"])).toEqual([entry]);
      expect(considered(["a.malloy", "b.malloy"])).toEqual([]);
   });

   it("lists a source once for its measures refused before a rollup was planned", () => {
      const companion = "file:///m.malloy.preaggregate.malloy";
      const report = buildQueryPathWithOrigins(
         input({
            catalog: withRefusals([
               [
                  `orders.n@${companion}`,
                  { name: "orders.n", origin: "rollup" },
               ],
               [
                  `orders.m@${companion}`,
                  { name: "orders.m", origin: "rollup" },
               ],
               // Another source's, and a source of the same name elsewhere.
               [`other.n@${companion}`, { name: "other.n", origin: "rollup" }],
               [
                  "daily.n@file:///z.malloy.preaggregate.malloy",
                  { name: "daily.n", origin: "rollup" },
               ],
            ]),
         }),
      );
      expect(report.considered).toEqual([
         {
            kind: "rollup",
            origin: "rollup",
            sourceName: "orders",
            ...refused,
         },
      ]);
   });

   it("names the persisted view or named query the query calls", () => {
      const view = { built: false, stale: false, refused: true };
      expect(buildQueryPath(input({ view })).considered).toEqual([
         { kind: "view", ...refused },
      ]);
      expect(
         buildQueryPath(input({ view: { ...view, kind: "query" } })).considered,
      ).toEqual([{ kind: "query", ...refused }]);
   });
});

describe("buildQueryPath", () => {
   it("answers live, considering nothing, for a source with no table", () => {
      expect(buildQueryPath(input({}))).toEqual({
         query: shape,
         servedBy: { kind: "live" },
         considered: [],
         notConsidered: [],
         warnings: [],
      });
   });

   it("names a served-copy decline for a left-out stored column against that column's table only", () => {
      // Two database `#(materialize)` tables on the chain, neither read by the
      // run; the served copy declined for a column only `daily`'s table
      // leaves out.
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily"), planned("orders")], {
               id_daily: "daily_built",
               id_orders: "orders_built",
            }),
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  code: "served_copy_column_left_out",
                  callerDetail: "no cast reads column `n` as declared",
                  tableIds: ["id_daily"],
               },
            ],
         }),
      );
      expect(report.servedBy).toEqual({ kind: "live" });
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "MISSING_FIELD",
            detail: "no cast reads column `n` as declared",
         },
      ]);
   });

   it("names a left-out stored column, not NOT_BUILT, for a table the served copy read that this report's catalog does not list as bound", () => {
      // The served copy re-rooted onto `daily`'s built table and declined
      // for a column it leaves out; the catalog the report reads has no
      // entry for that table.
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily"), planned("orders")]),
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  code: "served_copy_column_left_out",
                  callerDetail: "no cast reads column `n` as declared",
                  tableIds: ["id_daily"],
               },
            ],
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "MISSING_FIELD",
            detail: "no cast reads column `n` as declared",
         },
         {
            tableId: "id_orders",
            kind: "materialized",
            outcome: "skipped",
            reason: "NOT_BUILT",
         },
      ]);
   });

   it("names a gate the served copy could not keep against the queried source's own database table", () => {
      // Two database `#(materialize)` tables on the chain, the queried source's
      // own nearest; the served copy was skipped for the query's gate.
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily"), planned("orders")], {
               id_daily: "daily_built",
               id_orders: "orders_built",
            }),
            considered: [
               { kind: "served", outcome: "skipped", reason: "row_level_gate" },
            ],
         }),
      );
      expect(report.servedBy).toEqual({ kind: "live" });
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "ROW_LEVEL_GATE",
         },
      ]);
   });

   it("names each table's origin: the mechanism that declared it, beside its kind", () => {
      const daily = storageOf("daily");
      const tables = [planned("daily", "materialize"), planned("orders")];
      const report = buildQueryPathWithOrigins(
         input({
            catalog: catalog(tables, { id_orders: "orders_built" }),
            storage: { all: [daily], fresh: [daily] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [daily],
         }),
      );
      // The plan's origin wins over the binding's for one table.
      expect(report.servedBy).toMatchObject({
         kind: "materialized",
         origin: "materialize",
         tier: "database",
      });
      expect(report.considered[0]).toMatchObject({
         tableId: "id_daily",
         origin: "materialize",
      });
      const query = buildQueryPathWithOrigins(
         input({
            view: {
               kind: "query",
               tableId: "id_q",
               built: true,
               stale: false,
            },
            considered: [{ kind: "query", outcome: "used" }],
         }),
      );
      expect(query.servedBy).toMatchObject({ kind: "query", origin: "query" });
      // A live answer names no origin.
      expect(buildQueryPathWithOrigins(input({})).servedBy).toEqual({
         kind: "live",
      });
   });

   it("skips every applicable table behind a row-level gate as ROW_LEVEL_GATE", () => {
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily")]),
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
         }),
      );
      expect(report.servedBy).toEqual({ kind: "live" });
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "ROW_LEVEL_GATE",
         },
      ]);
   });

   it("reads a persisted query's table off the query leg's decision", () => {
      const report = buildQueryPath(
         input({
            view: {
               kind: "query",
               tableId: "id_q",
               built: true,
               stale: false,
            },
            considered: [
               {
                  kind: "query",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  code: "view_missing_field",
               },
            ],
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_q",
            kind: "query",
            outcome: "skipped",
            reason: "MISSING_FIELD",
         },
      ]);
   });

   it("lists the served copy's tables first, and another database table only when none answered", () => {
      const daily = storageOf("daily");
      const tables = [planned("daily"), planned("orders")];
      const answered = buildQueryPath(
         input({
            catalog: catalog(tables, { id_orders: "orders_built" }),
            storage: { all: [daily], fresh: [daily] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [daily],
         }),
      );
      expect(answered.considered).toEqual([
         { tableId: "id_daily", kind: "materialized", outcome: "used" },
      ]);

      const missed = buildQueryPath(
         input({
            catalog: catalog(tables, { id_orders: "orders_built" }),
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  detail: "no field x",
               },
            ],
            databaseRead: new Set(["id_orders"]),
         }),
      );
      expect(missed.servedBy).toEqual({
         kind: "materialized",
         tableId: "id_orders",
         tier: "database",
      });
      expect(missed.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            // The compiler's own message stays in the logs.
            reason: "MISSING_FIELD",
         },
         { tableId: "id_orders", kind: "materialized", outcome: "used" },
      ]);
   });

   it("reports a served-copy decline of a #(materialize) table under its most accurate reason", () => {
      const daily = storageOf("daily");
      const skipFor = (code: string | undefined, withShape: boolean) =>
         buildQueryPath(
            input({
               catalog: catalog([planned("daily")]),
               storage: { all: [daily], fresh: [daily] },
               servedCopyTables: new Set([daily.tablePath]),
               considered: [
                  {
                     kind: "served",
                     outcome: "skipped",
                     reason: "does_not_answer",
                     ...(code ? { code } : {}),
                  },
                  // The serve shape was tried for another table; its reason
                  // is not this table's.
                  ...(withShape
                     ? [
                          {
                             kind: "served" as const,
                             outcome: "skipped" as const,
                             reason: "does_not_answer" as const,
                          },
                       ]
                     : []),
               ],
            }),
         ).considered[0];
      type Candidate = ReturnType<typeof buildQueryPath>["considered"][number];
      const row = (reason: NonNullable<Candidate["reason"]>): Candidate => ({
         tableId: "id_daily",
         kind: "materialized",
         outcome: "skipped",
         reason,
      });
      for (const withShape of [false, true]) {
         expect(skipFor("served_copy_time_zone", withShape)).toEqual(
            row("TIME_ZONE"),
         );
         expect(skipFor("served_copy_not_served", withShape)).toEqual(
            row("SERVED_COPY"),
         );
         expect(skipFor("served_copy_opt_out", withShape)).toEqual(
            row("OPTED_OUT"),
         );
         // A query that does not compile against the table: a field it lacks.
         expect(skipFor(undefined, withShape)).toEqual(row("MISSING_FIELD"));
      }
   });

   it("names a served-copy comparison decline as COMPARISON_SEMANTICS, with its comparison", () => {
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily"), planned("orders")], {
               id_daily: "daily_built",
               id_orders: "orders_built",
            }),
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  code: "served_copy_filter_comparison",
                  callerDetail:
                     "the query filters on `region`, which a stored table does not compare as its source does: how its source compares the string could not be read",
                  tableIds: ["id_daily"],
                  comparison: {
                     field: "region",
                     compare: "unread",
                     why: "strings_unread",
                  },
               },
            ],
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "COMPARISON_SEMANTICS",
            detail:
               "the query filters on `region`, which a stored table does not compare as its source does: how its source compares the string could not be read",
            comparison: {
               field: "region",
               compare: "unread",
               why: "strings_unread",
            },
         },
      ]);
   });

   it("maps every leg's decline code to one public reason and caller detail", () => {
      type Candidate = ReturnType<typeof buildQueryPath>["considered"][number];
      const pick = (c: Candidate | undefined) =>
         c && {
            reason: c.reason,
            ...(c.detail ? { detail: c.detail } : {}),
         };
      const declined = (
         kind: "served" | "rollup" | "view",
         code: string | undefined,
      ) => ({
         kind,
         outcome: "skipped" as const,
         reason: "does_not_answer" as const,
         ...(code ? { code, callerDetail: "why, in the caller's terms" } : {}),
      });
      const daily = storageOf("daily");
      const served = (code: string | undefined) =>
         pick(
            buildQueryPath(
               input({
                  catalog: catalog([planned("daily")]),
                  storage: { all: [daily], fresh: [daily] },
                  servedCopyTables: new Set([daily.tablePath]),
                  considered: [declined("served", code)],
               }),
            ).considered[0],
         );
      const rollup = (code: string | undefined) =>
         pick(
            buildQueryPath(
               input({
                  catalog: catalog([planned("orders_rollup", "rollup")], {
                     id_orders_rollup: "rollup_t",
                  }),
                  rollups: [
                     {
                        rollupSourceName: "orders_rollup",
                        baseSourceName: "orders",
                        baseSourceID: "orders@file:///m.malloy",
                     },
                  ],
                  considered: [declined("rollup", code)],
               }),
            ).considered[0],
         );
      const view = (code: string | undefined) =>
         pick(
            buildQueryPath(
               input({
                  view: {
                     tableId: "id_view",
                     built: true,
                     stale: false,
                  },
                  considered: [declined("view", code)],
               }),
            ).considered[0],
         );
      const detail = "why, in the caller's terms";
      const seen: Record<string, unknown> = {
         served_copy_time_zone: served("served_copy_time_zone"),
         served_copy_not_served: served("served_copy_not_served"),
         served_copy_opt_out: served("served_copy_opt_out"),
         served_copy_count_semantics: served("served_copy_count_semantics"),
         served_copy_joined_annotations: served(
            "served_copy_joined_annotations",
         ),
         served_copy_pair_shape: served("served_copy_pair_shape"),
         served_copy_pair_parent_only: served("served_copy_pair_parent_only"),
         served_unknown: served("served_copy_something_new"),
         served_unexplained: served(undefined),
         rollup_grain_too_coarse: rollup("rollup_grain_too_coarse"),
         rollup_missing_field: rollup("rollup_missing_field"),
         rollup_count_semantics: rollup("rollup_count_semantics"),
         rollup_time_zone: rollup("rollup_time_zone"),
         rollup_not_built: rollup("rollup_not_built"),
         rollup_row_level_gate: rollup("rollup_row_level_gate"),
         rollup_unexplained: rollup(undefined),
         view_missing_field: view("view_missing_field"),
         view_shape_mismatch: view("view_shape_mismatch"),
         view_not_built: view("view_not_built"),
         view_stale: view("view_stale"),
         view_unexplained: view(undefined),
      };
      expect(seen).toEqual({
         served_copy_time_zone: { reason: "TIME_ZONE", detail },
         served_copy_not_served: {
            reason: "SERVED_COPY",
            detail,
         },
         served_copy_opt_out: { reason: "OPTED_OUT", detail },
         served_copy_count_semantics: { reason: "COUNT_SEMANTICS", detail },
         served_copy_joined_annotations: { reason: "MISSING_FIELD", detail },
         served_copy_pair_shape: { reason: "COUNT_SEMANTICS", detail },
         served_copy_pair_parent_only: { reason: "COUNT_SEMANTICS", detail },
         served_unknown: { reason: "MISSING_FIELD", detail },
         served_unexplained: { reason: "MISSING_FIELD" },
         rollup_grain_too_coarse: { reason: "GRAIN_TOO_COARSE", detail },
         rollup_missing_field: { reason: "MISSING_FIELD", detail },
         rollup_count_semantics: { reason: "COUNT_SEMANTICS", detail },
         rollup_time_zone: { reason: "TIME_ZONE", detail },
         rollup_not_built: { reason: "NOT_BUILT", detail },
         rollup_row_level_gate: { reason: "ROW_LEVEL_GATE", detail },
         rollup_unexplained: { reason: "MISSING_FIELD" },
         view_missing_field: { reason: "MISSING_FIELD", detail },
         view_shape_mismatch: { reason: "SHAPE_MISMATCH", detail },
         view_not_built: { reason: "NOT_BUILT", detail },
         view_stale: { reason: "STALE", detail },
         view_unexplained: { reason: "MISSING_FIELD" },
      });
   });

   it("names a served copy answer's table even when the chain does not place it", () => {
      const other = storageOf("other");
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("other")]),
            storage: { all: [other], fresh: [other] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [other],
         }),
      );
      expect(report.servedBy).toEqual({
         kind: "materialized",
         tableId: "id_other",
         tier: "database",
      });
   });

   it("names the database table the run read from the manifest, whatever the SQL says", () => {
      const tables = catalog([planned("daily"), planned("orders")], {
         id_daily: "daily_t",
         id_orders: "orders_t",
      });
      // Bound, fresh and not read: not reported as tried.
      const unread = buildQueryPath(
         input({ catalog: tables, databaseRead: new Set() }),
      );
      expect(unread.servedBy).toEqual({ kind: "live" });
      expect(unread.considered).toEqual([]);
      // The run substituted orders' table (daily's own is not in the manifest
      // it read), so orders answered.
      const read = buildQueryPath(
         input({ catalog: tables, databaseRead: new Set(["id_orders"]) }),
      );
      expect(read.servedBy).toEqual({
         kind: "materialized",
         tableId: "id_orders",
         tier: "database",
      });
   });

   it("marks the answer stale when a table that answered is past its window and within its bound", () => {
      const tables = catalog([planned("daily"), planned("orders")], {
         id_daily: "daily_t",
         id_orders: "orders_t",
      });
      const report = buildQueryPath(
         input({
            catalog: tables,
            databaseRead: new Set(["id_orders"]),
            staleTables: new Set(["id_orders"]),
         }),
      );
      expect(report.servedBy).toEqual({
         kind: "materialized",
         tableId: "id_orders",
         tier: "database",
         stale: true,
      });
      // The access record keeps the marker.
      expect(accessPathOf(report)?.servedBy.stale).toBe(true);
      const fresh = buildQueryPath(
         input({ catalog: tables, databaseRead: new Set(["id_orders"]) }),
      );
      expect(fresh.servedBy.stale).toBeUndefined();
      expect(accessPathOf(fresh)?.servedBy.stale).toBeUndefined();
   });

   it("marks the answer stale when a joined table it read is past its window, though the table that answered is fresh", () => {
      const tables = catalog([planned("orders"), planned("regions")], {
         id_orders: "orders_t",
         id_regions: "regions_t",
      });
      const report = buildQueryPath(
         input({
            catalog: tables,
            chain: ["orders@file:///m.malloy"],
            databaseRead: new Set(["id_orders", "id_regions"]),
            staleTables: new Set(["id_regions"]),
         }),
      );
      expect(report.servedBy).toEqual({
         kind: "materialized",
         tableId: "id_orders",
         tier: "database",
         stale: true,
      });
      expect(accessPathOf(report)?.servedBy.stale).toBe(true);
      // A failed stored read answered live: nothing it named was read.
      const failed = buildQueryPath(
         input({
            catalog: tables,
            chain: ["orders@file:///m.malloy"],
            databaseRead: new Set(["id_regions"]),
            staleTables: new Set(["id_regions"]),
            runFailed: true,
         }),
      );
      expect(failed.servedBy.stale).toBeUndefined();
   });

   it("marks a served copy answer stale when a second table it read is past its window", () => {
      const daily = storageOf("daily");
      const orders = storageOf("orders");
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily"), planned("orders")]),
            storage: { all: [daily, orders], fresh: [daily, orders] },
            considered: [{ kind: "served", outcome: "used" }],
            chain: ["daily@file:///m.malloy"],
            storageTablesRead: [daily, orders],
            staleTables: new Set(["id_orders"]),
         }),
      );
      expect(report.servedBy).toMatchObject({
         kind: "materialized",
         tableId: "id_daily",
         stale: true,
      });
   });

   it("names each candidate's source, and a rollup's grain, unless the caller cannot list the source", () => {
      const byRegion = planned("orders_by_region", "rollup");
      const byDay = planned("orders_by_day", "rollup");
      const orders = planned("orders");
      const report = (isVisibleSource?: (name: string) => boolean) =>
         buildQueryPathWithOrigins(
            input({
               catalog: catalog([byRegion, byDay, orders], {
                  id_orders_by_region: "r_t",
                  id_orders_by_day: "d_t",
                  id_orders: "o_t",
               }),
               rollups: [
                  {
                     rollupSourceName: "orders_by_region",
                     baseSourceName: "orders",
                     baseSourceID: "orders@file:///m.malloy",
                     grain: ["region"],
                     variant: true,
                  },
                  {
                     rollupSourceName: "orders_by_day",
                     baseSourceName: "orders",
                     baseSourceID: "orders@file:///m.malloy",
                     grain: ["region", "order_day"],
                     variant: true,
                  },
               ],
               considered: [
                  {
                     kind: "rollup",
                     outcome: "skipped",
                     reason: "does_not_answer",
                     code: "rollup_missing_field",
                     members: {
                        orders_by_region: { code: "rollup_missing_field" },
                        orders_by_day: { code: "rollup_grain_too_coarse" },
                     },
                  },
               ],
               // The source's own database table answered.
               databaseRead: new Set(["id_orders"]),
               ...(isVisibleSource ? { isVisibleSource } : {}),
            }),
         ).considered;
      const seen = report();
      expect(seen).toContainEqual(
         expect.objectContaining({
            tableId: "id_orders_by_region",
            sourceName: "orders",
            grain: ["region"],
            reason: "MISSING_FIELD",
         }),
      );
      expect(seen).toContainEqual(
         expect.objectContaining({
            tableId: "id_orders_by_day",
            sourceName: "orders",
            grain: ["region", "order_day"],
            reason: "GRAIN_TOO_COARSE",
         }),
      );
      // A materialized source's table: its source, and no grain.
      const own = seen.find((c) => c.tableId === "id_orders");
      expect(own?.outcome).toBe("used");
      expect(own?.sourceName).toBe("orders");
      expect(own?.grain).toBeUndefined();
      // A source hidden from the caller is never named.
      for (const c of report((name) => name !== "orders")) {
         expect(c.sourceName).toBeUndefined();
         expect(c.grain).toBeUndefined();
      }

      // A row-level gate's skip never names what the gate reads: no grain.
      const gated = buildQueryPathWithOrigins(
         input({
            catalog: catalog([byRegion], { id_orders_by_region: "r_t" }),
            rollups: [
               {
                  rollupSourceName: "orders_by_region",
                  baseSourceName: "orders",
                  baseSourceID: "orders@file:///m.malloy",
                  grain: ["region"],
                  variant: true,
               },
            ],
            considered: [
               { kind: "rollup", outcome: "skipped", reason: "row_level_gate" },
            ],
         }),
      ).considered[0];
      expect(gated).toMatchObject({
         reason: "ROW_LEVEL_GATE",
         sourceName: "orders",
      });
      expect(gated?.grain).toBeUndefined();
      // Nor when a serve verdict says every entry point gates it.
      const verdictGated = buildQueryPathWithOrigins(
         input({
            catalog: {
               ...catalog([byRegion]),
               liveVerdicts: new Map([
                  [
                     "database:id_orders_by_region",
                     { reason: "row_level_gate", sourceName: "orders" },
                  ],
               ]),
            },
            rollups: [
               {
                  rollupSourceName: "orders_by_region",
                  baseSourceName: "orders",
                  baseSourceID: "orders@file:///m.malloy",
                  grain: ["region"],
                  variant: true,
               },
            ],
         }),
      ).considered[0];
      expect(verdictGated).toMatchObject({
         reason: "ROW_LEVEL_GATE",
         sourceName: "orders",
      });
      expect(verdictGated?.grain).toBeUndefined();
   });

   it("maps a rollup coverage refusal to COUNT_SEMANTICS, or MISSING_FIELD past the rollup's fields", () => {
      const rollup = planned("orders_rollup", "rollup");
      const base = {
         catalog: catalog([rollup], { id_orders_rollup: "rollup_t" }),
         rollups: [
            {
               rollupSourceName: "orders_rollup",
               baseSourceName: "orders",
               baseSourceID: "orders@file:///m.malloy",
            },
         ],
      };
      const skipFor = (code: string | undefined) =>
         buildQueryPath(
            input({
               ...base,
               considered: [
                  {
                     kind: "rollup",
                     outcome: "skipped",
                     reason: "does_not_answer",
                     // Internal text, which never decides the reason.
                     detail: "orders_rollup: reaches past, or not",
                     ...(code
                        ? { code, callerDetail: "aggregate count()" }
                        : {}),
                  },
               ],
            }),
         ).considered[0];
      expect(skipFor("rollup_count_semantics")).toMatchObject({
         reason: "COUNT_SEMANTICS",
         detail: "aggregate count()",
      });
      expect(skipFor("rollup_missing_field")?.reason).toBe("MISSING_FIELD");
      // Unexplained (a compile error): MISSING_FIELD, and no detail at all.
      expect(skipFor(undefined)).toEqual({
         tableId: "id_orders_rollup",
         kind: "rollup",
         outcome: "skipped",
         reason: "MISSING_FIELD",
      });
   });

   it("reports a run-time served copy failure without its error text", () => {
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: catalog([planned("daily")]),
            storage: { all: [daily], fresh: [daily] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [daily],
            runFailed: true,
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "READ_FAILED",
         },
      ]);
   });

   it("never names a served copy's table by its physical path", () => {
      // The plan failed to compute: the binding has no content address.
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: catalog([]),
            storage: { all: [daily], fresh: [daily] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [daily],
         }),
      );
      expect(report.servedBy).toEqual({
         kind: "materialized",
         tier: "database",
      });
      expect(report.considered).toEqual([]);
      expect(JSON.stringify(report)).not.toContain("lake.t_daily");
   });

   it("matches a rollup to its own model's plan, and names none when ambiguous", () => {
      const rollupIn = (modelPath: string, id: string): PlannedTable => ({
         sourceID: `orders_rollup@file:///${modelPath}#preaggregate`,
         name: "orders_rollup",
         sourceEntityId: id,
         origin: "rollup",
         modelPath,
      });
      const rollups = [
         {
            rollupSourceName: "orders_rollup",
            baseSourceName: "orders",
            baseSourceID: "orders@file:///m.malloy",
         },
      ];
      const tables = catalog(
         [rollupIn("a.malloy", "id_a"), rollupIn("b.malloy", "id_b")],
         { id_a: "rollup_a", id_b: "rollup_b" },
      );
      const ownModel = buildQueryPath(
         input({ modelPath: "b.malloy", catalog: tables, rollups }),
      );
      // Not routed to (no rollup decision): only its NOT_BUILT state would
      // show; it is bound, so nothing is listed, but nearby lookups use b's.
      expect(
         buildQueryPath(
            input({
               modelPath: "b.malloy",
               catalog: tables,
               rollups,
               considered: [{ kind: "rollup", outcome: "used" }],
               rollupMember: "orders_rollup",
            }),
         ).servedBy,
      ).toEqual({ kind: "rollup", tableId: "id_b", tier: "database" });
      expect(ownModel.considered).toEqual([]);
      // A third model with the same name: ambiguous, so no table is named.
      expect(
         buildQueryPath(
            input({
               modelPath: "c.malloy",
               catalog: tables,
               rollups,
               considered: [{ kind: "rollup", outcome: "used" }],
               rollupMember: "orders_rollup",
            }),
         ).servedBy,
      ).toEqual({ kind: "live" });
   });

   it("never names a source the caller cannot see among the nearby tables", () => {
      const hidden = planned("orders_pii");
      const shown = planned("orders_public");
      const chains = new Map([
         [hidden.sourceID, [hidden.sourceID, "orders@file:///m.malloy"]],
         [shown.sourceID, [shown.sourceID, "orders@file:///m.malloy"]],
      ]);
      const report = buildQueryPath(
         input({
            catalog: catalog([hidden, shown]),
            chains,
            isVisibleSource: (name) => name !== "orders_pii",
         }),
      );
      expect(report.notConsidered.map((n) => n.sourceName)).toEqual([
         "orders_public",
      ]);
   });

   it("lists at most ten nearby tables, nearest first", () => {
      const tables = Array.from({ length: 12 }, (_, i) =>
         planned(`below_${String(i).padStart(2, "0")}`),
      );
      const chains = new Map(
         tables.map((t, i) => [
            t.sourceID,
            [
               t.sourceID,
               ...(i % 2 ? ["mid@file:///m.malloy"] : []),
               "daily@file:///m.malloy",
            ],
         ]),
      );
      const report = buildQueryPath(
         input({ catalog: catalog(tables), chains }),
      );
      expect(report.notConsidered).toHaveLength(MAX_NOT_CONSIDERED);
      // Direct extensions (distance 1) before the ones a level further down.
      expect(report.notConsidered.slice(0, 6).map((n) => n.sourceName)).toEqual(
         [
            "below_00",
            "below_02",
            "below_04",
            "below_06",
            "below_08",
            "below_10",
         ],
      );
      expect(new Set(report.notConsidered.map((n) => n.relationship))).toEqual(
         new Set(["below"]),
      );
   });
});

describe("buildQueryPath, reading the serve verdicts", () => {
   const verdicts = (entries: Record<string, LiveTableVerdict>) =>
      new Map(Object.entries(entries));
   const sentence = (reason: LiveTableVerdict["reason"]) =>
      verdictReasonFacts(reason).callerMessage;

   it.each([
      ["refused", "REFUSED"],
      ["unreachable", "UNREACHABLE"],
      ["connection_cannot_hold_table", "CONNECTION_CANNOT_HOLD_TABLE"],
      ["materialization_off", "MATERIALIZATION_OFF"],
      ["incompatible", "INCOMPATIBLE"],
      ["contract_missing", "CONTRACT_MISSING"],
      ["row_level_gate", "ROW_LEVEL_GATE"],
      ["served_copy", "SERVED_COPY"],
      ["stale", "STALE"],
      ["manifest_unread", "NOT_BUILT"],
   ] as const)("gives the %s verdict the reason %s", (verdict, reason) => {
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": { reason: verdict, sourceName: "daily" },
               }),
            },
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason,
            detail: sentence(verdict),
         },
      ]);
      // The warning keeps the verdict's own word.
      expect(report.warnings?.map((w) => w.code)).toEqual([verdict]);
   });

   it("lets a table's verdict explain a served-copy decline, and the queried source's own never", () => {
      const daily = storageOf("daily");
      const skipOf = (
         code: string,
         of: Partial<MaterializedTableCatalog>,
      ): unknown =>
         buildQueryPath(
            input({
               chain: ["daily@file:///m.malloy"],
               catalog: { ...catalog([planned("daily")]), ...of },
               storage: { all: [daily], fresh: [daily] },
               considered: [
                  {
                     kind: "served",
                     outcome: "skipped",
                     reason: "does_not_answer",
                     code,
                     callerDetail: "the leg's own",
                  },
               ],
            }),
         ).considered[0];
      for (const [code, reason] of [
         ["served_copy_not_served", "SERVED_COPY"],
         ["served_copy_as_of_build_access", "ROW_LEVEL_GATE"],
         ["served_copy_row_scope_inexact", "ROW_LEVEL_GATE"],
         ["served_copy_row_scope_comparison", "ROW_LEVEL_GATE"],
         ["served_copy_filter_comparison", "COMPARISON_SEMANTICS"],
         ["served_copy_result_order_comparison", "COMPARISON_SEMANTICS"],
      ]) {
         expect(skipOf(code, {})).toMatchObject({
            reason,
            detail: "the leg's own",
         });
         expect(
            skipOf(code, {
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "unreachable",
                     sourceName: "daily",
                  },
               }),
            }),
         ).toMatchObject({
            reason: "UNREACHABLE",
            detail: sentence("unreachable"),
         });
         expect(
            skipOf(code, {
               sourceVerdicts: new Map([
                  [
                     "daily@file:///m.malloy",
                     { reason: "refused", sourceName: "daily" },
                  ],
               ]),
            }),
         ).toMatchObject({ reason, detail: "the leg's own" });
      }
   });

   it("reports a table the bind refuses as REFUSED, not NOT_BUILT", () => {
      const tables = {
         ...catalog([planned("daily")]),
         liveVerdicts: verdicts({
            "database:id_daily": { reason: "refused", sourceName: "daily" },
         }),
      };
      const report = buildQueryPath(input({ catalog: tables }));
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "REFUSED",
            detail: sentence("refused"),
         },
      ]);
      expect(report.warnings).toEqual([
         {
            code: "refused",
            tableId: "id_daily",
            sourceName: "daily",
            message: expect.stringContaining("refuses to serve this table"),
         },
      ]);
   });

   it("reports a table the bind left out against its contract as INCOMPATIBLE, not NOT_BUILT", () => {
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "incompatible",
                     sourceName: "daily",
                  },
               }),
            },
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "INCOMPATIBLE",
            detail: sentence("incompatible"),
         },
      ]);
      expect(report.warnings).toEqual([
         {
            code: "incompatible",
            tableId: "id_daily",
            sourceName: "daily",
            message: expect.stringContaining(
               "no longer matches the column contract",
            ),
         },
      ]);
   });

   it("says that every entry point gates a table, where the verdict is the gate", () => {
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "row_level_gate",
                     sourceName: "daily",
                  },
               }),
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
         }),
      );
      expect(report.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "ROW_LEVEL_GATE",
            detail: sentence("row_level_gate"),
         },
      ]);
      expect(report.warnings?.map((w) => w.code)).toEqual(["row_level_gate"]);
   });

   it("reports a gated source the build refused as REFUSED, in place of ROW_LEVEL_GATE, for the served copy and a rollup", () => {
      // The served copy: the router skipped the stored table for the entry point's
      // gate; the verdict knows the build refused the gated source outright.
      const daily = storageOf("daily");
      const copyReport = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "refused",
                     sourceName: "daily",
                  },
               }),
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
         }),
      );
      expect(copyReport.considered).toEqual([
         {
            tableId: "id_daily",
            kind: "materialized",
            outcome: "skipped",
            reason: "REFUSED",
            detail: sentence("refused"),
         },
      ]);
      expect(copyReport.warnings?.map((w) => w.code)).toEqual(["refused"]);

      // A rollup skipped for the gate, whose verdict is a refusal.
      const rollup = planned("orders_rollup", "rollup");
      const rollupInput = (isVisibleSource?: (name: string) => boolean) =>
         input({
            catalog: {
               ...catalog([rollup], { id_orders_rollup: "rollup_t" }),
               liveVerdicts: verdicts({
                  "database:id_orders_rollup": {
                     reason: "refused",
                     sourceName: "orders_rollup",
                  },
               }),
            },
            rollups: [
               {
                  rollupSourceName: "orders_rollup",
                  baseSourceName: "orders",
                  baseSourceID: "orders@file:///m.malloy",
               },
            ],
            considered: [
               { kind: "rollup", outcome: "skipped", reason: "row_level_gate" },
            ],
            ...(isVisibleSource ? { isVisibleSource } : {}),
         });
      const database = buildQueryPath(rollupInput());
      expect(database.considered[0]).toMatchObject({
         reason: "REFUSED",
         detail: sentence("refused"),
      });
      expect(database.warnings?.map((w) => w.code)).toEqual(["refused"]);
      // A source the caller cannot list keeps its reason but is never named.
      const hidden = buildQueryPath(
         rollupInput((name) => name !== "orders_rollup"),
      );
      expect(hidden.considered[0]).toMatchObject({ reason: "REFUSED" });
      expect(hidden.warnings).toEqual([]);
   });

   it("lists a rollup that the query reaches off its chain, and never names a hidden source", () => {
      const rollup = planned("orders_rollup", "rollup");
      const considered = (reach?: "join", visible = ["orders"]) =>
         buildQueryPathWithOrigins(
            input({
               chain: ["other@file:///m.malloy"],
               catalog: catalog([rollup], { id_orders_rollup: "rollup_t" }),
               rollups: [
                  {
                     rollupSourceName: "orders_rollup",
                     baseSourceName: "orders",
                     baseSourceID: "orders@file:///m.malloy",
                     grain: ["region"],
                     reach,
                  },
               ],
               rollupQuery: { viewCount: 0, ownMeasure: false },
               considered: [
                  {
                     kind: "rollup",
                     outcome: "skipped",
                     reason: "does_not_answer",
                  },
               ],
               isVisibleSource: (name) => visible.includes(name),
            }),
         ).considered.map(({ sourceName, grain, queryKind }) => ({
            sourceName,
            grain,
            queryKind,
         }));
      const queryKind = "through_join";
      expect(considered("join")).toEqual([
         { sourceName: "orders", grain: ["region"], queryKind },
      ]);
      expect(considered("join", [])).toEqual([
         { sourceName: undefined, grain: undefined, queryKind },
      ]);
      expect(considered()).toEqual([]);
   });

   it("reads the queried source's own verdict when the table it shares serves another source", () => {
      // The served copy: a gated extension shares its base's table. The table serves
      // the base (no table verdict), but the extension's own verdict says the
      // build refused it, which is why this query could not use the table.
      const base = planned("daily");
      const secure: PlannedTable = {
         ...planned("daily_secure"),
         sourceEntityId: "id_daily",
      };
      const daily = storageOf("daily");
      const sourceVerdicts = new Map<string, LiveTableVerdict>([
         [secure.sourceID, { reason: "refused", sourceName: "daily_secure" }],
      ]);
      const copyReport = buildQueryPath(
         input({
            chain: [secure.sourceID, base.sourceID],
            catalog: {
               ...catalog([base, secure]),
               liveVerdicts: new Map(),
               sourceVerdicts,
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
         }),
      );
      // Every row naming the shared table carries the refusal; one warning.
      expect(copyReport.considered.length).toBeGreaterThan(0);
      for (const entry of copyReport.considered) {
         expect(entry).toMatchObject({
            tableId: "id_daily",
            outcome: "skipped",
            reason: "REFUSED",
            detail: sentence("refused"),
         });
      }
      expect(copyReport.warnings).toEqual([
         expect.objectContaining({
            code: "refused",
            tableId: "id_daily",
            sourceName: "daily_secure",
         }),
      ]);

      // A rollup that serves other entry points (no table verdict),
      // queried through a gated source whose own verdict is the gate.
      const rollup = planned("orders_rollup", "rollup");
      const gated: PlannedTable = planned("orders_gated");
      const database = buildQueryPath(
         input({
            chain: [gated.sourceID, "orders@file:///m.malloy"],
            catalog: {
               ...catalog([rollup, gated], { id_orders_rollup: "rollup_t" }),
               sourceVerdicts: new Map([
                  [
                     gated.sourceID,
                     { reason: "row_level_gate", sourceName: "orders_gated" },
                  ],
               ]),
            },
            rollups: [
               {
                  rollupSourceName: "orders_rollup",
                  baseSourceName: "orders",
                  baseSourceID: "orders@file:///m.malloy",
               },
            ],
            considered: [
               { kind: "rollup", outcome: "skipped", reason: "row_level_gate" },
            ],
         }),
      );
      expect(database.considered[0]).toMatchObject({
         tableId: "id_orders_rollup",
         reason: "ROW_LEVEL_GATE",
         detail: sentence("row_level_gate"),
      });
      // One warning per table: the rollup, and the gated source's own table
      // its gate left unbuilt; both name the queried source.
      expect(database.warnings?.map((w) => [w.tableId, w.sourceName])).toEqual([
         ["id_orders_rollup", "orders_gated"],
         ["id_orders_gated", "orders_gated"],
      ]);
   });

   it("gives no queried-source warning for a table that answered where the served copy skipped it", () => {
      // The served copy skipped the table behind the gate while Malloy's own
      // substitution read it. The
      // queried source's refusal is the skip's reason, but no sentence or warning contradicts
      // the table that served.
      const secure: PlannedTable = {
         ...planned("daily_secure"),
         sourceEntityId: "id_daily",
      };
      const daily = storageOf("daily");
      const base = planned("daily");
      const report = buildQueryPath(
         input({
            chain: [secure.sourceID, base.sourceID],
            catalog: {
               ...catalog([base, secure], { id_daily: "daily_t" }),
               liveVerdicts: new Map(),
               sourceVerdicts: new Map([
                  [
                     secure.sourceID,
                     { reason: "refused", sourceName: "daily_secure" },
                  ],
               ]),
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
            databaseRead: new Set(["id_daily"]),
         }),
      );
      expect(report.considered.some((c) => c.outcome === "used")).toBe(true);
      const skip = report.considered.find((c) => c.outcome === "skipped");
      expect(skip?.reason).toBe("REFUSED");
      expect(skip).not.toHaveProperty("detail");
      expect(report.warnings).toEqual([]);
   });

   it("never lets the queried source's verdict replace a skip the router reached by trying the table", () => {
      const rollup = planned("orders_rollup", "rollup");
      const gated = planned("orders_gated");
      const report = buildQueryPath(
         input({
            chain: [gated.sourceID, "orders@file:///m.malloy"],
            catalog: {
               ...catalog([rollup, gated], { id_orders_rollup: "rollup_t" }),
               sourceVerdicts: new Map([
                  [
                     gated.sourceID,
                     { reason: "refused", sourceName: "orders_gated" },
                  ],
               ]),
            },
            rollups: [
               {
                  rollupSourceName: "orders_rollup",
                  baseSourceName: "orders",
                  baseSourceID: "orders@file:///m.malloy",
               },
            ],
            considered: [
               {
                  kind: "rollup",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  detail: "region",
                  errorName: "RollupCoverageError",
                  coverageReason: "missing_field",
               } as never,
            ],
         }),
      );
      // The rollup the router tried keeps its own reason; only the gated
      // source's own unbuilt table carries the refusal.
      const tried = report.considered.find(
         (c) => c.tableId === "id_orders_rollup",
      );
      expect(tried?.reason).toBe("MISSING_FIELD");
      expect(tried?.detail).toBeUndefined();
      expect(report.warnings?.map((w) => w.tableId)).toEqual([
         "id_orders_gated",
      ]);
   });

   it("keeps what only this query shows: a table that answered, STALE and READ_FAILED", () => {
      const daily = storageOf("daily");
      const liveVerdicts = verdicts({
         "database:id_daily": { reason: "unreachable", sourceName: "daily" },
      });
      const usedReport = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")], { id_daily: "daily_t" }),
               liveVerdicts,
            },
            databaseRead: new Set(["id_daily"]),
         }),
      );
      expect(usedReport.considered).toEqual([
         { tableId: "id_daily", kind: "materialized", outcome: "used" },
      ]);
      expect(usedReport.warnings).toEqual([]);
      const stale = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")], { id_daily: "daily_t" }),
               liveVerdicts,
            },
            freshDatabase: new Set(),
         }),
      );
      expect(stale.considered.map((c) => c.reason)).toEqual(["STALE"]);
      const failed = buildQueryPath(
         input({
            catalog: { ...catalog([planned("daily")]), liveVerdicts },
            storage: { all: [daily], fresh: [daily] },
            considered: [{ kind: "served", outcome: "used" }],
            storageTablesRead: [daily],
            runFailed: true,
         }),
      );
      expect(failed.considered[0]).toMatchObject({ reason: "READ_FAILED" });
   });

   it("gives a hidden source's skip its reason but never names it in a warning", () => {
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "unreachable",
                     sourceName: "daily",
                  },
               }),
            },
            isVisibleSource: (name) => name !== "daily",
         }),
      );
      expect(report.considered[0]).toMatchObject({
         reason: "UNREACHABLE",
         detail: sentence("unreachable"),
      });
      expect(report.warnings).toEqual([]);
      expect(JSON.stringify(report.warnings)).not.toContain("daily");
   });
   it("keeps a skip the router reached by trying the table, with its detail", () => {
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "unreachable",
                     sourceName: "daily",
                  },
               }),
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "does_not_answer",
                  code: "rollup_missing_field",
                  callerDetail: "region",
               },
            ],
         }),
      );
      expect(report.considered[0]).toMatchObject({
         reason: "MISSING_FIELD",
         detail: "region",
      });
      expect(report.warnings).toEqual([]);
   });

   it("keeps ROW_LEVEL_GATE when the verdict names a different reason than the gate", () => {
      const daily = storageOf("daily");
      const report = buildQueryPath(
         input({
            catalog: {
               ...catalog([planned("daily")]),
               liveVerdicts: verdicts({
                  "database:id_daily": {
                     reason: "unreachable",
                     sourceName: "daily",
                  },
               }),
            },
            storage: { all: [daily], fresh: [daily] },
            considered: [
               {
                  kind: "served",
                  outcome: "skipped",
                  reason: "row_level_gate",
               },
            ],
         }),
      );
      expect(report.considered[0]).toMatchObject({ reason: "ROW_LEVEL_GATE" });
   });
});

describe("sourceChain", () => {
   it("follows an extend, a rename and a query source's base, nearest first", () => {
      const orders = { type: "table", sourceID: "orders@m" };
      const daily = {
         type: "query_source",
         sourceID: "daily@m",
         query: { structRef: "orders" },
      };
      const ext = {
         type: "query_source",
         sourceID: "ext@m",
         extends: "daily@m",
      };
      const renamed = {
         type: "query_source",
         sourceID: "renamed@m",
         referenceID: "ext@m",
      };
      const modelDef = {
         contents: { orders, daily, ext, renamed },
         sourceRegistry: {
            "orders@m": {
               entry: { type: "source_registry_reference", name: "orders" },
            },
            "daily@m": {
               entry: { type: "source_registry_reference", name: "daily" },
            },
            "ext@m": {
               entry: { type: "source_registry_reference", name: "ext" },
            },
         },
      };
      expect(sourceChain(renamed, modelDef)).toEqual([
         "renamed@m",
         "ext@m",
         "daily@m",
         "orders@m",
      ]);
   });

   it("stops on a cycle, and names a hop it cannot resolve", () => {
      const a: Record<string, unknown> = { sourceID: "a@m", extends: "b@m" };
      const b: Record<string, unknown> = { sourceID: "b@m", extends: "a@m" };
      const modelDef = {
         contents: { a, b },
         sourceRegistry: {
            "a@m": { entry: { type: "source_registry_reference", name: "a" } },
            "b@m": { entry: { type: "source_registry_reference", name: "b" } },
         },
      };
      expect(sourceChain(a, modelDef)).toEqual(["a@m", "b@m"]);
      expect(
         sourceChain({ sourceID: "x@m", extends: "gone@m" }, { contents: {} }),
      ).toEqual(["x@m", "gone@m"]);
   });
});

describe("queryShapeOf, on compiled queries", () => {
   const duckdb = new DuckDBConnection("duckdb");
   afterAll(async () => {
      await duckdb.close();
   });
   const model = `
source: regions is duckdb.sql("SELECT 'east' AS code, 'East' AS label")
source: orders is duckdb.sql("""
  SELECT 1 AS id, 'east' AS region, 2.5 AS amount, DATE '2026-01-01' AS d
""") extend {
  join_one: r is regions on r.code = region
  dimension: big is amount > 2
  measure: total is amount.sum()
  view: by_region is { where: big; group_by: region; aggregate: total }
}
`;
   async function shapeOf(query: string) {
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([["file:///m.malloy", model]]),
         ),
         connections: new FixedConnectionMap(
            new Map([["duckdb", duckdb]]),
            "duckdb",
         ),
      });
      const prepared = await readPreparedQuery(
         runtime.loadModel(new URL("file:///m.malloy")).loadQuery(query),
      );
      return queryShapeOf(
         prepared.query,
         resolveStructRefSource(prepared.structRef, prepared.modelDef),
         { sourceName: "orders" },
      );
   }

   it("splits groups from measures, through joins and nests", async () => {
      expect(
         await shapeOf(
            "run: orders -> { group_by: r.label; aggregate: total; nest: by_day is { group_by: d } }",
         ),
      ).toEqual({
         sourceName: "orders",
         groupedBy: ["r.label", "d"],
         filteredBy: [],
         measures: ["total"],
      });
   });

   it("lists what an inline field reads, and the fields a filter reads", async () => {
      expect(
         await shapeOf(
            "run: orders -> { timezone: 'Asia/Tokyo'; where: big and r.code = 'east'; group_by: up is upper(region); aggregate: s is amount.sum() }",
         ),
      ).toEqual({
         sourceName: "orders",
         groupedBy: ["region"],
         filteredBy: ["big", "r.code"],
         measures: ["amount"],
         timeZone: "Asia/Tokyo",
      });
   });

   it("reads a nested named view's fields", async () => {
      expect(
         await shapeOf("run: orders -> { group_by: d; nest: by_region }"),
      ).toEqual({
         sourceName: "orders",
         groupedBy: ["d", "region"],
         filteredBy: ["big"],
         measures: ["total"],
      });
   });
});

describe("buildQueryPath, a read-admission decline under a serve verdict", () => {
   const declined = (code: string) =>
      input({
         view: { tableId: "id_v", built: true, stale: false },
         considered: [
            {
               kind: "view",
               outcome: "skipped",
               reason: "does_not_answer",
               code,
               callerDetail: "a detail",
            },
         ],
         catalog: {
            ...catalog([]),
            liveVerdicts: new Map([
               ["database:id_v", { reason: "refused", sourceName: "v" }],
            ]),
         },
      });

   it("a view's as-of-build access decline (ROW_LEVEL_GATE) reads the table's refused verdict", () => {
      expect(
         buildQueryPath(declined("view_as_of_build_access")).considered[0],
      ).toMatchObject({ reason: "REFUSED" });
   });

   it("a view's filter decline (COMPARISON_SEMANTICS) keeps its own reason, as MISSING_FIELD did", () => {
      expect(
         buildQueryPath(declined("view_filter_comparison")).considered[0],
      ).toMatchObject({ reason: "COMPARISON_SEMANTICS", detail: "a detail" });
      expect(
         buildQueryPath(declined("view_missing_field")).considered[0],
      ).toMatchObject({ reason: "MISSING_FIELD", detail: "a detail" });
   });
});
