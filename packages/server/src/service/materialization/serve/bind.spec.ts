// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { MaterializePlan } from "../domain/table_plans";
import { storedColumnsOfOutput } from "../stored_column_types";
import {
   applyObservedColumns,
   bindDatabaseEntries,
   deriveDatabaseServeBindings,
   persistStoredColumnsOf,
} from "./bind";
import { buildVirtualMap } from "./bindings";
import type { Binding } from "../domain/binding";

const ID = "orders@file:///pkg/m.malloy";

function plan(over: Partial<MaterializePlan> = {}): MaterializePlan {
   return {
      sourceName: "orders",
      sourceID: ID,
      buildSourceName: "orders__mat",
      columns: [],
      persist: { name: "orders_all" },
      storedColumns: [
         { name: "id", type: "BIGINT" },
         { name: "region", type: "VARCHAR" },
      ],
      ...over,
   };
}

const SOURCE = {
   name: "orders",
   sourceEntityId: "addr1",
   connectionName: "pg",
   dialect: "postgres",
};

function derive(
   over: {
      plan?: Partial<MaterializePlan>;
      source?: Partial<typeof SOURCE> & {
         annotationFields?: Record<string, string>;
      };
      entry?: Record<string, unknown>;
      eligible?: boolean;
   } = {},
) {
   return deriveDatabaseServeBindings({
      entries: {
         addr1: {
            tableName: "analytics.orders_all",
            connectionName: "pg",
            dataAsOf: "2026-11-12T00:00:00Z",
            ...over.entry,
         },
      },
      planSources: { [ID]: { ...SOURCE, ...over.source } },
      materializePlans: { [ID]: plan(over.plan) },
      eligible: () => over.eligible ?? true,
   });
}

describe("deriveDatabaseServeBindings", () => {
   it("binds a database #(materialize) table on its own connection, keyed by its content address", () => {
      expect(derive()).toEqual([
         {
            kind: "materialize",
            tier: "database",
            sourceName: "orders",
            sourceIDs: [ID],
            connectionName: "pg",
            virtualHandle: "addr1",
            // Canonical for Postgres, as Malloy's manifest pastes it.
            tablePath: '"analytics"."orders_all"',
            schema: [
               { name: "id", type: "BIGINT" },
               { name: "region", type: "VARCHAR" },
            ],
            freshAsOf: "2026-11-12T00:00:00Z",
         },
      ]);
   });

   it("binds nothing the bind's eligibility refuses", () => {
      expect(derive({ eligible: false })).toEqual([]);
   });

   it("binds nothing for a table the manifest records on another connection", () => {
      expect(derive({ entry: { connectionName: "other" } })).toEqual([]);
   });

   it("binds a table whose entry names no connection only when one connection's sources are at its address", () => {
      expect(derive({ entry: { connectionName: undefined } })).toHaveLength(1);
      // A source on another connection at the same address: the entry may
      // be either one's table, so it binds neither.
      const twin = `${ID}-b`;
      for (const connectionName of [undefined, "pg", "tenant_b"]) {
         expect(
            deriveDatabaseServeBindings({
               entries: {
                  addr1: { tableName: "analytics.orders_all", connectionName },
               },
               planSources: {
                  [ID]: SOURCE,
                  [twin]: { ...SOURCE, connectionName: "tenant_b" },
               },
               materializePlans: {
                  [ID]: plan(),
                  [twin]: plan({ sourceID: twin }),
               },
               eligible: () => true,
            }),
         ).toEqual([]);
      }
   });

   it("declares the plan's columns as typed, and adds only a zoned timestamp the build captured", () => {
      const [binding] = derive({
         entry: {
            schema: [
               // The warehouse holds a truncation as a timestamp: the plan's
               // type stands.
               { name: "id", type: "BIGINT" },
               { name: "region", type: "TIMESTAMP" },
               { name: "seen", type: "TIMESTAMP WITH TIME ZONE" },
               { name: "blob", type: "BLOB" },
            ],
         },
      });
      expect(binding?.schema).toEqual([
         { name: "id", type: "BIGINT" },
         { name: "region", type: "VARCHAR" },
         { name: "seen", type: "TIMESTAMP WITH TIME ZONE" },
      ]);
   });

   it("adds a captured list or struct holding a zoned timestamp, which the plan cannot spell either", () => {
      const [binding] = derive({
         entry: {
            schema: [
               { name: "id", type: "BIGINT" },
               { name: "region", type: "VARCHAR" },
               { name: "seen", type: "TIMESTAMP WITH TIME ZONE[]" },
               {
                  name: "visit",
                  type: 'STRUCT("t" TIMESTAMP WITH TIME ZONE, "s" VARCHAR)',
               },
               { name: "naive", type: "TIMESTAMP[]" },
               { name: "m", type: "MAP(VARCHAR, TIMESTAMP WITH TIME ZONE)" },
            ],
         },
      });
      expect(binding?.schema).toEqual([
         { name: "id", type: "BIGINT" },
         { name: "region", type: "VARCHAR" },
         { name: "seen", type: "TIMESTAMP WITH TIME ZONE[]" },
         {
            name: "visit",
            type: 'STRUCT("t" TIMESTAMP WITH TIME ZONE, "s" VARCHAR)',
         },
      ]);
   });

   it("binds a table whose every column is a captured zoned timestamp, though the plan spells none", () => {
      const [binding] = derive({
         plan: { storedColumns: [] },
         entry: {
            schema: [{ name: "seen", type: "TIMESTAMP WITH TIME ZONE[]" }],
         },
      });
      expect(binding?.schema).toEqual([
         { name: "seen", type: "TIMESTAMP WITH TIME ZONE[]" },
      ]);
   });

   it("reads a zoned timestamp from the captured warehouse types when the build captured no columns (a Postgres table, whose name its schema reader refuses)", () => {
      const [binding] = derive({
         entry: {
            nativeSchema: [
               { name: "id", type: "bigint" },
               { name: "region", type: "text" },
               { name: "seen", type: "timestamp with time zone" },
               { name: "tags", type: "text[]" },
            ],
         },
      });
      expect(binding?.schema).toEqual([
         { name: "id", type: "BIGINT" },
         { name: "region", type: "VARCHAR" },
         { name: "seen", type: "TIMESTAMP WITH TIME ZONE" },
      ]);
   });

   it("binds nothing when the build's columns are unknown, so the source serves live", () => {
      expect(derive({ plan: { storedColumns: undefined } })).toEqual([]);
      expect(derive({ plan: { storedColumns: [] } })).toEqual([]);
   });

   it("binds nothing for a v1 #(materialize) source (no #(materialize) plan) or a manifest without its address", () => {
      expect(
         deriveDatabaseServeBindings({
            entries: { addr1: { tableName: "t" } },
            planSources: { [ID]: SOURCE },
            materializePlans: {},
            eligible: () => true,
         }),
      ).toEqual([]);
      expect(
         deriveDatabaseServeBindings({
            entries: { other: { tableName: "t" } },
            planSources: { [ID]: SOURCE },
            materializePlans: { [ID]: plan() },
            eligible: () => true,
         }),
      ).toEqual([]);
      expect(
         deriveDatabaseServeBindings({
            entries: undefined,
            planSources: { [ID]: SOURCE },
            materializePlans: { [ID]: plan() },
            eligible: () => true,
         }),
      ).toEqual([]);
   });

   it("puts a database table's path in the virtual map as bound", () => {
      const database = {
         ...derive()[0],
         connectionName: "bq",
         tablePath: "proj.ds.orders_all",
      };
      expect(buildVirtualMap([database])).toEqual(
         new Map([["bq", new Map([["addr1", "proj.ds.orders_all"]])]]),
      );
   });
});

describe("storedColumnsOfOutput", () => {
   it("spells each build output column's type as DuckDB does, and leaves out what it cannot declare", () => {
      const fields = [
         { name: "s", type: "string" },
         { name: "i", type: "number", numberType: "integer" },
         { name: "f", type: "number", numberType: "float" },
         { name: "b", type: "boolean" },
         { name: "d", type: "date" },
         { name: "t", type: "timestamp" },
         { name: "renamed", as: "shown", type: "string" },
         // No faithful declaration: left out, so the source serves live.
         { name: "tz", type: "timestamptz" },
         { name: "j", type: "json" },
         { name: "n", type: "sql native" },
         {
            name: "rec",
            type: "record",
            fields: [{ name: "a", type: "string" }],
         },
         {
            name: "arr",
            type: "array",
            elementTypeDef: { type: "number", numberType: "integer" },
         },
         {
            name: "rows",
            type: "array",
            elementTypeDef: { type: "record_element" },
            fields: [{ name: "x", type: "date" }],
         },
      ];
      expect(storedColumnsOfOutput(fields, { nested: true })).toEqual([
         { name: "s", type: "VARCHAR" },
         { name: "i", type: "BIGINT" },
         { name: "f", type: "DOUBLE" },
         { name: "b", type: "BOOLEAN" },
         { name: "d", type: "DATE" },
         { name: "t", type: "TIMESTAMP" },
         { name: "shown", type: "VARCHAR" },
         { name: "rec", type: 'STRUCT("a" VARCHAR)' },
         { name: "arr", type: "BIGINT[]" },
         { name: "rows", type: 'STRUCT("x" DATE)[]' },
      ]);
      // Where a nest is stored as JSON (Postgres, Snowflake): never declared
      // as a record.
      expect(
         storedColumnsOfOutput(fields, { nested: false }).map((c) => c.name),
      ).toEqual(["s", "i", "f", "b", "d", "t", "shown"]);
   });
});

describe("deriveDatabaseServeBindings: v1 database #(materialize) (the v1 cutover, G1)", () => {
   const V1 = "daily@file:///pkg/m.malloy";
   const VIEW = "ov__by_region__view@file:///pkg/m.malloy";
   const sources = {
      [V1]: {
         name: "daily",
         sourceEntityId: "addr-v1",
         connectionName: "duckdb",
         dialect: "duckdb",
      },
      [VIEW]: {
         name: "ov__by_region__view",
         sourceEntityId: "addr-view",
         connectionName: "duckdb",
         dialect: "duckdb",
      },
   };
   const derived = [{ name: "region", type: "VARCHAR" }];
   const derive = (args: {
      schema?: { name: string; type: string }[];
      v1?: boolean;
      eligible?: boolean;
   }) =>
      deriveDatabaseServeBindings({
         entries: {
            "addr-v1": {
               tableName: "daily",
               connectionName: "duckdb",
               ...(args.schema ? { schema: args.schema } : {}),
            },
            "addr-view": {
               tableName: "ov_by_region",
               connectionName: "duckdb",
            },
         },
         planSources: sources,
         materializePlans: {},
         eligible: () => args.eligible ?? true,
         ...(args.v1 === false
            ? {}
            : {
                 persistSchema: () => derived,
                 notPersist: (id: string) => id === VIEW,
              }),
      });

   it("binds nothing for a #(materialize) source when the bind is given no persistSchema", () => {
      expect(derive({ v1: false })).toEqual([]);
   });

   it("binds a v1 table with the schema its build captured, over the derived one", () => {
      const captured = [
         { name: "region", type: "VARCHAR" },
         { name: "total", type: "DOUBLE" },
      ];
      expect(derive({ schema: captured })).toEqual([
         {
            kind: "persist",
            tier: "database",
            sourceName: "daily",
            sourceIDs: [V1],
            connectionName: "duckdb",
            virtualHandle: "addr-v1",
            // Canonical for DuckDB, as Malloy's manifest pastes it.
            tablePath: '"daily"',
            schema: captured,
         },
      ]);
   });

   it("derives the schema for a table built before the capture", () => {
      expect(derive({}).map((b) => b.schema)).toEqual([derived]);
   });

   it("never binds a persisted view's build source, or one the bind does not admit", () => {
      expect(derive({}).map((b) => b.sourceName)).toEqual(["daily"]);
      expect(derive({ eligible: false })).toEqual([]);
   });
});

describe("persistStoredColumnsOf", () => {
   it("reads a query-shaped source's output columns, with the two corrections a v1 table needs", () => {
      const def = {
         dialect: "duckdb",
         fields: [
            { name: "region", type: "string" },
            // Renamed in the extend block: stored under its name before it.
            { name: "total", as: "revenue", type: "number" },
            // A nest is a column, though Malloy gives it a join.
            {
               name: "by_status",
               type: "array",
               join: "many",
               elementTypeDef: { type: "record_element" },
               fields: [{ name: "status", type: "string" }],
            },
            // Not stored: a computed dimension, a view, a join.
            { name: "big", type: "boolean", e: { node: "true" } },
            { name: "by_region", type: "turtle" },
            { name: "c", type: "table", join: "one", fields: [] },
         ],
      };
      expect(persistStoredColumnsOf(def)).toEqual([
         { name: "region", type: "VARCHAR" },
         { name: "total", type: "DOUBLE" },
         { name: "by_status", type: 'STRUCT("status" VARCHAR)[]' },
      ]);
      // On Postgres a nest is stored as JSON, which no type: declares.
      expect(
         persistStoredColumnsOf({ ...def, dialect: "postgres" })?.map(
            (c) => c.name,
         ),
      ).toEqual(["region", "total"]);
      // BigQuery stores it as an ARRAY of STRUCTs, which reads back as built.
      expect(
         persistStoredColumnsOf({ ...def, dialect: "standardsql" }),
      ).toEqual(persistStoredColumnsOf(def));
      expect(persistStoredColumnsOf(undefined)).toBeUndefined();
   });
});

/** Each address planned on the one connection `pg`. */
function oneConnection(...addresses: string[]): Map<string, Set<string>> {
   return new Map(addresses.map((a) => [a, new Set(["pg"])]));
}

describe("bindDatabaseEntries", () => {
   it("declines an entry whose builtAddress is not its key, and binds one with none or its own", () => {
      // `moved`: a source's filter edit moved its address to `moved`, and a
      // host filed the table built at `before` (the pre-edit definition's)
      // under it. `legacy` predates the field; `own` was built at its key.
      const addresses = ["moved", "legacy", "own"];
      const bound = bindDatabaseEntries({
         entries: {
            moved: {
               tableName: "t_old",
               connectionName: "pg",
               builtAddress: "before",
            },
            legacy: { tableName: "t_legacy", connectionName: "pg" },
            own: {
               tableName: "t_own",
               connectionName: "pg",
               builtAddress: "own",
            },
         },
         eligibility: {
            eligibleEntityIds: new Set(addresses),
            refused: {},
         },
         dialects: new Map(addresses.map((a) => [a, "postgres"])),
         connections: oneConnection(...addresses),
      });
      expect(Object.keys(bound.entries).sort()).toEqual(["legacy", "own"]);
      expect(bound.entries.own?.builtAddress).toBe("own");
      expect(
         bound.declined.map((d) => [d.sourceEntityId, d.reason, d.detail]),
      ).toEqual([
         [
            "moved",
            "address_moved",
            "its table was built at another content address than the one it is filed under, so it holds another definition's rows",
         ],
      ]);
   });

   it("binds an entry only on the connection its address's sources are on", () => {
      const bound = bindDatabaseEntries({
         entries: {
            own: { tableName: "t1", connectionName: "pg" },
            unnamed: { tableName: "t2" },
            other: { tableName: "t3", connectionName: "tenant_b" },
            shared: { tableName: "t4", connectionName: "pg" },
            unplanned: { tableName: "t5", connectionName: "pg" },
         },
         eligibility: {
            eligibleEntityIds: new Set([
               "own",
               "unnamed",
               "other",
               "shared",
               "unplanned",
            ]),
            refused: {},
         },
         dialects: new Map(
            ["own", "unnamed", "other", "shared", "unplanned"].map((a) => [
               a,
               "postgres",
            ]),
         ),
         connections: new Map([
            ...oneConnection("own", "unnamed", "other"),
            ["shared", new Set(["pg", "tenant_b"])],
         ]),
      });
      // An entry that names no connection is its address's one connection's.
      expect(Object.keys(bound.entries).sort()).toEqual(["own", "unnamed"]);
      expect(
         bound.declined.map((d) => [d.sourceEntityId, d.reason, d.detail]),
      ).toEqual([
         [
            "other",
            "connection_mismatch",
            "it was built on another connection than its source reads",
         ],
         [
            "shared",
            "connection_mismatch",
            "sources on more than one connection share its content address",
         ],
         [
            "unplanned",
            "connection_mismatch",
            "no planned source names the connection its table was built on",
         ],
      ]);
   });

   it("keeps the eligible entries, quoted for their dialect, and declines the rest", () => {
      const bound = bindDatabaseEntries({
         entries: {
            a: { tableName: "order" },
            b: { tableName: "kept" },
            c: { tableName: "refused" },
         },
         eligibility: {
            eligibleEntityIds: new Set(["a", "b"]),
            refused: { c: "a gate the table cannot keep" },
         },
         dialects: new Map([["a", "postgres"]]),
         connections: oneConnection("a", "b", "c"),
      });
      expect(bound.entries).toEqual({
         a: { tableName: '"order"' },
      });
      // `b` has no dialect to quote its name in: declined, never bound as
      // given.
      expect(bound.declined).toEqual([
         {
            reason: "unquotable_name",
            sourceEntityId: "b",
            detail: "no dialect is known for its table, to quote its name in",
         },
         {
            reason: "refused",
            sourceEntityId: "c",
            detail: "a gate the table cannot keep",
         },
      ]);
   });

   it("declines only an entry whose name its dialect cannot read or quote, and binds the rest", () => {
      const bound = bindDatabaseEntries({
         entries: {
            bad: { tableName: "`ds`.`a``b`" },
            good: { tableName: "`ds`.`a\\`b`" },
            plain: { tableName: "ds.t" },
         },
         eligibility: {
            eligibleEntityIds: new Set(["bad", "good", "plain"]),
            refused: {},
         },
         dialects: new Map([
            ["bad", "standardsql"],
            ["good", "standardsql"],
            ["plain", "standardsql"],
         ]),
         connections: oneConnection("bad", "good", "plain"),
      });
      expect(bound.entries).toEqual({
         good: { tableName: "`ds`.`a\\`b`" },
         plain: { tableName: "`ds`.`t`" },
      });
      expect(bound.declined).toHaveLength(1);
      expect(bound.declined[0]).toMatchObject({
         reason: "unquotable_name",
         sourceEntityId: "bad",
      });
   });

   it("declines every entry when the plan's eligibility is unknown", () => {
      const bound = bindDatabaseEntries({
         entries: { a: { tableName: "t" } },
         eligibility: undefined,
         dialects: new Map(),
         connections: oneConnection("a"),
      });
      expect(bound.entries).toEqual({});
      expect(bound.declined.map((d) => d.reason)).toEqual([
         "build_plan_unavailable",
      ]);
   });
});

describe("the bind functions at their edges", () => {
   it("passes a database name already quoted, and says why an unrefused miss declines", () => {
      const bound = bindDatabaseEntries({
         entries: {
            a: { tableName: '"order"' },
            b: { tableName: "missed" },
         },
         eligibility: { eligibleEntityIds: new Set(["a"]), refused: {} },
         dialects: new Map([["a", "postgres"]]),
         connections: oneConnection("a", "b"),
      });
      expect(bound.entries).toEqual({ a: { tableName: '"order"' } });
      expect(bound.declined).toHaveLength(1);
      expect(bound.declined[0].sourceEntityId).toBe("b");
      expect(bound.declined[0].detail).toContain(
         "not in the package build plan",
      );
   });
});

describe("applyObservedColumns: each table held to its column contract", () => {
   const contract = {
      v: 1,
      dialect: "postgres",
      columns: [
         {
            name: "id",
            nativeType: "bigint",
            collation: null,
            compare: "exact",
            gateExact: true,
         },
         {
            name: "name",
            nativeType: "text",
            collation: "postgres:db|c|en_US.utf8",
            compare: "exact",
            gateExact: true,
         },
      ],
   };
   const built = [
      { name: "id", type: "BIGINT" },
      { name: "name", type: "VARCHAR" },
   ];
   const binding: Binding = {
      kind: "materialize",
      tier: "database",
      sourceName: "orders",
      sourceIDs: [ID],
      connectionName: "pg",
      virtualHandle: "addr1",
      tablePath: "orders_t",
      schema: built,
   };
   const entries = {
      addr1: {
         tableName: "orders_t",
         schema: built,
         contract,
         generation: 7,
         builtAt: "2026-11-20T00:00:00.000Z",
      },
   };
   const collations = {
      byColumn: new Map([
         ["id", null],
         ["name", "postgres:db|c|en_US.utf8"],
      ]),
      otherwise: null,
   };
   const asBuilt = {
      dialect: "postgres",
      columns: [
         { name: "id", type: "BIGINT", nativeType: "bigint" },
         { name: "name", type: "VARCHAR", nativeType: "text" },
      ],
      collations,
   };
   const apply = (observed: unknown, e: object = entries) =>
      applyObservedColumns({
         entries: e as never,
         bindings: [binding],
         observed: new Map([["addr1", observed as never]]),
      });

   it("binds a table that reads as its contract recorded, as it is", () => {
      const out = apply(asBuilt);
      expect(out.bindings).toEqual([binding]);
      expect(out.entries).toEqual(entries);
      expect(out.incompatible).toEqual([]);
      expect(out.contractMissing).toEqual([]);
   });

   it("binds a table at the path its observation serves it at, and keeps its entry's name", () => {
      // A managed connection's table, read through a package's extract-bound
      // view at the storage destination's name for it.
      const out = apply({ ...asBuilt, servedAt: "store.main.orders_t" });
      expect(out.bindings).toEqual([
         { ...binding, tablePath: "store.main.orders_t" },
      ]);
      expect(out.entries).toEqual(entries);
   });

   it("keeps a table whose column was losslessly widened, and names it", () => {
      const out = apply({
         ...asBuilt,
         columns: [
            { name: "id", nativeType: "numeric(22,2)" },
            { name: "name", nativeType: "text" },
         ],
      });
      expect(out.bindings).toEqual([binding]);
      expect(out.incompatible).toEqual([]);
      expect(out.widened).toEqual([
         {
            sourceEntityId: "addr1",
            tableName: "orders_t",
            sourceName: "orders",
            columns: ["id"],
         },
      ]);
   });

   it("tolerates a column the table gained, and case and spacing in a type", () => {
      const out = apply({
         ...asBuilt,
         columns: [
            { name: "ID", nativeType: " BIGINT " },
            { name: "name", nativeType: "TEXT" },
            { name: "extra", nativeType: "integer" },
         ],
      });
      expect(out.bindings).toEqual([binding]);
   });

   it("leaves out a table whose column was retyped, gone, or recollated: incompatible, never cast", () => {
      for (const [observed, code, columns] of [
         [
            {
               ...asBuilt,
               columns: [
                  // A narrowing: a widening (numeric(22,2)) holds as built.
                  { name: "id", nativeType: "integer" },
                  { name: "name", nativeType: "text" },
               ],
            },
            "column_retyped",
            ["id"],
         ],
         [
            { ...asBuilt, columns: [{ name: "name", nativeType: "text" }] },
            "column_gone",
            ["id"],
         ],
         [
            {
               ...asBuilt,
               collations: {
                  byColumn: new Map([["name", "binary"]]),
                  otherwise: null,
               },
            },
            "collation_changed",
            ["name"],
         ],
      ] as const) {
         const out = apply(observed);
         expect(out.bindings).toEqual([]);
         expect(out.entries).toEqual({});
         expect(out.incompatible).toEqual([
            {
               sourceEntityId: "addr1",
               tableName: "orders_t",
               generation: 7,
               builtAt: "2026-11-20T00:00:00.000Z",
               code,
               columns: [...columns],
            },
         ]);
      }
   });

   it("leaves out a table whose read failed as unread, never incompatible", () => {
      const out = apply({ unread: "timed_out" });
      expect(out.bindings).toEqual([]);
      expect(out.unread).toEqual([
         { sourceEntityId: "addr1", reason: "timed_out" },
      ]);
      expect(out.incompatible).toEqual([]);
   });

   it("keeps a table whose read the session broker turned away bound on its contract, read again", () => {
      // A full metadata lane refused the bind's catalog read: it says
      // nothing of the table, so the table keeps serving, never live.
      for (const unread of ["catalog_query_failed", "timed_out"] as const) {
         const out = apply({ unread, transient: true, brokerRefused: true });
         expect(out.bindings).toEqual([binding]);
         expect(Object.keys(out.entries)).toEqual(["addr1"]);
         expect(out.unread).toEqual([
            { sourceEntityId: "addr1", reason: unread, kept: true },
         ]);
         expect(out.incompatible).toEqual([]);
      }
   });

   it("still leaves out a broker-refused table whose source now declares another type: declared_moved, not kept", () => {
      const rollup = {
         r1: {
            tableName: "orders_by_d",
            schema: [{ name: "total__partial", type: "DOUBLE" }],
            contract: {
               v: 1,
               dialect: "postgres",
               columns: [
                  {
                     name: "total__partial",
                     nativeType: "double precision",
                     collation: null,
                     compare: "exact",
                     gateExact: false,
                     declaredType: "number",
                  },
               ],
            },
         },
      };
      const out = applyObservedColumns({
         entries: rollup as never,
         bindings: [],
         observed: new Map([
            [
               "r1",
               {
                  unread: "catalog_query_failed",
                  transient: true,
                  brokerRefused: true,
               },
            ],
         ]),
         declared: () => ({
            columns: [{ name: "total__partial", type: "date" }],
         }),
      });
      expect(out.entries).toEqual({});
      expect(out.unread).toEqual([]);
      expect(out.incompatible).toMatchObject([
         { sourceEntityId: "r1", code: "declared_moved" },
      ]);
   });

   it("leaves a DuckLake 128-bit column out of a broker-refused table it keeps, as a read would", () => {
      const lake = {
         l1: {
            tableName: "lake_t",
            connectionName: "lake",
            schema: [
               { name: "id", type: "BIGINT" },
               { name: "big", type: "NUMBER" },
            ],
            contract: {
               v: 1,
               dialect: "duckdb",
               columns: [
                  {
                     name: "id",
                     nativeType: "BIGINT",
                     collation: null,
                     compare: "exact",
                     gateExact: true,
                  },
                  {
                     // A DuckLake 128-bit integer, recorded as the DOUBLE
                     // its files hold (deriveContract).
                     name: "big",
                     nativeType: "DOUBLE",
                     collation: null,
                     compare: "exact",
                     gateExact: false,
                  },
               ],
            },
         },
      };
      const out = applyObservedColumns({
         entries: lake as never,
         bindings: [],
         observed: new Map([
            [
               "l1",
               { unread: "timed_out", transient: true, brokerRefused: true },
            ],
         ]),
      });
      expect(out.entries.l1?.leftOutColumns).toEqual(["big"]);
      expect(out.unread).toEqual([
         { sourceEntityId: "l1", reason: "timed_out", kept: true },
      ]);
   });

   it("keeps a DOUBLE column of an older contract that recorded no gateExact in a broker-refused table it keeps", () => {
      const older = {
         d1: {
            tableName: "older_t",
            connectionName: "duck",
            schema: [{ name: "x", type: "DOUBLE" }],
            contract: {
               v: 1,
               dialect: "duckdb",
               // Recorded before gateExact was: unknown, never a DuckLake double.
               columns: [
                  {
                     name: "x",
                     nativeType: "DOUBLE",
                     collation: null,
                     compare: "exact",
                  },
               ],
            },
         },
      };
      const out = applyObservedColumns({
         entries: older as never,
         bindings: [],
         observed: new Map([
            [
               "d1",
               { unread: "timed_out", transient: true, brokerRefused: true },
            ],
         ]),
      });
      expect(Object.keys(out.entries)).toEqual(["d1"]);
      expect(out.entries.d1?.leftOutColumns).toBeUndefined();
   });

   it("leaves out a table whose entry carries no contract, with or without an observation", () => {
      const bare = { addr1: { tableName: "orders_t", schema: built } };
      for (const out of [
         apply(asBuilt, bare),
         applyObservedColumns({
            entries: bare as never,
            bindings: [binding],
            observed: undefined,
         }),
      ]) {
         expect(out.bindings).toEqual([]);
         expect(out.entries).toEqual({});
         expect(out.contractMissing).toEqual(["addr1"]);
      }
   });

   it("leaves out a substituted table whose source now declares another type: declared_moved", () => {
      const rollup = {
         r1: {
            tableName: "orders_by_d",
            schema: [{ name: "total__partial", type: "DOUBLE" }],
            contract: {
               v: 1,
               dialect: "postgres",
               columns: [
                  {
                     name: "total__partial",
                     nativeType: "double precision",
                     collation: null,
                     compare: "exact",
                     gateExact: false,
                     // What its build source declared when it was built.
                     declaredType: "number",
                  },
               ],
            },
         },
      };
      const out = applyObservedColumns({
         entries: rollup as never,
         bindings: [],
         observed: new Map([
            [
               "r1",
               {
                  dialect: "postgres",
                  columns: [
                     {
                        name: "total__partial",
                        type: "DOUBLE",
                        nativeType: "double precision",
                     },
                  ],
                  collations: { byColumn: new Map(), otherwise: null },
               },
            ],
         ]),
         declared: () => ({
            columns: [{ name: "total__partial", type: "date" }],
         }),
      });
      expect(out.entries).toEqual({});
      expect(out.incompatible).toMatchObject([
         { sourceEntityId: "r1", code: "declared_moved" },
      ]);
   });
});

describe("the bind's connection guard", () => {
   const withheld = new Set(["held"]);
   const digestShared = new Set(["pg"]);

   it("declines an entry at a withheld address whatever connection it names", () => {
      const bound = bindDatabaseEntries({
         entries: {
            held: { tableName: "t", connectionName: "pg" },
            unheld: { tableName: "u", connectionName: "pg" },
         },
         // Even were the plan to call it eligible.
         eligibility: {
            eligibleEntityIds: new Set(["held", "unheld"]),
            refused: {},
         },
         dialects: new Map([
            ["held", "postgres"],
            ["unheld", "postgres"],
         ]),
         connections: oneConnection("held", "unheld"),
         guard: { withheld },
      });
      expect(Object.keys(bound.entries)).toEqual(["unheld"]);
      expect(bound.declined).toEqual([
         {
            reason: "connection_mismatch",
            sourceEntityId: "held",
            detail:
               "sources on more than one connection share its content address",
         },
      ]);
   });

   it("declines an entry that names no connection on a connection whose digest another may share", () => {
      const bind = (guard: { digestShared?: ReadonlySet<string> }) =>
         bindDatabaseEntries({
            entries: {
               named: { tableName: "t", connectionName: "pg" },
               unnamed: { tableName: "u" },
            },
            eligibility: {
               eligibleEntityIds: new Set(["named", "unnamed"]),
               refused: {},
            },
            dialects: new Map([
               ["named", "postgres"],
               ["unnamed", "postgres"],
            ]),
            connections: oneConnection("named", "unnamed"),
            guard,
         });
      expect(Object.keys(bind({}).entries).sort()).toEqual([
         "named",
         "unnamed",
      ]);
      const shared = bind({ digestShared });
      expect(Object.keys(shared.entries)).toEqual(["named"]);
      expect(shared.declined.map((d) => [d.sourceEntityId, d.reason])).toEqual([
         ["unnamed", "connection_mismatch"],
      ]);
   });

   it("holds served-copy bindings to the same guard", () => {
      expect(
         deriveDatabaseServeBindings({
            entries: { addr1: { tableName: "analytics.orders_all" } },
            planSources: { [ID]: SOURCE },
            materializePlans: { [ID]: plan() },
            eligible: () => true,
            guard: { digestShared },
         }),
      ).toEqual([]);
   });
});
