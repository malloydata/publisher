// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import { readdirSync, readFileSync } from "fs";
import { join, resolve } from "path";
import { parse } from "yaml";
import { BadRequestError, ConflictError } from "../../errors";
import { REFUSAL_REASONS } from "../../routes/host_origin_guard";
import { logger } from "../../logger";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { fakeOf } from "../../test_helpers/store_fakes";
import {
   CatalogAdmin,
   CatalogAdminError,
   readFilesSince,
   tableOwnedElsewhere,
} from "./catalog_admin";
import { metadataCatalogRef } from "../connections/types/ducklake_catalog";
import {
   CommitOutcomeUnknownError,
   createIsolatedBuildSession,
   type IsolatedSessionConnection,
} from "../materialization/run/materialization_build_session";
import type { Environment } from "../environment/environment";
import type { LoadedEnvironmentsReader } from "../server_root/environment_ports";
import * as tableLoad from "./storage_table_load";
import { canonicalSha } from "../core/package_revision";
import * as pgConninfo from "../connections/postgres_conninfo";
import {
   CommittedLoadError,
   FlushOutcomeUnknownError,
   LOAD_RECORD_PREFIX,
   PostApplyError,
   objectUnreadable,
} from "./storage_table_load";
import { LoadRefusalError, loadLayout } from "./storage_table_sql";
import { ownedTableComment } from "../materialization/run/table_ownership";
import { DUCKDB_STATEMENT_SEPARATOR } from "../duckdb/single_select";

const SERVER_SRC = resolve(__dirname, "../..");
const REPO_ROOT = resolve(__dirname, "../../../../..");

/** The admin with a catalog database nothing listens on: a load that passes validation fails reaching it. */
const admin = new CatalogAdmin({
   catalogDatabase: "host=127.0.0.1 port=1 dbname=none connect_timeout=1",
});

const valid = {
   commitMessage: "nightly charges",
   mode: "merge",
   key: ["id"],
   objects: ["gs://b/p/a.parquet", "gs://b/p/b.parquet"],
};

async function refusal(body: unknown): Promise<CatalogAdminError> {
   const error = await admin.loadTable("c", "s", "t", body).then(
      () => undefined,
      (e) => e,
   );
   expect(error).toBeInstanceOf(CatalogAdminError);
   return error as CatalogAdminError;
}

describe("a schema name", () => {
   it("may not start with the metadata catalogs' prefix, on a create or a drop", async () => {
      for (const attempt of [
         () => admin.createSchema("c", "__ducklake_metadata_x", {}, false),
         () => admin.deleteSchema("c", "__ducklake_metadata_x"),
         () => admin.deleteSchema("c", "__DuckLake_Metadata_x"),
      ]) {
         const error = await attempt().then(
            () => undefined,
            (e) => e,
         );
         expect(error).toBeInstanceOf(CatalogAdminError);
         expect([
            (error as CatalogAdminError).status,
            (error as CatalogAdminError).reason,
         ]).toEqual([400, "SCHEMA_RESERVED"]);
      }
   });
});

describe("a catalog's dataInliningRowLimit", () => {
   it("answers 400 for a number past the safe integers, on a create and on a PATCH, before any Postgres lookup", async () => {
      for (const attempt of [
         () =>
            admin.createCatalog({
               name: "c",
               dataPath: "/tmp/lake",
               dataInliningRowLimit: 2 ** 53,
            }),
         () => admin.updateCatalog("c", { dataInliningRowLimit: 2 ** 53 }),
      ]) {
         const error = await attempt().then(
            () => undefined,
            (e) => e,
         );
         expect(error).toBeInstanceOf(CatalogAdminError);
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
      }
   });
});

describe("a catalog name DuckDB reserves", () => {
   // Refused as a 400 before any Postgres lookup: this admin's catalog
   // database is unreachable, so reaching it would fail differently.
   it.each(["main", "System", "TEMP", "memory", "information_schema"])(
      "is a 400 on every catalog route, before any Postgres lookup, for %p",
      async (name) => {
         for (const attempt of [
            () => admin.createCatalog({ name, dataPath: "/tmp/lake" }),
            () => admin.listTables(name),
            () => admin.deleteTable(name, "s", "t"),
            () => admin.loadTable(name, "s", "t", valid),
            () => admin.getCatalog(name),
            () => admin.putTable(name, "s", "t", { source }, false),
            () => admin.deleteSnapshots(name, new Date(0)),
            () => admin.getLoad(name, "s", "t", "load-id"),
            () => admin.listLoads(name, "s", "t", 10),
         ]) {
            const error = await attempt().then(
               () => undefined,
               (e) => e,
            );
            expect(error).toBeInstanceOf(CatalogAdminError);
            expect([
               (error as CatalogAdminError).status,
               (error as CatalogAdminError).reason,
            ]).toEqual([400, "INVALID_REQUEST"]);
            expect(String((error as Error).message)).toMatch(/DuckDB reserves/);
         }
      },
   );
});

const source = { uri: "gs://b/p/a.parquet", format: "parquet" };

/** What an attempt answers, or undefined when it got past every refusal and failed connecting to the catalog database. */
async function refusalOf(attempt: () => Promise<unknown>) {
   const error = await attempt().then(
      () => undefined,
      (e) => e,
   );
   if (error instanceof CatalogAdminError) return [error.status, error.reason];
   // DuckDB's attach (a PUT or DELETE) and node-pg's lock client (a load) word it differently, and Windows drops port 1 rather than refusing it.
   expect(String(error?.message)).toMatch(
      /port 1 failed: (Connection refused|timeout expired)|(ECONNREFUSED|ETIMEDOUT) 127\.0\.0\.1:1/,
   );
   return undefined;
}

describe("the main schema", () => {
   it("is refused as the target of a load, in any case, before the catalog database is reached", async () => {
      for (const schema of ["main", "Main", "MAIN"]) {
         const error = await admin.loadTable("c", schema, "t", valid).then(
            () => undefined,
            (e) => e,
         );
         expect(error).toBeInstanceOf(CatalogAdminError);
         expect([
            schema,
            (error as CatalogAdminError).status,
            (error as CatalogAdminError).reason,
         ]).toEqual([schema, 400, "SCHEMA_RESERVED"]);
         // It says where tables go, which a schema create's refusal has no need to.
         expect((error as CatalogAdminError).message).toContain(
            "PUT /catalogs/{catalog}/schemas/{schema}",
         );
      }
      const create = await admin
         .createSchema("c", "main", {}, false)
         .catch((e) => e);
      expect((create as CatalogAdminError).message).not.toContain("PUT");
   });

   it("is not refused as the target of a table PUT or DELETE", async () => {
      for (const schema of ["main", "Main", "MAIN"]) {
         for (const attempt of [
            () => admin.putTable("c", schema, "t", { source }, false),
            () => admin.deleteTable("c", schema, "t"),
         ]) {
            // Past every refusal, it fails reaching the unreachable catalog database.
            expect(await refusalOf(attempt)).toBeUndefined();
         }
      }
   });
});

describe("a storage destination's schema", () => {
   const CATALOG_DATABASE =
      "host=127.0.0.1 port=1 dbname=none connect_timeout=1";
   const lake = (
      name: string,
      metadataSchema: string,
      destinationSchema?: string,
      postgresConnection: object = {
         connectionString: CATALOG_DATABASE,
      },
   ) => ({
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection,
            metadataSchema,
         },
         ...(destinationSchema ? { destinationSchema } : {}),
      },
   });
   interface StubEnvironment {
      name: string;
      destinations: ReturnType<typeof lake>[];
      connections?: ReturnType<typeof lake>[];
      syncSchemas?: string[];
      /** The order in which the environment is told to forget a landed schema, among the statements sent. */
      log?: string[];
   }
   const adminOver = (
      environments: StubEnvironment[],
      catalogDatabase = CATALOG_DATABASE,
   ) =>
      new CatalogAdmin(
         { catalogDatabase },
         fakeOf<LoadedEnvironmentsReader>({
            getLoadedEnvironments: () =>
               environments.map((e) =>
                  fakeOf<Environment>({
                     getEnvironmentName: () => e.name,
                     listStorageDestinations: () => e.destinations,
                     listApiConnections: () => e.connections ?? [],
                     syncSchemasIn: () => e.syncSchemas ?? [],
                     forgetLanded: (_lake: unknown, schema: string) => {
                        e.log?.push(`forget ${schema}`);
                     },
                  }),
               ),
         }),
      );
   const put = (a: CatalogAdmin, schema: string, catalog = "c") =>
      refusalOf(() => a.putTable(catalog, schema, "t", { source }, false));
   const load = (a: CatalogAdmin, schema: string, catalog = "c") =>
      refusalOf(() => a.loadTable(catalog, schema, "t", valid));

   it("is refused as the target of a table PUT and a load, naming the destination, in any case, before the catalog database is reached", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      for (const schema of ["materialized", "Materialized"]) {
         const expected = [409, "SCHEMA_IS_DESTINATION"];
         expect(await put(a, schema)).toEqual(expected);
         expect(await load(a, schema)).toEqual(expected);
      }
      const error = await a
         .putTable("c", "materialized", "t", { source }, false)
         .catch((e) => e);
      expect((error as CatalogAdminError).message).toContain("prod");
      expect((error as CatalogAdminError).message).toContain("dest");
      expect((error as CatalogAdminError).message).toContain(
         "built by Publisher",
      );
   });

   it("is refused as a sync's, to a table PUT, a load and a table or schema DELETE, but not to a compaction", async () => {
      const a = adminOver([
         { name: "prod", destinations: [], syncSchemas: ["shop"] },
      ]);
      const expected = [409, "SCHEMA_IS_DESTINATION"];
      for (const schema of ["shop", "Shop"]) {
         expect(await put(a, schema)).toEqual(expected);
         expect(await load(a, schema)).toEqual(expected);
         expect(await refusalOf(() => a.deleteTable("c", schema, "t"))).toEqual(
            expected,
         );
         expect(await refusalOf(() => a.deleteSchema("c", schema))).toEqual(
            expected,
         );
      }
      const error = await a
         .putTable("c", "shop", "t", { source }, false)
         .catch((e) => e);
      expect((error as CatalogAdminError).message).toContain("a sync's schema");
      expect((error as CatalogAdminError).message).toContain("prod");
      // Another schema passes the refusal, and a compaction changes no row.
      expect(await put(a, "orders")).toBeUndefined();
      expect(
         await refusalOf(() => a.compactTable("c", "shop", "t", {})),
      ).toBeUndefined();
   });

   it("is refused again, with the schema's lock held, to a schema drop for a sync declared since the request was admitted", async () => {
      const environment: StubEnvironment = {
         name: "prod",
         destinations: [],
         syncSchemas: [],
      };
      const a = adminOver([environment]);
      const sent: string[] = [];
      const internals = a as unknown as Record<string, unknown>;
      // The sync is declared as the lock is confirmed held, after the admission check passed.
      const locked = spyOn(
         internals,
         "withSchemaLock" as never,
      ).mockImplementation(((
         _c: string,
         _s: string,
         fn: (held: () => Promise<void>) => unknown,
      ) =>
         fn(async () => {
            environment.syncSchemas = ["shop"];
         })) as never);
      const attached = spyOn(
         internals,
         "withAttached" as never,
      ).mockImplementation(((
         _n: string,
         _m: string,
         fn: (s: unknown) => unknown,
      ) =>
         fn({
            runSQL: async (sql: string) => {
               sent.push(sql);
            },
         })) as never);
      try {
         expect(await refusalOf(() => a.deleteSchema("c", "shop"))).toEqual([
            409,
            "SCHEMA_IS_DESTINATION",
         ]);
         expect(sent).toEqual([]);
      } finally {
         locked.mockRestore();
         attached.mockRestore();
      }
   });

   it("has the environments forget a schema they landed once its drop has been sent, not before", async () => {
      const log: string[] = [];
      const a = adminOver([{ name: "prod", destinations: [], log }]);
      const internals = a as unknown as Record<string, unknown>;
      const locked = spyOn(
         internals,
         "withSchemaLock" as never,
      ).mockImplementation(((
         _c: string,
         _s: string,
         fn: (held: () => Promise<void>) => unknown,
      ) => fn(async () => undefined)) as never);
      const attached = spyOn(
         internals,
         "withAttached" as never,
      ).mockImplementation(((
         _n: string,
         _m: string,
         fn: (s: unknown) => unknown,
      ) =>
         fn({
            runSQL: async (sql: string) => {
               log.push(sql);
            },
         })) as never);
      try {
         await a.deleteSchema("c", "shop");
         expect(log).toEqual([
            expect.stringContaining("DROP SCHEMA"),
            "forget shop",
         ]);
      } finally {
         locked.mockRestore();
         attached.mockRestore();
      }
   });

   it("is refused as the target of a define, as of a copy", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      expect(
         await refusalOf(() =>
            a.putTable(
               "c",
               "Materialized",
               "t",
               { columnsFrom: { objects: ["o"] } },
               true,
            ),
         ),
      ).toEqual([409, "SCHEMA_IS_DESTINATION"]);
   });

   it("is main when the destination sets no destinationSchema: a PUT is refused as the destination's, a load as reserved", async () => {
      const a = adminOver([
         { name: "prod", destinations: [lake("dest", "c")] },
      ]);
      expect(await put(a, "main")).toEqual([409, "SCHEMA_IS_DESTINATION"]);
      expect(await load(a, "main")).toEqual([400, "SCHEMA_RESERVED"]);
   });

   it("is refused as the target of a compaction, which would rewrite a build table; main is refused only when the destination is on it", async () => {
      const compact = (a: CatalogAdmin, schema: string) =>
         refusalOf(() => a.compactTable("c", schema, "t", {}));
      const named = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      for (const schema of ["materialized", "Materialized"]) {
         expect(await compact(named, schema)).toEqual([
            409,
            "SCHEMA_IS_DESTINATION",
         ]);
      }
      // Another schema, and main with no destination on it, pass the refusal and fail reaching the unreachable catalog database.
      expect(await compact(named, "staging")).toBeUndefined();
      expect(await compact(named, "main")).toBeUndefined();
      const onMain = adminOver([
         { name: "prod", destinations: [lake("dest", "c")] },
      ]);
      expect(await compact(onMain, "main")).toEqual([
         409,
         "SCHEMA_IS_DESTINATION",
      ]);
   });

   it("is refused as the target of a schema DELETE, which would cascade over every build table", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      for (const schema of ["materialized", "Materialized"]) {
         expect(await refusalOf(() => a.deleteSchema("c", schema))).toEqual([
            409,
            "SCHEMA_IS_DESTINATION",
         ]);
      }
      // Another schema, and another catalog's, pass the refusal and fail reaching the unreachable catalog database.
      expect(
         await refusalOf(() => a.deleteSchema("c", "staging")),
      ).toBeUndefined();
      expect(
         await refusalOf(() => a.deleteSchema("other", "materialized")),
      ).toBeUndefined();
   });

   it("is refused as the schema of a table DELETE, which would drop a build table Publisher may be serving (0.26.0), in any case; every other schema is left alone", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      for (const schema of ["materialized", "Materialized"]) {
         expect(await refusalOf(() => a.deleteTable("c", schema, "t"))).toEqual(
            [409, "SCHEMA_IS_DESTINATION"],
         );
      }
      // Another schema, and another catalog's, pass the refusal and fail reaching the unreachable catalog database.
      expect(
         await refusalOf(() => a.deleteTable("c", "staging", "t")),
      ).toBeUndefined();
      expect(
         await refusalOf(() => a.deleteTable("other", "materialized", "t")),
      ).toBeUndefined();
      expect(await put(a, "staging")).toBeUndefined();
      expect(await put(a, "main")).toBeUndefined();
   });

   it("is refused as main's, for a table DELETE, when the destination builds into main", async () => {
      const a = adminOver([
         { name: "prod", destinations: [lake("dest", "c")] },
      ]);
      expect(await refusalOf(() => a.deleteTable("c", "main", "t"))).toEqual([
         409,
         "SCHEMA_IS_DESTINATION",
      ]);
   });

   it("is refused when the destination names the catalog's database as another role, or by its fields", async () => {
      for (const postgresConnection of [
         {
            connectionString:
               "dbname=none user=tier password=other port=1 host=127.0.0.1 sslmode=disable",
         },
         { connectionString: "postgres://tier:other@127.0.0.1:1/none" },
         {
            host: "127.0.0.1",
            port: 1,
            databaseName: "none",
            userName: "tier",
            password: "other",
         },
      ]) {
         const a = adminOver([
            {
               name: "prod",
               destinations: [
                  lake("dest", "c", "materialized", postgresConnection),
               ],
            },
         ]);
         expect(await put(a, "materialized")).toEqual([
            409,
            "SCHEMA_IS_DESTINATION",
         ]);
      }
   });

   it("is refused when the catalog connection names no host, which its keys fall back to the whole string for", async () => {
      for (const connectionString of ["dbname=x", "service=lake dbname=x"]) {
         const a = adminOver(
            [
               {
                  name: "prod",
                  destinations: [
                     lake("dest", "c", "materialized", { connectionString }),
                  ],
               },
            ],
            connectionString,
         );
         expect([
            connectionString,
            await put(a, "materialized"),
            await load(a, "materialized"),
         ]).toEqual([
            connectionString,
            [409, "SCHEMA_IS_DESTINATION"],
            [409, "SCHEMA_IS_DESTINATION"],
         ]);
      }
   });

   it("is not refused when the destination names another database of the same server", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [
               lake("dest", "c", "materialized", {
                  connectionString: "host=127.0.0.1 port=1 dbname=elsewhere",
               }),
            ],
         },
      ]);
      expect(await put(a, "materialized")).toBeUndefined();
   });

   it("is not refused when the destination overlaps the catalog by data path alone", async () => {
      const elsewhere = lake("dest", "c", "materialized", {
         connectionString: "host=127.0.0.1 port=1 dbname=elsewhere",
      });
      const dest = {
         ...elsewhere,
         ducklakeConnection: {
            ...elsewhere.ducklakeConnection,
            storage: { bucketUrl: "s3://bucket/lake/dest" },
         },
      };
      // Only a data path set on the admin's own storage can overlap one; the listener's config types it away.
      const a = new CatalogAdmin(
         {
            catalogDatabase: CATALOG_DATABASE,
            storage: { bucketUrl: "s3://bucket/lake" } as never,
         },
         fakeOf<LoadedEnvironmentsReader>({
            getLoadedEnvironments: () => [
               fakeOf<Environment>({
                  getEnvironmentName: () => "prod",
                  listStorageDestinations: () => [dest as never],
                  listApiConnections: () => [],
                  syncSchemasIn: () => [],
               }),
            ],
         }),
      );
      expect(await put(a, "materialized")).toBeUndefined();
   });

   it("is refused only on the catalog the destination uses", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [lake("dest", "c", "materialized")],
         },
      ]);
      expect(await put(a, "materialized", "other")).toBeUndefined();
      expect(await load(a, "materialized", "other")).toBeUndefined();
   });

   it("counts a destination of any loaded environment, read at each write", async () => {
      const environments: StubEnvironment[] = [
         { name: "a", destinations: [] },
         { name: "b", destinations: [] },
      ];
      const a = adminOver(environments);
      expect(await put(a, "materialized")).toBeUndefined();
      environments[1].destinations = [lake("late", "c", "materialized")];
      expect(await put(a, "materialized")).toEqual([
         409,
         "SCHEMA_IS_DESTINATION",
      ]);
   });

   it("counts only a storage destination: a connection's destinationSchema refuses nothing", async () => {
      const a = adminOver([
         {
            name: "prod",
            destinations: [],
            connections: [lake("db_x", "c", "materialized")],
         },
      ]);
      expect(await put(a, "materialized")).toBeUndefined();
      expect(await load(a, "materialized")).toBeUndefined();
   });

   it("refuses nothing when the admin API has no environments to ask", async () => {
      expect(await put(admin, "materialized")).toBeUndefined();
   });
});

describe("a load's request body", () => {
   it("passes validation when every rule is met, and only then reaches the catalog database", async () => {
      const error = await admin
         .loadTable("c", "s", "t", {
            ...valid,
            cursor: "created",
         })
         .then(
            () => undefined,
            (e) => e,
         );
      expect(error).toBeDefined();
      expect((error as CatalogAdminError).reason).not.toBe("INVALID_REQUEST");
      // A keyless replace needs a guard, not a key.
      const replace = await admin
         .loadTable("c", "s", "t", {
            mode: "replace",
            maxDeletedRows: 0,
            objects: ["o"],
         })
         .then(
            () => undefined,
            (e) => e,
         );
      expect((replace as CatalogAdminError).reason).not.toBe("INVALID_REQUEST");
   });

   it.each([
      ["a body that is not an object", [valid], "body must be a JSON object"],
      ["no body", undefined, "body must be a JSON object"],
      ["an unknown key", { ...valid, bogus: 1 }, "Unknown key 'bogus'."],
      ["a loadId, which is gone", { ...valid, loadId: "x" }, "Unknown key"],
      [
         "an empty commitMessage",
         { ...valid, commitMessage: "" },
         "'commitMessage'",
      ],
      [
         "a commitMessage that is not text",
         { ...valid, commitMessage: 1 },
         "'commitMessage'",
      ],
      [
         "a commitMessage over 1024 characters",
         { ...valid, commitMessage: "a".repeat(1025) },
         "'commitMessage'",
      ],
      [
         "a commitMessage with a NUL",
         { ...valid, commitMessage: "a\0b" },
         "no NUL",
      ],
      [
         "a commitMessage holding the statement separator",
         { ...valid, commitMessage: `a ${DUCKDB_STATEMENT_SEPARATOR} b` },
         "statement separator",
      ],
      ["no mode", { ...valid, mode: undefined }, "'mode'"],
      ["a refresh mode", { ...valid, mode: "refresh" }, "'mode'"],
      [
         "a merge with no key",
         { ...valid, key: undefined },
         "A merge needs a 'key'",
      ],
      ["an empty key", { ...valid, key: [] }, "at least one column"],
      [
         "a key of 17 columns",
         { ...valid, key: Array.from({ length: 17 }, (_, i) => `k${i}`) },
         "'key'",
      ],
      ["a repeated key column", { ...valid, key: ["id", "id"] }, "'key'"],
      ["an uppercase key column", { ...valid, key: ["ID"] }, "'key'"],
      ["a key column that is not text", { ...valid, key: [1] }, "'key'"],
      [
         "a negative maxDeletedRows",
         { ...valid, mode: "replace", maxDeletedRows: -1 },
         "non-negative integer",
      ],
      [
         "a fractional maxDeletedRows",
         { ...valid, mode: "replace", maxDeletedRows: 1.5 },
         "non-negative integer",
      ],
      [
         "a textual maxDeletedRows",
         { ...valid, mode: "replace", maxDeletedRows: "1" },
         "non-negative integer",
      ],
      [
         "a negative maxDeletedRows on a merge",
         { ...valid, maxDeletedRows: -1 },
         "non-negative integer",
      ],
      [
         "a maxReplacedRows on a replace",
         { ...valid, mode: "replace", maxReplacedRows: 0 },
         "'maxReplacedRows' applies only to a merge",
      ],
      [
         "a negative maxReplacedRows",
         { ...valid, maxReplacedRows: -1 },
         "non-negative integer",
      ],
      [
         "a fractional maxReplacedRows",
         { ...valid, maxReplacedRows: 1.5 },
         "non-negative integer",
      ],
      [
         "a textual maxReplacedRows",
         { ...valid, maxReplacedRows: "1" },
         "non-negative integer",
      ],
      [
         "a missingColumns that is neither write_null nor refuse",
         { ...valid, missingColumns: "ignore" },
         "'missingColumns'",
      ],
      [
         "a scope on a merge",
         { ...valid, scope: { column: "r", values: ["a"] } },
         "'scope' applies only to a keyed replace",
      ],
      [
         "a scope on a keyless replace",
         {
            mode: "replace",
            objects: ["o"],
            scope: { column: "r", values: ["a"] },
         },
         "'scope' applies only to a keyed replace",
      ],
      [
         "a scope that is not an object",
         { ...valid, mode: "replace", scope: "r" },
         "'scope' must be an object",
      ],
      [
         "a scope with an unknown key",
         {
            ...valid,
            mode: "replace",
            scope: { column: "r", values: ["a"], extra: 1 },
         },
         "Unknown key 'scope.extra'",
      ],
      [
         "a scope column that is not a lowercase name",
         { ...valid, mode: "replace", scope: { column: "R", values: ["a"] } },
         "'scope.column'",
      ],
      [
         "a scope with no values",
         { ...valid, mode: "replace", scope: { column: "r", values: [] } },
         "'scope.values'",
      ],
      [
         "a scope with 1001 values",
         {
            ...valid,
            mode: "replace",
            scope: {
               column: "r",
               values: Array.from({ length: 1001 }, (_, i) => `v${i}`),
            },
         },
         "'scope.values'",
      ],
      [
         "a scope value that is not text",
         { ...valid, mode: "replace", scope: { column: "r", values: [1] } },
         "'scope.values'",
      ],
      [
         "a scope value with a NUL",
         { ...valid, mode: "replace", scope: { column: "r", values: ["a\0"] } },
         "'scope.values'",
      ],
      [
         "a scope value holding the statement separator",
         {
            ...valid,
            mode: "replace",
            scope: { column: "r", values: [DUCKDB_STATEMENT_SEPARATOR] },
         },
         "'scope.values'",
      ],
      ["an empty author", { ...valid, author: "" }, "'author'"],
      ["an author that is not text", { ...valid, author: 1 }, "'author'"],
      [
         "an author of 256 characters",
         { ...valid, author: "a".repeat(256) },
         "'author'",
      ],
      ["an author with a NUL", { ...valid, author: "a\0b" }, "no NUL"],
      [
         "an author holding the statement separator",
         { ...valid, author: `a ${DUCKDB_STATEMENT_SEPARATOR} b` },
         "statement separator",
      ],
      ["no objects", { ...valid, objects: undefined }, "at least one object"],
      [
         "an empty objects list",
         { ...valid, objects: [] },
         "at least one object",
      ],
      [
         "1001 objects",
         { ...valid, objects: Array.from({ length: 1001 }, (_, i) => `o${i}`) },
         "'objects'",
      ],
      ["a repeated object", { ...valid, objects: ["o", "o"] }, "'objects'"],
      ["an empty object name", { ...valid, objects: [""] }, "'objects'"],
      ["an object that is not text", { ...valid, objects: [1] }, "'objects'"],
      [
         "a cursor that is not a lowercase name",
         { ...valid, cursor: "Created" },
         "'cursor'",
      ],
      ["a cursor that is not text", { ...valid, cursor: 1 }, "'cursor'"],
   ])(
      "refuses %s as a 400 before taking any lock",
      async (_name, body, message) => {
         const error = await refusal(body);
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
         expect(error.message).toContain(message);
      },
   );

   it("takes what the loads patch made optional: a merge's maxDeletedRows, a replace with none, and each new field", async () => {
      for (const body of [
         { ...valid, maxDeletedRows: 1 },
         { ...valid, maxReplacedRows: 0, missingColumns: "refuse" },
         { ...valid, missingColumns: "write_null", author: "a".repeat(255) },
         { mode: "replace", key: ["id"], objects: ["o"] },
         { mode: "replace", objects: ["o"] },
         {
            mode: "replace",
            key: ["id"],
            objects: ["o"],
            scope: {
               column: "region",
               values: Array.from({ length: 1000 }, (_, i) => `v${i}`),
            },
         },
         {
            mode: "replace",
            key: ["id"],
            objects: ["o"],
            scope: { column: "region", values: [""] },
         },
      ]) {
         const error = await admin.loadTable("c", "s", "t", body).then(
            () => undefined,
            (e) => e,
         );
         expect((error as CatalogAdminError).reason).not.toBe(
            "INVALID_REQUEST",
         );
      }
   });

   it("takes a commitMessage of 1024 characters, or none", async () => {
      for (const commitMessage of [
         "a".repeat(1024),
         "😀".repeat(1024),
         undefined,
      ]) {
         const error = await admin
            .loadTable("c", "s", "t", { ...valid, commitMessage })
            .then(
               () => undefined,
               (e) => e,
            );
         expect((error as CatalogAdminError).reason).not.toBe(
            "INVALID_REQUEST",
         );
      }
   });

   it("accepts 16 key columns and 1000 objects", async () => {
      const error = await admin
         .loadTable("c", "s", "t", {
            ...valid,
            key: Array.from({ length: 16 }, (_, i) => `k${i}`),
            objects: Array.from({ length: 1000 }, (_, i) => `o${i}`),
         })
         .then(
            () => undefined,
            (e) => e,
         );
      expect((error as CatalogAdminError).reason).not.toBe("INVALID_REQUEST");
   });

   it("names the catalog, schema and table as plain identifiers", async () => {
      for (const [c, s, t] of [
         ["c-x", "s", "t"],
         ["c", "s.s", "t"],
         ["c", "s", "t t"],
      ]) {
         const error = await admin.loadTable(c, s, t, valid).then(
            () => undefined,
            (e) => e,
         );
         expect((error as CatalogAdminError).reason).toBe("INVALID_REQUEST");
      }
   });
});

describe("an Idempotency-Key", () => {
   const refusedKey = async (key: string) => {
      const error = await admin.loadTable("c", "s", "t", valid, key).then(
         () => undefined,
         (e) => e,
      );
      return error as CatalogAdminError;
   };

   it("is refused when empty or longer than 255 characters, before taking any lock", async () => {
      for (const key of ["", "k".repeat(256)]) {
         const error = await refusedKey(key);
         expect([error.status, error.reason]).toEqual([400, "INVALID_REQUEST"]);
         expect(error.message).toContain("'Idempotency-Key'");
      }
   });

   it("is taken at 255 characters, and only then reaches the catalog database", async () => {
      expect((await refusedKey("k".repeat(255))).reason).not.toBe(
         "INVALID_REQUEST",
      );
   });
});

describe("a load list's cursor", () => {
   it("is refused as a 400 when it is not one this server gave, before the catalog database is reached", async () => {
      for (const after of ["", "!!", "MQ==x", "bm9wZQ", "LTE"]) {
         const error = await admin.listLoads("c", "s", "t", 10, after).then(
            () => undefined,
            (e) => e,
         );
         expect(error).toBeInstanceOf(CatalogAdminError);
         expect([
            after,
            (error as CatalogAdminError).status,
            (error as CatalogAdminError).reason,
         ]).toEqual([after, 400, "INVALID_REQUEST"]);
      }
   });
});

describe("a table's recorded loads", () => {
   const ID = (n: number) => `aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa${n}`;
   const record = (n: number, overrides: Record<string, unknown> = {}) =>
      JSON.stringify({
         publisherLoad: 1,
         id: ID(n),
         table: "s.t",
         requestDigest: "d",
         mode: "merge",
         result: { rowCount: n },
         ...overrides,
      });
   const row = (snapshot: number, extra: string) => ({
      snapshot_id: snapshot,
      committed_at: "2026-01-01T00:00:00.000Z",
      author: "publisher-admin",
      commit_message: null,
      commit_extra_info: extra,
   });
   // Newest first, as the catalog database answers: a corrupt record, and one that is another table's, among the real ones.
   const stored = [
      row(9, record(9)),
      row(8, '{"publisherLoad":1,{'),
      row(7, record(7, { table: "s.other" })),
      row(6, record(6)),
   ];
   /** The catalog database as readLoads sees it: it honors the query's `snapshot_id <` bound and LIMIT. */
   const reading = () => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const pg = async (sql: string) => {
         const below = Number(
            sql.match(/snapshot_id < (\d+)/)?.[1] ?? Infinity,
         );
         const limit = Number(sql.match(/LIMIT (\d+)/)![1]);
         return stored.filter((r) => r.snapshot_id < below).slice(0, limit);
      };
      spyOn(internals, "requireCatalog" as never).mockResolvedValue(
         undefined as never,
      );
      spyOn(internals, "withCatalogDatabase" as never).mockImplementation(((
         fn: (pg: unknown) => unknown,
      ) => fn(pg)) as never);
      return target;
   };

   it("lists only the table's own loads, and a skipped record does not end the pages early", async () => {
      const target = reading();
      const first = await target.listLoads("c", "s", "t", 3);
      expect(first.items.map((l) => l.id)).toEqual([ID(9)]);
      expect(first.nextCursor).toBeDefined();
      const second = await target.listLoads("c", "s", "t", 3, first.nextCursor);
      expect(second.items.map((l) => l.id)).toEqual([ID(6)]);
      expect(second.nextCursor).toBeUndefined();
   });

   it("finds a load by its id in any case, and not by another record's", async () => {
      const target = reading();
      expect(
         (await target.getLoad("c", "s", "t", ID(9).toUpperCase())).id,
      ).toBe(ID(9));
      // The fake database returns every row whatever the id asked for: a record that is not that id's must not come back.
      const missing = await target
         .getLoad("c", "s", "t", ID(5))
         .catch((e) => e);
      expect(missing).toBeInstanceOf(CatalogAdminError);
      expect((missing as CatalogAdminError).reason).toBe("LOAD_NOT_FOUND");
   });
});

describe("a load that committed but whose record cannot be read back", () => {
   const failure = async (key?: string) => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      // The schema exists; no load is recorded, before or after the commit.
      const pg = async (sql: string) =>
         sql.includes("ducklake_schema") ? [{}] : [];
      const spies = [
         spyOn(target, "withTableLock").mockImplementation(((
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
         ) =>
            fn({
               pg,
               pgAfterCommit: pg,
               assertLockHeld: async () => undefined,
               tag: "publisher-load:00ff00ff00ff00ff",
               fence: async () => ({ ended: 0, stuck: [] }),
            })) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(tableLoad, "mergeStorageTable").mockResolvedValue({
            result: {
               rowsInserted: 1,
               rowsReplaced: 0,
               rowsUnchanged: 0,
               rowsDeleted: 0,
               rowCount: 1,
               cursorMax: null,
            },
            committedAfter: 5,
         } as never),
      ];
      try {
         return (await target
            .loadTable("c", "s", "t", valid, key)
            .catch((e) => e)) as Error;
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   };

   it("tells a keyed caller that the same key replays it", async () => {
      const error = await failure("run-1");
      expect(error.message).toContain("committed, but its record could not");
      expect(error.message).toContain("same Idempotency-Key replays it");
      expect(error.message).not.toContain("safe");
   });

   it("tells an unkeyed caller that a retry runs the load again", async () => {
      const error = await failure();
      expect(error.message).toContain("a retry runs the load again");
      expect(error.message).not.toContain("safe");
   });
});

describe("a load's failure as an admin refusal", () => {
   const failure = (error: unknown) =>
      (
         admin as unknown as { loadFailure(error: unknown): unknown }
      ).loadFailure(error);

   it("answers a refusal of the load as a 422 with its detail", () => {
      const mapped = failure(
         new LoadRefusalError("LOAD_DELETE_LIMIT_EXCEEDED", "too many", {
            wouldDelete: 4,
         }),
      ) as CatalogAdminError;
      expect([mapped.status, mapped.reason, mapped.detail]).toEqual([
         422,
         "LOAD_DELETE_LIMIT_EXCEEDED",
         { wouldDelete: 4 },
      ]);
   });

   it("answers DuckLake's commit conflict as a retryable 409", () => {
      const mapped = failure(
         new Error(
            'TransactionContext Error: Failed to commit: Transaction conflict - attempting to insert into table with name "t" - but another transaction has dropped it',
         ),
      ) as CatalogAdminError;
      expect([mapped.status, mapped.reason]).toEqual([409, "LOAD_CONFLICT"]);
   });

   it("answers a table another request created first as a retryable 409", () => {
      const mapped = failure(
         new Error('Catalog Error: Table with name "t" already exists!'),
      ) as CatalogAdminError;
      expect([mapped.status, mapped.reason]).toEqual([409, "LOAD_CONFLICT"]);
   });

   it("answers a schema dropped before the transaction began as a 404", () => {
      const mapped = failure(
         new Error(
            'Binder Error: Schema "s" not found in DuckLakeCatalog "lake"',
         ),
      ) as CatalogAdminError;
      expect([mapped.status, mapped.reason]).toEqual([404, "SCHEMA_NOT_FOUND"]);
   });

   it("keeps the admin refusals a load can meet, and leaves any other failure to answer 500", () => {
      const busy = new CatalogAdminError(503, "LOAD_BUSY", "busy");
      expect(failure(busy)).toBe(busy);
      const outside = failure(
         new BadRequestError(
            "The object must sit under the catalog's data path (/d/).",
         ),
      ) as CatalogAdminError;
      expect([outside.status, outside.reason]).toEqual([
         400,
         "OBJECT_OUTSIDE_DATA_PATH",
      ]);
      const other = new Error("boom");
      expect(failure(other)).toBe(other);
   });

   it("answers DuckDB's out-of-memory and spill-cap failures as a 422 LOAD_TOO_LARGE with the way out", () => {
      for (const message of [
         "Out of Memory Error: failed to pin block of size 256.0 KiB (1.3 GiB/1.3 GiB used)",
         "Out of Memory Error: failed to offload data block of size 256.0 KiB (5.9 GiB/6.0 GiB used).",
      ]) {
         const mapped = failure(new Error(message)) as CatalogAdminError;
         expect(mapped).toBeInstanceOf(CatalogAdminError);
         expect([mapped.status, mapped.reason]).toEqual([
            422,
            "LOAD_TOO_LARGE",
         ]);
         expect(mapped.message).toContain(message.replace(/\.$/, ""));
         expect(mapped.message).toContain("key");
         expect(mapped.message).toContain("admin.memoryLimit");
         expect(mapped.message).toContain("duckdb.memoryLimit");
      }
   });

   it("leaves a failure that only quotes DuckDB's out-of-memory words alone", () => {
      // DuckDB 1.5.5's own texts for a cast of a value that says it, and a
      // column named after the spill cap.
      for (const message of [
         "Conversion Error: Could not convert string 'Out of Memory Error' to INT32 when casting from source column v",
         'Binder Error: Referenced column "max_temp_directory_size" not found in FROM clause!',
      ]) {
         expect(failure(new Error(message))).not.toBeInstanceOf(
            CatalogAdminError,
         );
      }
   });

   it("advises a keyed load to split its objects, not to give a key it has", () => {
      const mapped = (
         admin as unknown as {
            loadFailure(error: unknown, keyed: boolean): CatalogAdminError;
         }
      ).loadFailure(
         new Error("Out of Memory Error: failed to pin block"),
         true,
      );
      expect(mapped.reason).toBe("LOAD_TOO_LARGE");
      expect(mapped.message).toContain("Split the load's objects");
      expect(mapped.message).not.toContain("a key");
   });

   it("quotes only the first line of DuckDB's message, which goes on to advise PRAGMA and SET a caller cannot run", () => {
      const mapped = failure(
         new Error(
            "Out of Memory Error: failed to offload data block of size 256.0 KiB (5.9 GiB/6.0 GiB used).\nThis limit was set by the 'max_temp_directory_size' setting.\nYou can adjust this setting, by using (for example) PRAGMA max_temp_directory_size='10GiB'\n\nPossible solutions:\n* Reducing the number of threads (SET threads=X)",
         ),
      ) as CatalogAdminError;
      expect(mapped.reason).toBe("LOAD_TOO_LARGE");
      expect(mapped.message).toContain("6.0 GiB used)");
      expect(mapped.message).not.toMatch(/PRAGMA|SET threads|\n/);
   });

   it("leaves a transaction conflict after the load committed to answer 500, not as a 409 that says nothing was written", () => {
      const flush = new CommittedLoadError(
         new Error("Transaction conflict - attempting to insert"),
      );
      const mapped = failure(flush);
      expect(mapped).not.toBeInstanceOf(CatalogAdminError);
      expect((mapped as Error).message).toContain("Transaction conflict");
   });

   it("leaves an out-of-memory after the load committed to answer 500, since the rows are written", () => {
      const flush = new CommittedLoadError(
         new Error(
            "Out of Memory Error: failed to pin block of size 256.0 KiB",
         ),
      );
      const mapped = failure(flush);
      expect(mapped).not.toBeInstanceOf(CatalogAdminError);
      expect((mapped as Error).message).toContain("failed to pin block");
   });

   it("leaves a failure in the flush after a load that changed nothing to answer 500, not a 422 or 409 whose advice is for the load", () => {
      for (const message of [
         "Out of Memory Error: failed to pin block of size 256.0 KiB",
         "Transaction conflict - attempting to insert",
      ]) {
         const mapped = failure(new PostApplyError(new Error(message)));
         expect(mapped).not.toBeInstanceOf(CatalogAdminError);
         expect(mapped).not.toBeInstanceOf(CommittedLoadError);
         expect((mapped as Error).message).toBe(message);
      }
   });

   it("leaves a full spill disk, which a retry may cure, to answer 500", () => {
      const full = new Error(
         'IO Error: Could not write file "/tmp/duckdb_temp_storage-0.tmp": No space left on device',
      );
      expect(failure(full)).toBe(full);
   });

   it("maps the memory failures in a load's and a PUT's own failure only, not in redacted(), which reads and snapshot deletes share", () => {
      const oom = new Error("Out of Memory Error: failed to pin block");
      const redacted = (
         admin as unknown as { redacted(error: unknown): unknown }
      ).redacted(oom);
      expect(redacted).toBe(oom);
   });
});

describe("a table PUT that outgrows its write session", () => {
   const put = async (failure: Error) => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const pg = async (sql: string) =>
         sql.includes("ducklake_schema") ? [{}] : [];
      const spies = [
         spyOn(target, "withTableLock").mockImplementation(((
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
         ) =>
            fn({
               pg,
               tag: "publisher-load:00ff00ff00ff00ff",
               assertLockHeld: async () => undefined,
               fence: async () => ({ ended: 0, stuck: [] }),
            })) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(tableLoad, "loadStorageTable").mockRejectedValue(failure),
      ];
      try {
         return await target.putTable("c", "s", "t", { source }, false).then(
            () => undefined,
            (e) => e,
         );
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   };

   it("answers 422 LOAD_TOO_LARGE that says to write less, not to give a key", async () => {
      const error = await put(
         new Error(
            "Out of Memory Error: failed to offload data block of size 256.0 KiB (5.9 GiB/6.0 GiB used).\nThis limit was set by the 'max_temp_directory_size' setting.",
         ),
      );
      expect(error).toBeInstanceOf(CatalogAdminError);
      expect([error.status, error.reason]).toEqual([422, "LOAD_TOO_LARGE"]);
      expect(error.message).toContain("Write less");
      expect(error.message).not.toContain("key");
      expect(error.message).toContain("admin.memoryLimit");
   });

   it("answers an out-of-memory after the table was written as a 500, not as a PUT that wrote nothing", async () => {
      const error = await put(
         new CommittedLoadError(
            new Error(
               "Out of Memory Error: failed to pin block of size 256.0 KiB",
            ),
         ),
      );
      expect(error).toBeInstanceOf(CommittedLoadError);
      expect(error).not.toBeInstanceOf(CatalogAdminError);
   });

   it("answers a full spill disk as a 500 to retry", async () => {
      const full = new Error(
         'IO Error: Could not write file "/tmp/duckdb_temp_storage-0.tmp": No space left on device',
      );
      expect(await put(full)).toBe(full);
   });
});

describe("a table's ownership mark, as the table reads answer it", () => {
   const MARK = ownedTableComment("prod/orders", "lake.stage.orders_daily", {
      address: "0123456789abcdef",
      generation: 7,
      reseed: false,
   });
   /** `read` against a catalog of `tables` (name to comment), and the statements it ran. */
   const reading = async <T>(
      tables: Record<string, string | null>,
      read: (target: CatalogAdmin) => Promise<T>,
   ) => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const statements: string[] = [];
      const session = {
         runSQL: async (sql: string) => {
            statements.push(sql);
            if (sql.includes("schemata") || sql.includes("duckdb_schemas")) {
               return { rows: [{ schema_name: "stage" }] };
            }
            if (!sql.includes("duckdb_tables()")) return { rows: [] };
            return {
               rows: Object.entries(tables)
                  .filter(
                     ([name]) =>
                        !sql.includes("table_name = '") ||
                        sql.includes(`table_name = '${name}'`),
                  )
                  .map(([table_name, comment]) => ({
                     schema_name: "stage",
                     table_name,
                     // As the engine does: only what the statement selects.
                     ...(/^SELECT [^]*\bcomment\b[^]* FROM /.test(sql)
                        ? { comment }
                        : {}),
                  })),
            };
         },
      };
      const spies = [
         spyOn(
            target as unknown as Record<string, unknown>,
            "withAttached" as never,
         ).mockImplementation(((
            _name: string,
            _mode: string,
            fn: (s: unknown) => unknown,
         ) => fn(session)) as never),
      ];
      try {
         return { answer: await read(target), statements };
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   };
   /** A mark whose last field this release does not know. */
   const LATER = `${MARK} later=1`;
   const cases: [string, string | null, string | undefined][] = [
      ["a build's mark, whole", MARK, MARK],
      ["a mark this release cannot read, whole", LATER, LATER],
      ["nothing for a table with no comment", null, undefined],
      ["nothing for a person's comment", "nightly orders", undefined],
   ];

   for (const [what, comment, ownedBy] of cases) {
      it(`answers ${what}`, async () => {
         const one = await reading({ t: comment }, (a) =>
            a.getTable("lake", "stage", "t"),
         );
         const listed = await reading({ t: comment }, (a) =>
            a.listTables("lake", "stage"),
         );
         const everywhere = await reading({ t: comment }, (a) =>
            a.listTables("lake"),
         );
         for (const table of [
            one.answer,
            listed.answer[0],
            everywhere.answer[0],
         ]) {
            expect(table.ownedBy).toBe(ownedBy);
            expect("ownedBy" in table).toBe(ownedBy !== undefined);
         }
      });
   }

   it("leaves out a mark longer than 4096 bytes, and never cuts one", async () => {
      // To the byte: the longest mark answered, and one byte more.
      const longest = MARK.padEnd(4096, "x");
      const tooLong = `${longest}x`;
      // Fewer than 4096 characters, more than 4096 bytes.
      const wide = MARK.padEnd(4000, "é");
      expect(Buffer.byteLength(longest)).toBe(4096);
      expect(wide.length).toBeLessThan(4096);
      const tables = { a: longest, b: tooLong, c: wide, d: MARK };
      const one = (name: string) =>
         reading(tables, (a) => a.getTable("lake", "stage", name));
      expect((await one("a")).answer.ownedBy).toBe(longest);
      for (const name of ["b", "c"]) {
         expect("ownedBy" in (await one(name)).answer).toBe(false);
      }
      for (const list of [
         (a: CatalogAdmin) => a.listTables("lake", "stage"),
         (a: CatalogAdmin) => a.listTables("lake"),
      ]) {
         const { answer } = await reading(tables, list);
         expect(answer.map((t) => [t.name, t.ownedBy])).toEqual([
            ["a", longest],
            ["b", undefined],
            ["c", undefined],
            ["d", MARK],
         ]);
         expect(answer.filter((t) => "ownedBy" in t)).toHaveLength(2);
      }
   });

   it("lists the marks with no statement more for more tables", async () => {
      const list = (a: CatalogAdmin) => a.listTables("lake", "stage");
      const few = await reading({ a: MARK }, list);
      const many = await reading(
         Object.fromEntries(
            Array.from({ length: 200 }, (_, i) => [`t${i}`, MARK]),
         ),
         list,
      );
      expect(many.answer.every((t) => t.ownedBy === MARK)).toBe(true);
      expect(many.statements).toEqual(few.statements);
      expect(
         many.statements.filter((sql) => sql.includes("duckdb_tables()")),
      ).toHaveLength(1);
   });

   it("is an optional field of both reads in admin-api-doc.yaml", () => {
      const { schemas } = parse(
         readFileSync(resolve(REPO_ROOT, "admin-api-doc.yaml"), "utf8"),
      ).components;
      for (const name of ["Table", "TableSummary"]) {
         expect(schemas[name].properties.ownedBy).toEqual({
            $ref: "#/components/schemas/OwnedBy",
         });
         expect(schemas[name].required).not.toContain("ownedBy");
      }
      expect(schemas.OwnedBy.type).toBe("string");
      expect(schemas.OwnedBy.maxLength).toBe(4096);
      // list-catalog-tables has the field only through TableSummary.
      expect(schemas.CatalogTableSummary.allOf).toContainEqual({
         $ref: "#/components/schemas/TableSummary",
      });
      expect(
         schemas.CatalogTableSummary.allOf.some(
            (part: { properties?: object }) =>
               part.properties && "ownedBy" in part.properties,
         ),
      ).toBe(false);
   });
});

describe("a write into a table a build marked as its own", () => {
   const attempt = async (
      write: (target: CatalogAdmin) => Promise<unknown>,
   ) => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const read: string[] = [];
      const pg = async (sql: string) => {
         if (sql.includes("ducklake_tag")) {
            read.push(sql);
            return [{ value: ownedTableComment("env/pkg") }];
         }
         return sql.includes("ducklake_schema") ? [{}] : [];
      };
      const spies = [
         spyOn(target, "withTableLock").mockImplementation(((
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
         ) =>
            fn({
               pg,
               pgAfterCommit: pg,
               tag: "publisher-load:00ff00ff00ff00ff",
               assertLockHeld: async () => undefined,
               fence: async () => ({ ended: 0, stuck: [] }),
            })) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
      ];
      const writes = [
         spyOn(tableLoad, "loadStorageTable"),
         spyOn(tableLoad, "mergeStorageTable"),
      ];
      try {
         const error = await write(target).then(
            () => undefined,
            (e) => e,
         );
         return {
            error,
            read,
            written: writes.some((w) => w.mock.calls.length),
         };
      } finally {
         for (const spy of [...spies, ...writes]) spy.mockRestore();
      }
   };

   it("refuses a copy with 409 TABLE_OWNED_ELSEWHERE and writes nothing", async () => {
      const { error, read, written } = await attempt((t) =>
         t.putTable("c", "STAGE", "t", { source }, false),
      );
      expect(error).toBeInstanceOf(CatalogAdminError);
      expect([error.status, error.reason]).toEqual([
         409,
         "TABLE_OWNED_ELSEWHERE",
      ]);
      expect(written).toBe(false);
      // The catalog folds a schema as a table; its read must too.
      expect(read[0]).toContain("lower(sc.schema_name) = lower('STAGE')");
   });

   it("refuses a load with 409 TABLE_OWNED_ELSEWHERE and writes nothing", async () => {
      const { error, written } = await attempt((t) =>
         t.loadTable("c", "s", "t", valid),
      );
      expect(error).toBeInstanceOf(CatalogAdminError);
      expect([error.status, error.reason]).toEqual([
         409,
         "TABLE_OWNED_ELSEWHERE",
      ]);
      expect(written).toBe(false);
   });
});

describe("a table PUT's failure as an admin refusal", () => {
   const redacted = (error: unknown) =>
      (admin as unknown as { redacted(error: unknown): unknown }).redacted(
         error,
      );

   it("answers an object the reader refused as 422 OBJECT_UNREADABLE, as a load does", () => {
      const refusal = objectUnreadable(
         new Error(
            "Invalid Input Error: No magic bytes found at end of file 'gs://b/p/a.parquet'",
         ),
         ["gs://b/p/a.parquet"],
         true,
      );
      const mapped = redacted(refusal) as CatalogAdminError;
      expect([mapped.status, mapped.reason, mapped.message]).toEqual([
         422,
         "OBJECT_UNREADABLE",
         "Invalid Input Error: No magic bytes found at end of file 'a.parquet'",
      ]);
   });

   it("does not turn a transaction conflict into a load's 409", () => {
      const conflict = new Error("Transaction conflict - attempting to insert");
      expect(redacted(conflict)).toBe(conflict);
   });
});

describe("a load refused as busy", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      resetInstrumentsForTesting();
      await harness.shutdown();
   });

   const withSlots = (loadSlotWaitMillis: number) =>
      new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
         loadSlotWaitMillis,
      });

   it("waits while this process's slots are held and runs when one frees", async () => {
      const target = withSlots(1_000);
      const held = (await target.slots.acquire())!;
      const waiting = target.withLoadSlot(async () => "ran");
      setTimeout(() => held.release(), 20);
      expect(await waiting).toBe("ran");
      expect(
         await harness.collectCounter("publisher_load_rejections_total"),
      ).toBe(0);
   });

   it("answers 503 LOAD_BUSY slot once no slot frees within the wait, and counts the refusal", async () => {
      const target = withSlots(30);
      const held = (await target.slots.acquire())!;
      try {
         const error = await target
            .withLoadSlot(async () => "ran")
            .then(
               () => undefined,
               (e) => e,
            );
         expect([error.status, error.reason, error.detail]).toEqual([
            503,
            "LOAD_BUSY",
            { cause: "slot" },
         ]);
      } finally {
         held.release();
      }
      expect(
         await harness.collectCounter("publisher_load_rejections_total", {
            cause: "slot",
         }),
      ).toBe(1);
      expect(await target.withLoadSlot(async () => "ran")).toBe("ran");
      expect(
         await harness.collectCounter("publisher_load_rejections_total"),
      ).toBe(1);
   });

   it("releases the slot when the write fails", async () => {
      const target = withSlots(30);
      await target
         .withLoadSlot(async () => {
            throw new Error("boom");
         })
         .catch(() => undefined);
      expect(target.slots.active).toBe(0);
   });
});

describe("the admin API's documented reasons", () => {
   const read = (file: string) => readFileSync(file, "utf8");
   const thrown = new Set<string>();
   for (const [file, pattern] of [
      [
         "service/admin/catalog_admin.ts",
         /CatalogAdminError\(\s*\d+,\s*"([A-Z_]+)"/g,
      ],
      [
         "service/admin/catalog_admin_request.ts",
         /CatalogAdminError\(\s*\d+,\s*"([A-Z_]+)"/g,
      ],
      ["routes/admin.ts", /CatalogAdminError\(\s*\d+,\s*"([A-Z_]+)"/g],
      [
         "service/admin/storage_table_load.ts",
         /LoadRefusalError\(\s*"([A-Z_]+)"/g,
      ],
      [
         "service/admin/storage_table_sql.ts",
         /LoadRefusalError\(\s*"([A-Z_]+)"/g,
      ],
   ] as const) {
      for (const match of read(resolve(SERVER_SRC, file)).matchAll(pattern)) {
         thrown.add(match[1]);
      }
   }
   // The guard passes its reasons to the admin routes as variables, which the patterns above cannot see.
   for (const reason of REFUSAL_REASONS) thrown.add(reason);
   // Parsed, not searched: a spec that does not parse documents nothing.
   const doc = parse(read(resolve(REPO_ROOT, "admin-api-doc.yaml")));
   const documented: string =
      doc.components.schemas.Error.properties.reason.description;
   const schemas = doc.components.schemas;

   it("finds the reasons the code throws", () => {
      // A pattern that matched nothing would pass the next check vacuously.
      expect([...thrown]).toEqual(
         expect.arrayContaining([
            "CATALOG_NOT_FOUND",
            "LOAD_BUSY",
            "LOAD_NOT_FOUND",
            "LOAD_IN_PROGRESS",
            "IDEMPOTENCY_KEY_REUSED",
            "LOAD_CONFLICT",
            "LOAD_COLUMN_MISMATCH",
            "LOAD_DELETE_LIMIT_EXCEEDED",
            "LOAD_REPLACE_LIMIT_EXCEEDED",
            "OBJECT_UNREADABLE",
            "SCHEMA_IS_DESTINATION",
         ]),
      );
   });

   it("lists every contract violation the code gives, and no other", () => {
      const violations = [
         "service/admin/storage_table_load.ts",
         "service/admin/storage_table_sql.ts",
      ].flatMap((file) =>
         [
            ...read(resolve(SERVER_SRC, file)).matchAll(
               /contractRefusal\(\s*"([a-z_]+)"/g,
            ),
         ].map((m) => m[1]),
      );
      expect(violations.length).toBeGreaterThan(5);
      expect([...new Set(violations)].sort()).toEqual(
         [...schemas.ColumnMismatchDetail.properties.violation.enum].sort(),
      );
   });

   it("gives the detail keys the spec's schemas require", () => {
      const mismatch = (() => {
         try {
            loadLayout(
               { key: ["nope"] },
               [{ name: "id", type: "BIGINT" }],
               null,
            );
         } catch (error) {
            return (error as LoadRefusalError).detail;
         }
         throw new Error("the load layout accepted a key the objects lack");
      })();
      expect(Object.keys(mismatch!).sort()).toEqual(
         [...schemas.ColumnMismatchDetail.required].sort(),
      );
      const unreadable = objectUnreadable(
         new Error('IO Error: No files found that match the pattern "a"'),
         ["a"],
      );
      expect(Object.keys(unreadable!.detail!).sort()).toEqual(
         [...schemas.ObjectUnreadableDetail.required].sort(),
      );
      const table = read(
         resolve(SERVER_SRC, "service/admin/storage_table_load.ts"),
      );
      for (const [reason, schema] of [
         ["LOAD_DELETE_LIMIT_EXCEEDED", schemas.DeleteLimitDetail],
         ["LOAD_REPLACE_LIMIT_EXCEEDED", schemas.ReplaceLimitDetail],
      ] as const) {
         const limit = table.match(
            new RegExp(`"${reason}",\\s*\`[^\`]*\`,\\s*\\{([^}]*)\\}`),
         );
         expect(limit).not.toBeNull();
         expect(
            [...limit![1].matchAll(/^\s*(\w+)/gm)].map((m) => m[1]).sort(),
         ).toEqual([...schema.required].sort());
      }
   });

   it("answers TABLE_OWNED_ELSEWHERE with no detail, and a drop route only for a plain <env>/<pkg>", () => {
      const plain = tableOwnedElsewhere("s", "t", "env/pkg");
      expect([plain.status, plain.reason, plain.detail]).toEqual([
         409,
         "TABLE_OWNED_ELSEWHERE",
         undefined,
      ]);
      expect(plain.message).toContain("'env/pkg'");
      expect(plain.message).toContain(
         "DELETE /api/v0/environments/env/packages/pkg/connections/{connectionName}/materializedTables/{tableName}",
      );
      expect(plain.message).toContain("admin API's table DELETE does not");
      const generation = tableOwnedElsewhere("s", "ev__x__g3", "env/pkg");
      expect(generation.message).toContain(
         "DELETE /api/v0/environments/env/packages/pkg/storageDestinations/{destinationName}/materializedTables/{tableName}",
      );
      expect(generation.message).not.toContain("/connections/");
      const head = tableOwnedElsewhere("s", "ev__x__head", "env/pkg");
      expect(head.message).toContain(
         "/api/v0/environments/env/packages/pkg/storageDestinations/{destinationName}/materializedTables/{tableName}) drops it once no generation of the extract is left",
      );
      for (const owner of [
         "../x/pkg",
         "env/..",
         "env/pkg/extra",
         "env",
         "a%2Fb/pkg",
      ]) {
         const forged = tableOwnedElsewhere("s", "t", owner);
         expect(forged.message).not.toContain("DELETE /api/v0");
         expect(forged.message).toContain("Write another table");
      }
      // A legitimate owner of long names keeps its route; only the shown owner is cut.
      const long = `${"e".repeat(250)}/${"n".repeat(250)}`;
      const kept = tableOwnedElsewhere("s", "t", long);
      expect(kept.message).toContain(
         `DELETE /api/v0/environments/${"e".repeat(250)}/packages/${"n".repeat(250)}/connections`,
      );
      expect(kept.message).toContain(`'${long.slice(0, 200)}…'`);
   });

   it("lists every LOAD_BUSY cause the code gives in LoadBusyDetail, and no other", () => {
      const causes = [
         ...read(
            resolve(SERVER_SRC, "service/admin/catalog_admin.ts"),
         ).matchAll(/loadBusy\(\s*"([a-z]+)"/g),
      ].map((m) => m[1]);
      // A pattern that matched nothing would pass the comparison vacuously.
      expect(causes.length).toBeGreaterThan(3);
      expect([...new Set(causes)].sort()).toEqual(
         [...schemas.LoadBusyDetail.properties.cause.enum].sort(),
      );
   });

   it("lists every reason the code throws in the spec", () => {
      // The list itself: the prose below it names each reason again, which would keep a stale list entry passing.
      const listed = documented
         .match(/Machine-readable:([^.]*)\./)![1]
         .split(",")
         .map((reason) => reason.trim());
      expect(listed.length).toBeGreaterThan(10);
      expect([...thrown].filter((reason) => !listed.includes(reason))).toEqual(
         [],
      );
   });
});

describe("the admin API's load schemas", () => {
   const doc = parse(
      readFileSync(resolve(REPO_ROOT, "admin-api-doc.yaml"), "utf8"),
   );
   const loads =
      doc.paths[
         "/catalogs/{catalogName}/schemas/{schemaName}/tables/{tableName}/loads"
      ];
   const schemaRef = (response: {
      content: Record<string, { schema: { $ref: string } }>;
   }) => response.content["application/json"].schema.$ref;
   /** A schema's required fields, through its allOf parts. */
   const required = (name: string): string[] => {
      const schema = doc.components.schemas[name];
      return [
         ...(schema.required ?? []),
         ...(schema.allOf ?? []).flatMap(
            (part: { $ref?: string; required?: string[] }) =>
               part.$ref
                  ? required(part.$ref.split("/").pop()!)
                  : (part.required ?? []),
         ),
      ];
   };

   it("answers a no-op with counts alone, a commit with its id, snapshot and time, and a read with its author and message", () => {
      expect(required("LoadNoOp")).toContain("mode");
      for (const field of ["id", "snapshotId", "committedAt"]) {
         expect(required("LoadNoOp")).not.toContain(field);
         expect(required("Load")).toContain(field);
      }
      expect(required("Load")).toContain("mode");
      for (const field of ["author", "commitMessage"]) {
         expect(required("Load")).not.toContain(field);
         expect(required("LoadRead")).toContain(field);
      }
   });

   it("gives each response the schema the route answers with", () => {
      expect(schemaRef(loads.post.responses["201"])).toBe(
         "#/components/schemas/Load",
      );
      expect(schemaRef(loads.post.responses["200"])).toBe(
         "#/components/schemas/LoadNoOp",
      );
      expect(
         schemaRef(
            doc.paths[
               "/catalogs/{catalogName}/schemas/{schemaName}/tables/{tableName}/loads/{loadId}"
            ].get.responses["200"],
         ),
      ).toBe("#/components/schemas/LoadRead");
      expect(doc.components.schemas.LoadList.properties.items.items.$ref).toBe(
         "#/components/schemas/LoadRead",
      );
   });

   it("declares the list limit once, for every list that takes it", () => {
      expect(JSON.stringify(doc).match(/"name":"limit"/g)).toHaveLength(1);
      expect(loads.get.parameters).toContainEqual({
         $ref: "#/components/parameters/limit",
      });
      expect(
         doc.paths["/catalogs/{catalogName}/snapshots"].get.parameters,
      ).toContainEqual({ $ref: "#/components/parameters/limit" });
   });
});

/**
 * `readFilesSince` reads the catalog database's metadata tables, which a file
 * catalog attached with a metadata schema holds the same way: the SQL it sends
 * runs on either, with the schema qualifier pointed at the metadata catalog.
 */
describe("readFilesSince", () => {
   let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
   afterEach(async () => {
      if (!lake) return;
      await lake.session.runSQL("DETACH lake");
      await lake.dispose();
      lake = undefined;
   });

   const meta = metadataCatalogRef("lake", "lakemeta");
   const rows = async (session: IsolatedSessionConnection, sql: string) =>
      (
         (await session.runSQL(sql)) as unknown as {
            rows: Record<string, unknown>[];
         }
      ).rows;

   /** `inlining`: the row limit the catalog records; 0 writes every insert as a file. */
   async function attached(inlining = 0) {
      lake = createIsolatedBuildSession("files_since");
      const { session, workDir } = lake;
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${join(workDir, "catalog.ducklake")}' AS lake ` +
            `(DATA_PATH '${join(workDir, "data")}/', METADATA_SCHEMA 'lakemeta', DATA_INLINING_ROW_LIMIT ${inlining})`,
      );
      await session.runSQL("CREATE SCHEMA lake.s");
      await session.runSQL("CREATE TABLE lake.s.t (id INTEGER, p INTEGER)");
      return { session, dataDir: join(workDir, "data") };
   }

   const snapshot = async (session: IsolatedSessionConnection) =>
      Number(
         (
            await rows(
               session,
               `SELECT max(snapshot_id) AS s FROM ${meta}.ducklake_snapshot`,
            )
         )[0].s,
      );

   /** The pg-shaped read over the metadata catalog. */
   const since = (
      session: IsolatedSessionConnection,
      from: number,
      table = "t",
      through?: number,
   ) =>
      readFilesSince(
         (sql) => rows(session, sql.replaceAll('"lake".', `${meta}.`)),
         "lake",
         "s",
         table,
         from,
         through,
      );

   const onDisk = (dataDir: string, path: string) =>
      (readdirSync(dataDir, { recursive: true }) as string[]).some((f) =>
         f.endsWith(path),
      );

   it("lists the data file a commit added, and a first delete file", async () => {
      const { session, dataDir } = await attached();
      const before = await snapshot(session);
      await session.runSQL(
         "INSERT INTO lake.s.t VALUES (1, 1), (2, 1), (3, 1)",
      );
      const added = await since(session, before);
      expect(added).toHaveLength(1);
      expect(onDisk(dataDir, added[0].path)).toBe(true);
      const afterInsert = await snapshot(session);
      await session.runSQL("DELETE FROM lake.s.t WHERE id = 1");
      const deleted = await since(session, afterInsert);
      expect(deleted).toHaveLength(1);
      expect(deleted[0].path).toContain("-delete.parquet");
   });

   it("stops at the snapshot it is given, leaving the files of every later commit out", async () => {
      const { session } = await attached();
      const before = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1)");
      const first = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (2, 1)");
      const second = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (3, 1)");
      expect(await since(session, before)).toHaveLength(3);
      expect(await since(session, before, "t", first)).toHaveLength(1);
      expect(await since(session, before, "t", second)).toHaveLength(2);
      expect(await since(session, first, "t", second)).toHaveLength(1);
   });

   it("lists the new delete file of a second delete on one data file, whose begin_snapshot is the first delete's", async () => {
      const { session } = await attached();
      await session.runSQL(
         "INSERT INTO lake.s.t VALUES (1, 1), (2, 1), (3, 1)",
      );
      await session.runSQL("DELETE FROM lake.s.t WHERE id = 1");
      const firstDelete = await snapshot(session);
      await session.runSQL("DELETE FROM lake.s.t WHERE id = 2");
      const found = await since(session, firstDelete);
      expect(found).toHaveLength(1);
      // The premise: the live delete file keeps the first delete's snapshot, so a begin_snapshot check misses it.
      const begun = await rows(
         session,
         `SELECT begin_snapshot FROM ${meta}.ducklake_delete_file WHERE end_snapshot IS NULL`,
      );
      expect(begun.map((r) => Number(r.begin_snapshot))).toEqual([firstDelete]);
   });

   it("lists a delete-only commit", async () => {
      const { session } = await attached();
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1), (2, 1)");
      const before = await snapshot(session);
      await session.runSQL("DELETE FROM lake.s.t WHERE id = 2");
      const found = await since(session, before);
      expect(found).toHaveLength(1);
      expect(found[0].path).toContain("-delete.parquet");
   });

   describe("a later write that ends the data file an earlier load's delete file was written against", () => {
      /** Whether A's window, as a replay checks it, still resolves against the table's live files. */
      async function replayOfA(a: string[], b: string[]) {
         const { session } = await attached();
         await session.runSQL(
            "INSERT INTO lake.s.t VALUES (1, 1), (2, 1), (3, 1)",
         );
         const before = await snapshot(session);
         await inTransaction(session, a);
         const afterA = await snapshot(session);
         await inTransaction(session, b);
         expect(await snapshot(session)).toBeGreaterThan(afterA);
         // The premise: a delete file A wrote is still marked live though its data file ended.
         const stranded = await rows(
            session,
            `SELECT count(*) AS n FROM ${meta}.ducklake_delete_file d WHERE d.end_snapshot IS NULL AND d.delete_file_id >= (SELECT next_file_id FROM ${meta}.ducklake_snapshot WHERE snapshot_id = ${before}) ` +
               `AND d.delete_file_id < (SELECT next_file_id FROM ${meta}.ducklake_snapshot WHERE snapshot_id = ${afterA}) ` +
               `AND d.data_file_id NOT IN (SELECT data_file_id FROM ${meta}.ducklake_data_file WHERE end_snapshot IS NULL)`,
         );
         expect(Number(stranded[0].n)).toBeGreaterThan(0);
         const files = await since(session, before, "t", afterA);
         return tableLoad.checkTableFiles(session, {
            destinationName: "lake",
            schemaName: "s",
            tableName: "t",
            files,
         });
      }
      const inTransaction = async (
         session: IsolatedSessionConnection,
         statements: string[],
      ) => {
         await session.runSQL("BEGIN TRANSACTION");
         for (const statement of statements) await session.runSQL(statement);
         await session.runSQL("COMMIT");
      };

      it("is present for a delete and re-insert, whose delete file is no longer listed", async () => {
         expect(
            await replayOfA(
               [
                  "DELETE FROM lake.s.t WHERE id = 1",
                  "INSERT INTO lake.s.t VALUES (1, 2)",
               ],
               [
                  "DELETE FROM lake.s.t WHERE id IN (2, 3)",
                  "INSERT INTO lake.s.t VALUES (2, 2), (3, 2)",
               ],
            ),
         ).toBe("present");
      });

      it("is present for a plain UPDATE that removes the data file's last live row", async () => {
         expect(
            await replayOfA(
               ["UPDATE lake.s.t SET p = 2 WHERE id = 1"],
               ["UPDATE lake.s.t SET p = 2 WHERE id IN (2, 3)"],
            ),
         ).toBe("present");
      });
   });

   it("lists exactly the files the table's live file list holds, at every step of a mixed history with no inlining", async () => {
      const { session } = await attached();
      const live = async () =>
         (
            await rows(
               session,
               `SELECT p FROM (SELECT unnest([data_file, delete_file]) AS p FROM ducklake_list_files('lake', 't', schema => 's')) WHERE p IS NOT NULL`,
            )
         )
            .map((r) => String(r.p))
            .sort();
      const stranded = async () =>
         Number(
            (
               await rows(
                  session,
                  `SELECT count(*) AS n FROM ${meta}.ducklake_delete_file d WHERE d.end_snapshot IS NULL AND d.data_file_id NOT IN (SELECT data_file_id FROM ${meta}.ducklake_data_file WHERE end_snapshot IS NULL)`,
               )
            )[0].n,
         );
      const MERGE =
         "CALL ducklake_merge_adjacent_files('lake', 't', schema => 's')";
      const statements = [
         "INSERT INTO lake.s.t VALUES (1, 1), (2, 1), (3, 1)",
         "INSERT INTO lake.s.t VALUES (4, 1)",
         "DELETE FROM lake.s.t WHERE id = 1",
         "UPDATE lake.s.t SET p = 2 WHERE id = 2",
         "DELETE FROM lake.s.t WHERE id IN (2, 3)",
         "INSERT INTO lake.s.t VALUES (5, 1)",
         MERGE,
         "DELETE FROM lake.s.t WHERE id = 4",
         "CALL ducklake_rewrite_data_files('lake', 't', schema => 's', delete_threshold => 0)",
         "CALL ducklake_expire_snapshots('lake', older_than => now() + INTERVAL 1 DAY)",
         "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)",
      ];
      let strandedAt: string | undefined;
      let mergeChangedFiles = false;
      for (const statement of statements) {
         const before = await live();
         await session.runSQL(statement);
         const listed = await live();
         if (statement === MERGE) {
            mergeChangedFiles = before.join() !== listed.join();
         }
         if ((await stranded()) > 0) strandedAt ??= statement;
         const found = (await since(session, 0)).map((f) => f.path);
         // As checkTableFiles resolves a file: its whole path, or its tail
         // after a separator (DuckLake joins a local path on Windows with `\`).
         const names = (p: string, f: string) =>
            p === f ||
            p.replaceAll("\\", "/").endsWith(`/${f.replaceAll("\\", "/")}`);
         const resolve = (p: string) => found.filter((f) => names(p, f));
         // Both ways: every file listed is a live one, and every live one is listed once.
         expect([
            statement,
            found.filter((f) => !listed.some((p) => names(p, f))),
            listed.filter((p) => resolve(p).length !== 1),
         ]).toEqual([statement, [], []]);
      }
      // The premises: a delete file outlived its data file, and the merge changed the file set.
      expect(strandedAt).toBeDefined();
      expect(mergeChangedFiles).toBe(true);
   });

   it("lists a flushed file though it carries the earlier inlined rows' snapshot", async () => {
      const { session } = await attached(100);
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1)");
      const inlinedAt = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (2, 1)");
      const readAt = await snapshot(session);
      await session.runSQL(
         "CALL ducklake_flush_inlined_data('lake', schema_name => 's', table_name => 't')",
      );
      const found = await since(session, readAt);
      expect(found).toHaveLength(1);
      const begun = await rows(
         session,
         `SELECT begin_snapshot FROM ${meta}.ducklake_data_file WHERE end_snapshot IS NULL`,
      );
      expect(Number(begun[0].begin_snapshot)).toBe(inlinedAt);
      expect(inlinedAt).toBeLessThan(readAt);
   });

   it("leaves out a file a later snapshot ended", async () => {
      const { session } = await attached();
      const before = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1)");
      expect(await since(session, before)).toHaveLength(1);
      await session.runSQL("DELETE FROM lake.s.t");
      expect(await since(session, before)).toEqual([]);
   });

   it("lists a partitioned table's files", async () => {
      const { session } = await attached();
      await session.runSQL("ALTER TABLE lake.s.t SET PARTITIONED BY (p)");
      const before = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1), (2, 2)");
      const found = await since(session, before);
      expect(found).toHaveLength(2);
      expect(found.map((f) => f.path).sort()).toEqual(
         expect.arrayContaining([
            expect.stringContaining("p=1/"),
            expect.stringContaining("p=2/"),
         ]),
      );
   });

   it("lists nothing for a snapshot that added no file", async () => {
      const { session } = await attached();
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1)");
      const before = await snapshot(session);
      await session.runSQL("ALTER TABLE lake.s.t ADD COLUMN extra INTEGER");
      expect(await since(session, before)).toEqual([]);
   });

   it("lists every live file when the snapshots before the read one are expired", async () => {
      const { session } = await attached();
      await session.runSQL("INSERT INTO lake.s.t VALUES (1, 1)");
      const old = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.t VALUES (2, 1)");
      await session.runSQL("INSERT INTO lake.s.t VALUES (3, 1)");
      const all = await rows(
         session,
         `SELECT snapshot_id FROM ${meta}.ducklake_snapshot WHERE snapshot_id <= ${old}`,
      );
      await session.runSQL(
         `CALL ducklake_expire_snapshots('lake', versions => [${all.map((r) => Number(r.snapshot_id)).join(", ")}])`,
      );
      expect(await since(session, old)).toHaveLength(3);
   });

   it("ignores another table's files, and folds the table name", async () => {
      const { session } = await attached();
      await session.runSQL("CREATE TABLE lake.s.u (id INTEGER)");
      const before = await snapshot(session);
      await session.runSQL("INSERT INTO lake.s.u VALUES (1)");
      expect(await since(session, before, "u")).toHaveLength(1);
      expect(await since(session, before, "t")).toEqual([]);
      expect(await since(session, before, "U")).toHaveLength(1);
   });
});

describe("the table lock's fence", () => {
   type Answer = (
      sql: string,
      values?: unknown[],
   ) => Record<string, unknown>[] | Error;
   const queries: { sql: string; values?: unknown[] }[] = [];
   let onError: ((error: Error) => void) | undefined;
   let connect: ReturnType<typeof spyOn> | undefined;
   let answer: Answer;
   const target = new CatalogAdmin({
      catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
   });

   const FENCE_SQL = /pg_terminate_backend/;
   beforeEach(() => {
      queries.length = 0;
      onError = undefined;
      answer = (sql) =>
         sql.includes("pg_try_advisory_lock")
            ? [{ locked: true, schema_free: true }]
            : [];
      connect = spyOn(pgConninfo, "connectPgClient").mockImplementation((async (
         _subject: string,
         _conninfo: string,
         lost: (error: Error) => void,
      ) => {
         onError = lost;
         return {
            query: async (sql: string, values?: unknown[]) => {
               queries.push({ sql, values });
               const rows = answer(sql, values);
               if (rows instanceof Error) throw rows;
               return { rows };
            },
            end: async () => undefined,
         };
      }) as never);
   });
   afterEach(() => connect?.mockRestore());

   const withLock = <T>(
      fn: (
         lock: Parameters<Parameters<typeof target.withTableLock>[3]>[0],
      ) => Promise<T>,
      table = "t",
      schema = "s",
      catalog = "c",
   ) => target.withTableLock(catalog, schema, table, fn);

   const tagOf = (name: string) =>
      `publisher-load:${createHash("sha256").update(name).digest("hex").slice(0, 16)}`;

   it("tags a table's load sessions from its lock key, whatever case the table and schema are spelled in", async () => {
      const tags = await Promise.all([
         withLock(async (lock) => lock.tag, "Orders", "Sales"),
         withLock(async (lock) => lock.tag, "orders", "sales"),
         withLock(async (lock) => lock.tag, "orders", "other"),
         withLock(async (lock) => lock.tag, "orders", "sales", "d"),
      ]);
      expect(tags[0]).toBe(tags[1]);
      expect(tags[0]).toBe(tagOf("c.sales.orders"));
      expect(tags[0]).toMatch(/^publisher-load:[0-9a-f]{16}$/);
      expect(new Set(tags).size).toBe(3);
   });

   describe("a keyed write's arrival wait", () => {
      const ARRIVAL = /pg_advisory_lock\(\(/;
      const arrival = {
         keyDigest: "d",
         find: async () => ({ scanned: 0 }),
      };
      const arrive = (ended: { n: number }) => {
         connect?.mockRestore();
         connect = spyOn(pgConninfo, "connectPgClient").mockImplementation(
            (async () => ({
               // The arrival wait is sent as a config with a read timeout.
               query: async (
                  sent: string | { text: string },
                  values?: unknown[],
               ) => {
                  const sql = typeof sent === "string" ? sent : sent.text;
                  queries.push({ sql, values });
                  const rows = answer(sql, values);
                  if (rows instanceof Error) throw rows;
                  return { rows };
               },
               end: async () => {
                  ended.n++;
               },
            })) as never,
         );
         return target.withTableLock(
            "c",
            "s",
            "t",
            async () => "ran",
            arrival as never,
         );
      };

      it("lifts a role's statement_timeout for the wait and resets both timeouts after it", async () => {
         const ended = { n: 0 };
         await arrive(ended);
         const wait = queries.find((q) => ARRIVAL.test(q.sql))!;
         expect(wait.sql).toMatch(
            /^SET lock_timeout = 30000; SET statement_timeout = 0; SELECT pg_advisory_lock\(.*\); RESET lock_timeout; RESET statement_timeout$/,
         );
      });

      it("answers 409 LOAD_IN_PROGRESS for a wait a statement_timeout cancelled, and ends the connection as usual", async () => {
         answer = (sql) =>
            ARRIVAL.test(sql)
               ? Object.assign(new Error("canceling statement"), {
                    code: "57014",
                 })
               : [];
         const ended = { n: 0 };
         const error = await arrive(ended).catch((e) => e);
         expect([error.status, error.reason, error.headers]).toEqual([
            409,
            "LOAD_IN_PROGRESS",
            { "Retry-After": "10" },
         ]);
         // Not marked lost: the client is ended, not destroyed.
         expect(ended.n).toBe(1);
      });

      it("keeps a wait that failed some other way lost, answering 503 and destroying the connection", async () => {
         answer = (sql) =>
            ARRIVAL.test(sql)
               ? Object.assign(new Error("boom"), { code: "XX000" })
               : [];
         const ended = { n: 0 };
         const error = await arrive(ended).catch((e) => e);
         expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
         expect(ended.n).toBe(0);
      });
   });

   it("ends the backends carrying its tag in this database, other than its own, and waits 3 s for each", async () => {
      answer = (sql) =>
         sql.includes("pg_try_advisory_lock")
            ? [{ locked: true, schema_free: true }]
            : FENCE_SQL.test(sql)
              ? [
                   { pid: 11, ended: true },
                   { pid: 12, ended: true },
                ]
              : [];
      const outcome = await withLock((lock) => lock.fence());
      expect(outcome).toEqual({ ended: 2, stuck: [] });
      const fence = queries.find((q) => FENCE_SQL.test(q.sql))!;
      expect(fence.values).toEqual([tagOf("c.s.t")]);
      expect(fence.sql).toContain("pg_terminate_backend(pid, 3000)");
      expect(fence.sql).toContain("application_name = $1");
      expect(fence.sql).toContain("datname = current_database()");
      expect(fence.sql).toContain("pid <> pg_backend_pid()");
   });

   it("calls a backend that outlived its wait stuck, and one already gone ended", async () => {
      answer = (sql, values) =>
         sql.includes("pg_try_advisory_lock")
            ? [{ locked: true, schema_free: true }]
            : FENCE_SQL.test(sql)
              ? [
                   { pid: 11, ended: true },
                   { pid: 12, ended: false },
                   { pid: 13, ended: false },
                ]
              : sql.includes("pid = ANY")
                ? // Still in pg_stat_activity: 12. 13 left between the two queries.
                  (expect(values).toEqual(["{12,13}"]), [{ pid: 12 }])
                : [];
      expect(await withLock((lock) => lock.fence())).toEqual({
         ended: 1,
         stuck: [12],
      });
   });

   it("asks nothing more when every backend ended", async () => {
      answer = (sql) =>
         sql.includes("pg_try_advisory_lock")
            ? [{ locked: true, schema_free: true }]
            : FENCE_SQL.test(sql)
              ? [{ pid: 11, ended: true }]
              : [];
      await withLock((lock) => lock.fence());
      expect(queries.filter((q) => q.sql.includes("pid = ANY"))).toEqual([]);
   });

   it.each([
      ["42501", "login role"],
      ["42883", "PostgreSQL 14"],
   ])(
      "answers a plain error naming the requirement for Postgres error %s",
      async (code, wording) => {
         const logged = spyOn(logger, "error").mockImplementation(
            (() => undefined) as never,
         );
         try {
            answer = (sql) =>
               sql.includes("pg_try_advisory_lock")
                  ? [{ locked: true, schema_free: true }]
                  : FENCE_SQL.test(sql)
                    ? Object.assign(new Error("permission denied"), { code })
                    : [];
            const error = await withLock((lock) => lock.fence()).catch(
               (e) => e,
            );
            expect(error).toBeInstanceOf(Error);
            expect(error).not.toBeInstanceOf(CatalogAdminError);
            expect(error.message).toContain(wording);
            expect(logged).toHaveBeenCalledTimes(1);
         } finally {
            logged.mockRestore();
         }
      },
   );

   it("refuses when the lock's connection is lost, as the check before a commit does", async () => {
      const error = await withLock(async (lock) => {
         onError!(new Error("connection terminated"));
         return lock.fence().catch((e) => e);
      });
      expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
      expect(queries.filter((q) => FENCE_SQL.test(q.sql))).toEqual([]);
   });

   it("loses the lock when the fence's query gets no answer", async () => {
      answer = (sql) =>
         sql.includes("pg_try_advisory_lock")
            ? [{ locked: true, schema_free: true }]
            : FENCE_SQL.test(sql)
              ? new Error("Query read timeout")
              : [];
      const error = await withLock(async (lock) => {
         const fenced = await lock.fence().catch((e) => e);
         const held = await lock.assertLockHeld().catch((e) => e);
         return [fenced, held];
      });
      for (const refusal of error) {
         expect([refusal.status, refusal.reason]).toEqual([503, "LOAD_BUSY"]);
      }
   });
});

describe("a load's catalog sessions", () => {
   const internals = new CatalogAdmin({
      catalogDatabase: "host=h dbname=d application_name=theirs",
   }) as unknown as {
      connection(
         name: string,
         owner: string | undefined,
         app?: string,
      ): {
         ducklakeConnection: {
            catalog: { postgresConnection: { connectionString: string } };
         };
      };
   };
   const stringOf = (app?: string) =>
      internals.connection("c", undefined, app).ducklakeConnection.catalog
         .postgresConnection.connectionString;

   it("carry publisher-admin unless a load names its tag, replacing the operator's own application_name", () => {
      expect(stringOf()).toContain("application_name=publisher-admin");
      expect(stringOf()).not.toContain("theirs");
      expect(stringOf("publisher-load:00ff00ff00ff00ff")).toContain(
         "application_name=publisher-load:00ff00ff00ff00ff",
      );
   });
});

describe("a load's fence", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
   });
   afterEach(async () => {
      resetInstrumentsForTesting();
      await harness.shutdown();
   });

   /** A load whose lock is a double: what its `fence` answers, and the order of what it ran. */
   async function load(
      fence: () => Promise<{ ended: number; stuck: number[] }>,
      key?: string,
   ) {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const order: string[] = [];
      let sessionTag: string | undefined;
      const pg = async (sql: string) => {
         order.push(
            sql.includes("ducklake_snapshot_changes") ? "readLoads" : "pg",
         );
         return sql.includes("ducklake_schema") ? [{}] : [];
      };
      const spies = [
         spyOn(target, "withTableLock").mockImplementation(((
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
         ) =>
            fn({
               pg,
               pgAfterCommit: pg,
               assertLockHeld: async () => undefined,
               tag: "publisher-load:00ff00ff00ff00ff",
               fence: async () => {
                  order.push("fence");
                  return fence();
               },
            })) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(tableLoad, "mergeStorageTable").mockImplementation(
            (async (params: {
               destinationConnection: {
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: { connectionString: string };
                     };
                  };
               };
            }) => {
               order.push("merge");
               sessionTag =
                  params.destinationConnection.ducklakeConnection.catalog
                     .postgresConnection.connectionString;
               return {
                  result: {
                     rowsInserted: 0,
                     rowsReplaced: 0,
                     rowsUnchanged: 1,
                     rowsDeleted: 0,
                     rowCount: 1,
                     cursorMax: null,
                  },
               };
            }) as never,
         ),
      ];
      try {
         const outcome = await target
            .loadTable("c", "s", "t", valid, key)
            .catch((e) => e);
         return { outcome, order, sessionTag };
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   }

   it("runs before the load reads anything, and hands its session the lock's tag", async () => {
      const { order, sessionTag } = await load(
         async () => ({ ended: 0, stuck: [] }),
         "run-1",
      );
      expect(order[0]).toBe("fence");
      expect(order.indexOf("fence")).toBeLessThan(order.indexOf("readLoads"));
      expect(order.indexOf("fence")).toBeLessThan(order.indexOf("merge"));
      expect(sessionTag).toContain(
         "application_name=publisher-load:00ff00ff00ff00ff",
      );
   });

   it("refuses a load with no key as 503 LOAD_BUSY predecessor when an earlier load's backend would not end, counted once, and reads nothing", async () => {
      const { outcome, order } = await load(async () => ({
         ended: 0,
         stuck: [12],
      }));
      expect([outcome.status, outcome.reason, outcome.detail]).toEqual([
         503,
         "LOAD_BUSY",
         { cause: "predecessor" },
      ]);
      expect(outcome.message).toContain(
         "An earlier write of this table has not ended",
      );
      expect(order).toEqual(["fence"]);
      expect(
         await harness.collectCounter("publisher_load_rejections_total", {
            cause: "predecessor",
         }),
      ).toBe(1);
      expect(
         await harness.collectCounter("publisher_load_rejections_total"),
      ).toBe(1);
   });

   it("answers a keyed load 409 LOAD_IN_PROGRESS with Retry-After, not LOAD_BUSY, since the backend may be its own first send's", async () => {
      const { outcome, order } = await load(
         async () => ({ ended: 0, stuck: [12] }),
         "run-1",
      );
      expect([
         outcome.status,
         outcome.reason,
         outcome.detail,
         outcome.headers,
      ]).toEqual([409, "LOAD_IN_PROGRESS", undefined, { "Retry-After": "10" }]);
      expect(order).toEqual(["fence"]);
      expect(
         await harness.collectCounter("publisher_load_rejections_total", {
            cause: "predecessor",
         }),
      ).toBe(1);
      expect(
         await harness.collectCounter("publisher_load_rejections_total"),
      ).toBe(1);
   });

   it("does not refuse for a backend that ended", async () => {
      const { outcome, order } = await load(async () => ({
         ended: 2,
         stuck: [],
      }));
      expect(outcome).not.toBeInstanceOf(Error);
      expect(order).toContain("merge");
   });
});

describe("a load whose commit or flush outcome is unknown", () => {
   const RESULT = {
      rowsInserted: 1,
      rowsReplaced: 0,
      rowsUnchanged: 0,
      rowsDeleted: 0,
      rowsStale: 0,
      rowCount: 1,
      cursorMax: null,
   };
   const NOOP = { ...RESULT, rowsInserted: 0, rowsUnchanged: 1 };
   const EARLIER = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee";
   /** The newest snapshot the catalog has when the key is first read. */
   const HORIZON = 41;
   const lostReply = () =>
      new CommitOutcomeUnknownError(
         new Error("Failed to commit DuckLake transaction: connection reset"),
         5,
      );
   const flushLost = (committed = true) =>
      new FlushOutcomeUnknownError(
         new Error("IO Error: flush reply lost"),
         5,
         committed
            ? { result: RESULT, committedAfter: 5 }
            : { result: NOOP, readAt: 5 },
      );

   interface Scenario {
      key?: string;
      /** What the merge does; by default it commits after snapshot 5. */
      merge?: () => Promise<unknown>;
      /** What each fence after the first answers. */
      fences?: ({ ended: number; stuck: number[] } | Error)[];
      /** What the first fence, the write's admission, answers: clean by default. */
      firstFence?: { ended: number; stuck: number[] };
      /** Whether the read-back finds the load, or why it cannot read. */
      committed?: boolean | Error;
      /** A keyed retry finds this load at snapshot 9. */
      earlier?: boolean;
      /** The table's next load after snapshot 9, at this snapshot. */
      later?: number;
      /** The table's first compaction after snapshot 9, at this snapshot. */
      compaction?: number;
      check?: "present" | "missing" | Error;
      flush?: Error;
      filesError?: Error;
      lockLost?: boolean;
      /** The live table was made by a define. */
      defined?: boolean;
      /** The request body; {@link valid} by default. */
      body?: Record<string, unknown>;
      /** Reads the key as the lock does before any slot or fence: a hit replays, a miss goes on. */
      early?: boolean;
   }

   /** What a load answers, and the order of what it ran, with the lock, the merge and the file checks doubled. */
   async function run(
      s: Scenario,
      digest = "",
      /** Whether the earlier load is visible to this read of the key. */
      visible: () => boolean = () => true,
   ) {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const order: string[] = [];
      /** The snapshot horizon read, and each read of the key as its SQL, in the order the lock's connection ran them. */
      const trace: string[] = [];
      let record: { id: string; requestDigest: string } | undefined;
      let defined: boolean | undefined;
      const answers = [...(s.fences ?? [])];
      let fenced = 0;
      const stored = (snapshot: number, extra: Record<string, unknown>) => ({
         snapshot_id: snapshot,
         committed_at: "2026-01-01T00:00:00.000Z",
         author: "publisher-admin",
         commit_message: null,
         commit_extra_info: JSON.stringify({
            publisherLoad: 1,
            table: "s.t",
            mode: "merge",
            result: RESULT,
            ...extra,
         }),
      });
      const pg = async (sql: string) => {
         if (sql.includes("max(snapshot_id)")) {
            trace.push("horizon");
            return [{ id: HORIZON }];
         }
         if (sql.includes("ducklake_snapshot_changes")) {
            if (sql.includes('"kind":"define"')) return s.defined ? [{}] : [];
            if (sql.includes('"keyDigest"')) {
               trace.push(sql);
               order.push("earlier");
               return s.earlier && visible()
                  ? [
                       stored(9, {
                          id: EARLIER,
                          keyDigest: sql.match(/"keyDigest":"([0-9a-f]+)"/)![1],
                          requestDigest: digest,
                       }),
                    ]
                  : [];
            }
            if (sql.includes("ORDER BY c.snapshot_id ASC")) {
               order.push("later");
               return s.later
                  ? [stored(s.later, { id: "later", requestDigest: "" })]
                  : [];
            }
            if (sql.includes("commit_message = ")) {
               order.push("compaction");
               return s.compaction ? [{ snapshot_id: s.compaction }] : [];
            }
            order.push("readBack");
            if (s.committed instanceof Error) throw s.committed;
            return s.committed === false || !record ? [] : [stored(6, record)];
         }
         if (sql.includes("ducklake_data_file")) {
            order.push(
               `files(${[...new Set([...sql.matchAll(/snapshot_id <= (\d+)/g)].map((m) => m[1]))].join(",")})`,
            );
            if (s.filesError) throw s.filesError;
            return [{ id: 7, path: "ducklake-7.parquet" }];
         }
         return sql.includes("ducklake_schema") ? [{}] : [];
      };
      const checked: unknown[] = [];
      const spies = [
         spyOn(target, "withTableLock").mockImplementation((async (
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
            arrival?: {
               find: (pg: unknown) => Promise<{
                  replay?: (lock: unknown) => unknown;
                  scanned?: number;
               }>;
            },
         ) => {
            const lock = {
               pg,
               pgAfterCommit: pg,
               assertLockHeld: async () => {
                  order.push("assert");
                  if (s.lockLost) {
                     throw new CatalogAdminError(
                        503,
                        "LOAD_BUSY",
                        "The lock was lost; retry the load.",
                     );
                  }
               },
               tag: "publisher-load:00ff00ff00ff00ff",
               fence: async () => {
                  order.push("fence");
                  const answer =
                     fenced++ === 0 ? s.firstFence : answers.shift();
                  if (answer instanceof Error) throw answer;
                  return answer ?? { ended: 0, stuck: [] };
               },
            };
            if (!arrival || !s.early) return fn(lock);
            const found = await arrival.find(pg);
            return found.replay
               ? found.replay(lock)
               : fn({ ...lock, scanned: found.scanned });
         }) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(tableLoad, "mergeStorageTable").mockImplementation(((params: {
            record: { id: string; requestDigest: string };
            defined?: boolean;
         }) => {
            order.push("merge");
            record = params.record;
            defined = params.defined;
            return (
               s.merge?.() ??
               Promise.resolve({ result: RESULT, committedAfter: 5 })
            );
         }) as never),
         spyOn(tableLoad, "checkFilesPresent").mockImplementation((async (p: {
            files: unknown;
         }) => {
            order.push("check");
            checked.push(p.files);
            if (s.check instanceof Error) throw s.check;
            return s.check ?? "present";
         }) as never),
         spyOn(tableLoad, "flushCommittedLoad").mockImplementation(
            (async () => {
               order.push("flush");
               if (s.flush) throw s.flush;
            }) as never,
         ),
      ];
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         const outcome = await target
            .loadTable("c", "s", "t", s.body ?? valid, s.key)
            .catch((e) => e);
         return {
            outcome,
            order: order.slice(order.indexOf("fence") + 1),
            trace,
            record,
            defined,
            checked,
            warns: warn.mock.calls.map((c) => String(c[0])),
            errors: error.mock.calls.map((c) => String(c[0])),
            usage: (
               info.mock.calls as unknown as [
                  string,
                  { status: string; rows?: number },
               ][]
            )
               .filter((c) => c[0] === "statement_usage")
               .map((c) => c[1]),
         };
      } finally {
         for (const spy of [...spies, warn, error, info]) spy.mockRestore();
      }
   }
   /** The request's digest, which a replayed record must carry, as a first load's record has it. */
   let digestOf: string | undefined;
   const requestDigest = async () =>
      (digestOf ??= (await run({})).record!.requestDigest);

   const after = (order: string[]) => order.slice(order.indexOf("merge") + 1);

   it("hashes a request that sends none of the newer fields as an earlier release did, so a retry from before the upgrade still replays", async () => {
      expect((await run({})).record!.requestDigest).toBe(
         "d4b46f348f5b560ff6f3ce31d9edafb3277f02e2ba063390a99c6a89d75098ba",
      );
      expect(
         (
            await run({
               body: {
                  mode: "replace",
                  objects: ["o"],
                  maxDeletedRows: 0,
               },
            })
         ).record!.requestDigest,
      ).toBe(
         "fe9dc95158c9778bdcd33af92c7c0c077ad27599dc51699f6103656f44d26b57",
      );
   });

   it.each([
      ["after the fence", false],
      ["before any slot or fence, as the arrival's early read does", true],
   ])(
      "refuses a key's resend that adds a field, and replays one that repeats the body, %s",
      async (_, early) => {
         const digest = await requestDigest();
         const added = await run(
            {
               key: "k1",
               earlier: true,
               early,
               body: { ...valid, maxReplacedRows: 0 },
            },
            digest,
         );
         expect([added.outcome.status, added.outcome.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         expect(added.order).not.toContain("merge");
         const same = await run({ key: "k1", earlier: true, early }, digest);
         expect(same.outcome.load.id).toBe(EARLIER);
         expect(same.order).not.toContain("merge");
      },
   );

   it("fences before it replays what the early read found, and answers 409 LOAD_IN_PROGRESS, replaying nothing, when an earlier backend will not end", async () => {
      const digest = await requestDigest();
      const stuck = await run(
         {
            key: "k1",
            earlier: true,
            early: true,
            firstFence: { ended: 0, stuck: [42] },
         },
         digest,
      );
      expect([stuck.outcome.status, stuck.outcome.reason]).toEqual([
         409,
         "LOAD_IN_PROGRESS",
      ]);
      expect(stuck.outcome.headers).toEqual({ "Retry-After": "10" });
      expect(stuck.order).toEqual([]);
      const clean = await run(
         { key: "k1", earlier: true, early: true },
         digest,
      );
      expect(clean.outcome.load.id).toBe(EARLIER);
      expect(clean.order).toContain("flush");
   });

   it("goes on past a miss at the early read, and replays what the read after the fence finds", async () => {
      const digest = await requestDigest();
      let reads = 0;
      const { outcome, order } = await run(
         { key: "k1", early: true, earlier: true },
         digest,
         // The key is not there at the early read, and is by the fence.
         () => reads++ > 0,
      );
      expect(outcome.load.id).toBe(EARLIER);
      expect(order).not.toContain("merge");
      // After the fence, the read of the key is the first thing it does.
      expect(order[0]).toBe("earlier");
   });

   it("reads the snapshot horizon before the key at the early read, and reads the key after the fence only above that horizon", async () => {
      const digest = await requestDigest();
      const { trace } = await run({ key: "k1", early: true }, digest);
      expect(trace).toHaveLength(3);
      const [horizon, early, late] = trace;
      expect(horizon).toBe("horizon");
      // The early read scans the key's records from the start; the one after the fence, only those newer than the horizon.
      expect(early).not.toContain("c.snapshot_id > ");
      expect(late).toContain(`c.snapshot_id > ${HORIZON}`);
   });

   it("hands the load whether the live table was made by a define", async () => {
      expect((await run({ defined: true })).defined).toBe(true);
      expect((await run({})).defined).toBe(false);
   });

   it("answers a commit that reported failure but committed, metered, after fencing and before reading back", async () => {
      const { outcome, order, warns, usage, checked } = await run({
         merge: async () => {
            throw lostReply();
         },
      });
      expect(checked).toEqual([[{ id: 7, path: "ducklake-7.parquet" }]]);
      expect(outcome.created).toBe(true);
      expect(outcome.load).toMatchObject({
         mode: "merge",
         snapshotId: 6,
         rowsInserted: 1,
      });
      expect(after(order)).toEqual([
         "fence",
         "readBack",
         "files(5)",
         "check",
         "flush",
      ]);
      expect(warns).toContain("A load's commit had committed");
      expect(usage.map((u) => [u.status, u.rows])).toEqual([["ok", 1]]);
   });

   it("answers LOAD_FILES_LOST when the committed load's files are missing, with only its id and snapshot, and never flushes", async () => {
      const { outcome, order, errors } = await run({
         merge: async () => {
            throw lostReply();
         },
         check: "missing",
      });
      expect(outcome).toBeInstanceOf(CatalogAdminError);
      expect([outcome.status, outcome.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(Object.keys(outcome.detail).sort()).toEqual(
         Object.keys(
            parse(
               readFileSync(resolve(REPO_ROOT, "admin-api-doc.yaml"), "utf8"),
            ).components.schemas.FilesLostDetail.properties,
         ).sort(),
      );
      expect(outcome.detail.snapshotId).toBe(6);
      expect(outcome.detail.lastGoodSnapshotId).toBe(5);
      expect(outcome.message).toContain(`load ${outcome.detail.id}`);
      expect(outcome.message).toContain(
         `exported from snapshot ${outcome.detail.snapshotId - 1}, the last known good, then rebuild it from that export`,
      );
      expect(outcome.message).not.toContain("DELETE it and load it again");
      expect(outcome.message).not.toMatch(/s3:|gs:|https?:/);
      expect(order).not.toContain("flush");
      expect(errors).toContain("A table's files are missing from storage");
   });

   it("keeps the original mapping when nothing committed: a conflict is a 409, anything else a plain error", async () => {
      const conflict = await run({
         merge: async () => {
            throw new CommitOutcomeUnknownError(
               new Error(
                  "Failed to commit DuckLake transaction: Transaction conflict: table t was altered",
               ),
               5,
            );
         },
         committed: false,
      });
      expect([conflict.outcome.status, conflict.outcome.reason]).toEqual([
         409,
         "LOAD_CONFLICT",
      ]);
      const plain = await run({
         merge: async () => {
            throw lostReply();
         },
         committed: false,
      });
      expect(plain.outcome).toBeInstanceOf(Error);
      expect(plain.outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(plain.outcome.message).toContain("connection reset");
      expect(after(plain.order)).toEqual(["fence", "readBack"]);
   });

   it("answers the original error, and warns, when an earlier backend would not end, the fence failed, or the read-back could not read", async () => {
      for (const s of [
         { fences: [{ ended: 0, stuck: [7] }] },
         { fences: [new Error("fence refused")] },
         { committed: new Error("catalog database unreachable") },
      ] as Scenario[]) {
         const { outcome, order, warns } = await run({
            ...s,
            merge: async () => {
               throw lostReply();
            },
         });
         expect(outcome).not.toBeInstanceOf(CatalogAdminError);
         expect(outcome.message).toContain("connection reset");
         expect(warns).toContain(
            "A load's commit outcome could not be confirmed",
         );
         expect(order).not.toContain("check");
      }
   });

   it("answers a post-commit 500, never LOAD_FILES_LOST or a 201, when the store or the file list cannot be checked", async () => {
      for (const s of [
         { check: new CommittedLoadError(new Error("HTTP Error: HTTP 403")) },
         { filesError: new Error("catalog database unreachable") },
      ] as Scenario[]) {
         const { outcome, order } = await run({
            ...s,
            merge: async () => {
               throw lostReply();
            },
         });
         expect(outcome).toBeInstanceOf(CommittedLoadError);
         expect(outcome).not.toBeInstanceOf(CatalogAdminError);
         expect(order).not.toContain("flush");
      }
   });

   it("reads nothing back for a failure of the load's body, a refusal, a busy lock or an out-of-memory", async () => {
      for (const failure of [
         new Error("Binder Error: no such column"),
         new LoadRefusalError("LOAD_COLUMN_MISMATCH", "columns differ"),
         new CatalogAdminError(503, "LOAD_BUSY", "busy"),
         new Error("Out of Memory Error: failed to pin block of size 256 KiB"),
      ]) {
         const { order } = await run({
            merge: async () => {
               throw failure;
            },
         });
         expect(after(order).filter((step) => step !== "assert")).toEqual([]);
      }
   });

   it("answers a flush whose reply was lost by the files it left: LOAD_FILES_LOST with the load, or its post-commit 500 when they are present", async () => {
      const lost = await run({
         merge: async () => {
            throw flushLost();
         },
         check: "missing",
      });
      expect([lost.outcome.status, lost.outcome.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(lost.outcome.detail.snapshotId).toBe(6);
      expect(lost.outcome.detail.lastGoodSnapshotId).toBe(5);
      expect(after(lost.order)[0]).toBe("fence");
      expect(after(lost.order)).toContain("files(5)");
      const present = await run({
         merge: async () => {
            throw flushLost();
         },
      });
      // The retry flushes what is still inlined, so a failed flush with its files present stays a 500.
      expect(present.outcome).toBeInstanceOf(CommittedLoadError);
      expect(present.outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(present.outcome.message).toContain("flush reply lost");
      expect(after(present.order)).toEqual(["fence", "files(5)", "check"]);
   });

   it("answers a lost flush after a load that changed nothing: LOAD_FILES_LOST with only the restore point, or its post-apply 500 when they are present", async () => {
      const lost = await run({
         merge: async () => {
            throw flushLost(false);
         },
         check: "missing",
      });
      expect([lost.outcome.status, lost.outcome.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(lost.outcome.detail).toEqual({ lastGoodSnapshotId: 5 });
      // No commit is known, so the restore names the snapshot the flush started from.
      expect(lost.outcome.message).toContain("snapshot 5, the last known good");
      expect(lost.outcome.message).not.toContain("before the one that lost");
      expect(lost.order).toContain("files(5)");
      const present = await run({
         merge: async () => {
            throw flushLost(false);
         },
      });
      expect(present.outcome).toBeInstanceOf(PostApplyError);
      expect(present.outcome).not.toBeInstanceOf(CommittedLoadError);
      expect(present.outcome).not.toBeInstanceOf(CatalogAdminError);
   });

   it("answers a lost flush's own post-commit 500 when the files cannot be confirmed", async () => {
      for (const s of [
         { check: new CommittedLoadError(new Error("HTTP Error: HTTP 403")) },
         { fences: [{ ended: 0, stuck: [7] }] },
      ] as Scenario[]) {
         const { outcome } = await run({
            ...s,
            merge: async () => {
               throw flushLost();
            },
         });
         expect(outcome).toBeInstanceOf(PostApplyError);
         expect(outcome).not.toBeInstanceOf(CatalogAdminError);
         expect(outcome.message).toContain("flush reply lost");
      }
   });

   it("checks a replay's files since the snapshot before the load's: LOAD_FILES_LOST when missing, and the merge never runs", async () => {
      const digest = await requestDigest();
      const lost = await run(
         { key: "k1", earlier: true, check: "missing" },
         digest,
      );
      expect([lost.outcome.status, lost.outcome.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(lost.outcome.detail).toEqual({
         id: EARLIER,
         snapshotId: 9,
         lastGoodSnapshotId: 8,
      });
      expect(lost.order).toContain("files(8)");
      expect(lost.order).not.toContain("merge");
      expect(lost.order).not.toContain("flush");
      const present = await run({ key: "k1", earlier: true }, digest);
      expect(present.outcome.load.id).toBe(EARLIER);
      expect(present.order.slice(-3)).toEqual(["files(8)", "check", "flush"]);
      expect(present.order).not.toContain("merge");
   });

   it("bounds a replay's file check to the files before the table's next load, so a later load's gone file never fails an earlier one", async () => {
      const digest = await requestDigest();
      const bounded = await run(
         { key: "k1", earlier: true, later: 12 },
         digest,
      );
      expect(bounded.outcome.load.id).toBe(EARLIER);
      expect(bounded.order).toContain("later");
      // The later load's own snapshot is excluded: its files are not this load's.
      expect(bounded.order).toContain("files(8,11)");
      const unbounded = await run({ key: "k1", earlier: true }, digest);
      expect(unbounded.order).toContain("files(8)");
   });

   it("bounds a replay's file check to the files before the table's next compaction too, so a compaction's gone files never name this load", async () => {
      const digest = await requestDigest();
      const cases: [Scenario, string][] = [
         [{ compaction: 12 }, "files(8,11)"],
         [{ compaction: 12, later: 15 }, "files(8,11)"],
         [{ compaction: 15, later: 12 }, "files(8,11)"],
      ];
      for (const [scenario, files] of cases) {
         const bounded = await run(
            { key: "k1", earlier: true, ...scenario },
            digest,
         );
         expect(bounded.outcome.load.id).toBe(EARLIER);
         expect(bounded.order).toContain(files);
      }
   });

   it("answers a replay whose check fails as a post-commit 500, never a 409 or a 422", async () => {
      const { outcome, order } = await run(
         {
            key: "k1",
            earlier: true,
            check: new CommittedLoadError(new Error("HTTP Error: HTTP 403")),
         },
         await requestDigest(),
      );
      expect(outcome).toBeInstanceOf(CommittedLoadError);
      expect(outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(order).not.toContain("merge");
   });

   it("names a broken table for a load that reads a file of it gone, with no detail and no storage URL", async () => {
      const { outcome } = await run({
         merge: async () => {
            throw new Error(
               "HTTP Error: HTTP GET error on 'https://s3.example/b/ducklake-0198e1a2-7c3b-7d11-9a4e-5b6f7a8b9c0d.parquet' (HTTP 404)",
            );
         },
      });
      expect([outcome.status, outcome.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(outcome.detail).toBeUndefined();
      expect(outcome.message).not.toContain("s3.example");
      const objectGone = await run({
         merge: async () => {
            throw new Error(
               "HTTP Error: HTTP GET error on 'gs://b/p/a.parquet' (HTTP 404)",
            );
         },
      });
      expect(objectGone.outcome.reason).toBeUndefined();
   });

   it("answers 503 LOAD_BUSY lost for a session the next load's fence ended, and the plain failure when the lock is held", async () => {
      const failure = () => {
         throw new Error("terminating connection due to administrator command");
      };
      const victim = await run({
         merge: async () => failure(),
         lockLost: true,
      });
      expect([victim.outcome.status, victim.outcome.reason]).toEqual([
         503,
         "LOAD_BUSY",
      ]);
      const held = await run({ merge: async () => failure() });
      expect(held.outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(held.outcome.message).toContain("terminating connection");
   });
});

describe("a table compaction", () => {
   const compact = (a: CatalogAdmin, schema = "s", body?: unknown) =>
      refusalOf(() => a.compactTable("c", schema, "t", body));

   it("takes no body", async () => {
      expect(await compact(admin, "s", { x: 1 })).toEqual([
         400,
         "INVALID_REQUEST",
      ]);
      expect(await compact(admin, "s", {})).toBeUndefined();
      expect(await compact(admin, "s", undefined)).toBeUndefined();
   });

   it("names a plain identifier, as every table route does", async () => {
      expect(await compact(admin, "a-b")).toEqual([400, "INVALID_REQUEST"]);
      expect(
         await refusalOf(() => admin.compactTable("c", "s", "t-1", {})),
      ).toEqual([400, "INVALID_REQUEST"]);
   });

   it("allows main, which a load refuses as reserved", async () => {
      expect(await compact(admin, "main")).toBeUndefined();
      expect(await compact(admin, "Main")).toBeUndefined();
   });

   it("waits for a load slot as a load does, and answers 503 LOAD_BUSY slot when none frees", async () => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
         loadSlotWaitMillis: 30,
      });
      const held = (await target.slots.acquire())!;
      try {
         const error = await target.compactTable("c", "s", "t", {}).then(
            () => undefined,
            (e) => e,
         );
         expect([error.status, error.reason, error.detail]).toEqual([
            503,
            "LOAD_BUSY",
            { cause: "slot" },
         ]);
      } finally {
         held.release();
      }
   });

   describe("under the table's lock", () => {
      const EARLIER_SNAPSHOT = 5;
      interface Scenario {
         /** Whether the catalog records the table. */
         table?: boolean;
         compact?: () => Promise<unknown>;
         /** The snapshot the commit in doubt landed in, when it did. */
         landed?: number;
         /** The snapshots the call's steps committed, which the catalog lists after them. */
         committed?: number[];
         check?: "present" | "missing";
         stuck?: number[];
      }

      async function run(s: Scenario) {
         const target = new CatalogAdmin({
            catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
         });
         const internals = target as unknown as Record<string, unknown>;
         const sent: string[] = [];
         const pg = async (sql: string) => {
            sent.push(sql);
            if (sql.startsWith("SELECT 1 WHERE")) {
               return s.table === false ? [] : [{}];
            }
            if (sql.includes("max(snapshot_id)")) return [{ id: 4 }];
            if (sql.includes(tableLoad.compactionMessage("s", "t"))) {
               if (s.committed) {
                  return s.committed.map((snapshot_id) => ({ snapshot_id }));
               }
               return s.landed === undefined ? [] : [{ snapshot_id: s.landed }];
            }
            return sql.includes("ducklake_schema") ? [{}] : [];
         };
         const lock = {
            pg,
            pgAfterCommit: pg,
            assertLockHeld: async () => undefined,
            tag: "publisher-load:00ff00ff00ff00ff",
            fence: async () => ({ ended: 0, stuck: s.stuck ?? [] }),
         };
         const compacting = spyOn(
            tableLoad,
            "compactStorageTable",
         ).mockImplementation(
            (async () =>
               s.compact?.() ??
               Promise.resolve({
                  filesRewritten: 1,
                  filesMerged: 2,
               })) as never,
         );
         const checking = spyOn(
            tableLoad,
            "checkFilesPresent",
         ).mockImplementation((async () => s.check ?? "present") as never);
         const spies = [
            spyOn(target, "withTableLock").mockImplementation(((
               _name: string,
               _schema: string,
               _table: string,
               fn: (lock: unknown) => unknown,
            ) => fn(lock)) as never),
            spyOn(internals, "requireCatalog" as never).mockResolvedValue(
               undefined as never,
            ),
            spyOn(internals, "schemaOwner" as never).mockResolvedValue(
               "o" as never,
            ),
            compacting,
            checking,
         ];
         const warn = spyOn(logger, "warn").mockImplementation(() => logger);
         const error = spyOn(logger, "error").mockImplementation(() => logger);
         const info = spyOn(logger, "info").mockImplementation(() => logger);
         try {
            const outcome = await target
               .compactTable("c", "s", "t", {})
               .catch((e) => e);
            return {
               outcome,
               sent,
               filesChecked: checking.mock.calls.length,
               compactions: compacting.mock.calls.length,
               errors: error.mock.calls.map((c) => String(c[0])),
            };
         } finally {
            for (const spy of [...spies, warn, error, info]) spy.mockRestore();
         }
      }

      const lostReply = () =>
         new CommitOutcomeUnknownError(
            new Error("Failed to commit DuckLake transaction: reset"),
            EARLIER_SNAPSHOT,
         );

      it("answers the counts of the compaction and the snapshots it committed, oldest first, read above the horizon before it", async () => {
         const none = await run({});
         expect(none.outcome).toEqual({
            filesRewritten: 1,
            filesMerged: 2,
            snapshotIds: [],
         });
         const { outcome, sent } = await run({ committed: [7, 9] });
         expect(outcome).toEqual({
            filesRewritten: 1,
            filesMerged: 2,
            snapshotIds: [7, 9],
         });
         const read = sent.find((sql) => sql.includes("commit_message"))!;
         expect(read).toContain("snapshot_id > 4 ");
         expect(read).toContain("ORDER BY snapshot_id ASC");
      });

      it("answers 404 TABLE_NOT_FOUND for a table the catalog does not record, before it compacts anything", async () => {
         const { outcome, compactions } = await run({ table: false });
         expect([outcome.status, outcome.reason]).toEqual([
            404,
            "TABLE_NOT_FOUND",
         ]);
         expect(compactions).toBe(0);
      });

      it("answers 503 LOAD_BUSY predecessor when an earlier write's backend will not end", async () => {
         const { outcome } = await run({ stuck: [42] });
         expect([outcome.status, outcome.reason, outcome.detail]).toEqual([
            503,
            "LOAD_BUSY",
            { cause: "predecessor" },
         ]);
      });

      it("answers 424 LOAD_FILES_LOST, naming the snapshot it committed, when a commit in doubt landed and its files are gone", async () => {
         const { outcome, errors } = await run({
            compact: async () => {
               throw lostReply();
            },
            landed: 6,
            check: "missing",
         });
         expect([outcome.status, outcome.reason]).toEqual([
            424,
            "LOAD_FILES_LOST",
         ]);
         // A compaction has no load id, so the detail names the snapshots only.
         expect(outcome.detail).toEqual({
            snapshotId: 6,
            lastGoodSnapshotId: 5,
         });
         expect(outcome.message).toContain("snapshot 6");
         expect(outcome.message).toContain("snapshot 5, the last known good");
         expect(outcome.message).not.toContain("DELETE it and load it again");
         expect(outcome.message).not.toContain("Idempotency-Key");
         expect(errors).toContain("A table's files are missing from storage");
      });

      it("answers a plain error, not a 424, when the commit in doubt landed with its files present, or did not land", async () => {
         for (const s of [
            { landed: 6, check: "present" as const },
            { landed: undefined, check: "missing" as const },
         ]) {
            const { outcome } = await run({
               ...s,
               compact: async () => {
                  throw lostReply();
               },
            });
            expect(outcome).toBeInstanceOf(Error);
            expect(outcome).not.toBeInstanceOf(CatalogAdminError);
         }
      });

      it("answers a plain error without reading the catalog for a commit it could not settle, when an earlier backend will not end", async () => {
         let fences = 0;
         const { outcome, sent } = await run({
            compact: async () => {
               throw lostReply();
            },
            landed: 6,
            check: "missing",
            // The first fence (admission) is clean; the one after the failure is not.
            get stuck() {
               return fences++ === 0 ? [] : [42];
            },
         });
         expect(outcome).not.toBeInstanceOf(CatalogAdminError);
         expect(
            sent.some((sql) =>
               sql.includes(tableLoad.compactionMessage("s", "t")),
            ),
         ).toBe(false);
      });

      it("answers 424 LOAD_FILES_LOST, without an Idempotency-Key to retry with, for a table whose files were already missing", async () => {
         const { outcome } = await run({
            compact: async () => {
               throw new Error(
                  "HTTP Error: HTTP GET error on 'https://s3.example/b/ducklake-0198e1a2-7c3b-7d11-9a4e-5b6f7a8b9c0d.parquet' (HTTP 404)",
               );
            },
         });
         expect([outcome.status, outcome.reason]).toEqual([
            424,
            "LOAD_FILES_LOST",
         ]);
         expect(outcome.message).toContain(
            "the snapshot before the one that lost its files",
         );
         expect(outcome.message).not.toContain("Idempotency-Key");
      });

      describe("when its flush fails with the outcome unknown", () => {
         const flushFailed = (cause: Error) =>
            new FlushOutcomeUnknownError(cause, EARLIER_SNAPSHOT);
         const lostFlush = new Error("IO Error: flush reply lost");

         it("answers 424 LOAD_FILES_LOST, without a snapshot to name, when the files it wrote are gone", async () => {
            const { outcome, errors } = await run({
               compact: async () => {
                  throw flushFailed(lostFlush);
               },
               check: "missing",
            });
            expect([outcome.status, outcome.reason]).toEqual([
               424,
               "LOAD_FILES_LOST",
            ]);
            expect(outcome.detail).toEqual({
               lastGoodSnapshotId: EARLIER_SNAPSHOT,
            });
            expect(outcome.message).toContain(
               `snapshot ${EARLIER_SNAPSHOT}, the last known good`,
            );
            expect(outcome.message).not.toContain("before the one that lost");
            expect(outcome.message).not.toContain("Idempotency-Key");
            expect(errors).toContain(
               "A table's files are missing from storage",
            );
         });

         it("answers the failure itself, as a memory failure keeps its 422, when the files are present", async () => {
            const { outcome } = await run({
               compact: async () => {
                  throw flushFailed(
                     new Error(
                        "Out of Memory Error: failed to pin block of size 256.0 KiB",
                     ),
                  );
               },
               check: "present",
            });
            expect([outcome.status, outcome.reason]).toEqual([
               422,
               "LOAD_TOO_LARGE",
            ]);
         });

         it("answers the failure itself, not a post-apply one, when the files are present and it is nothing known", async () => {
            const { outcome } = await run({
               compact: async () => {
                  throw flushFailed(lostFlush);
               },
               check: "present",
            });
            expect(outcome).toBe(lostFlush);
         });

         it("answers the failure itself without reading any file when an earlier backend will not end", async () => {
            let fences = 0;
            const { outcome, filesChecked } = await run({
               compact: async () => {
                  throw flushFailed(lostFlush);
               },
               check: "missing",
               get stuck() {
                  return fences++ === 0 ? [] : [42];
               },
            });
            expect(outcome).toBe(lostFlush);
            expect(filesChecked).toBe(0);
         });
      });

      it("answers a conflicting commit as 409 LOAD_CONFLICT", async () => {
         const { outcome } = await run({
            compact: async () => {
               throw new Error(
                  "Failed to commit: Transaction conflict - attempting to delete file",
               );
            },
         });
         expect([outcome.status, outcome.reason]).toEqual([
            409,
            "LOAD_CONFLICT",
         ]);
      });

      it("answers a memory or spill failure as 422 LOAD_TOO_LARGE, advising a compaction", async () => {
         const { outcome } = await run({
            compact: async () => {
               throw new Error(
                  "Out of Memory Error: failed to pin block of size 256.0 KiB",
               );
            },
         });
         expect([outcome.status, outcome.reason]).toEqual([
            422,
            "LOAD_TOO_LARGE",
         ]);
         expect(outcome.message).toContain("Compact the table more often");
         expect(outcome.message).not.toContain("load a key");
      });
   });
});

describe("a table PUT's body", () => {
   const definition = { objects: ["gs://b/p/a.parquet"], key: ["id"] };
   const refused = (body: unknown, ifAbsent = true, idempotencyKey?: string) =>
      admin.putTable("c", "s", "t", body, ifAbsent, idempotencyKey).then(
         () => undefined,
         (e) => e as CatalogAdminError,
      );

   it.each([
      ["both forms", { source, columnsFrom: definition }, "exactly one"],
      ["neither form", {}, "exactly one"],
      [
         "a body that is not an object",
         [definition],
         "body must be a JSON object",
      ],
      [
         "an unknown top-level key beside columnsFrom",
         { columnsFrom: definition, bogus: 1 },
         "Unknown key 'bogus'.",
      ],
      [
         "an unknown top-level key beside source",
         { source, bogus: 1 },
         "Unknown key 'bogus'.",
      ],
      [
         "a columnsFrom that is not an object",
         { columnsFrom: "x" },
         "'columnsFrom' must be an object",
      ],
      [
         "a key columnsFrom does not take",
         { columnsFrom: { ...definition, mode: "merge" } },
         "Unknown key 'columnsFrom.mode'.",
      ],
      [
         "no objects",
         { columnsFrom: { key: ["id"] } },
         "'objects' must list at least one object.",
      ],
      [
         "an empty list of objects",
         { columnsFrom: { objects: [] } },
         "'objects' must list at least one object.",
      ],
      [
         "the same object twice",
         { columnsFrom: { objects: ["o", "o"] } },
         "'objects' must be a list of at most 1000 distinct object URIs.",
      ],
      [
         "a key that is not a lowercase column name",
         { columnsFrom: { ...definition, key: ["ID"] } },
         "'key' must be a list of at most 16 distinct lowercase column names",
      ],
      [
         "an empty key",
         { columnsFrom: { ...definition, key: [] } },
         "'key' must list at least one column.",
      ],
   ])(
      "is refused as a 400 for %s, before any lock",
      async (_, body, message) => {
         const error = await refused(body);
         expect(error).toBeInstanceOf(CatalogAdminError);
         expect([error!.status, error!.reason]).toEqual([
            400,
            "INVALID_REQUEST",
         ]);
         expect(error!.message).toContain(message);
      },
   );

   it("takes a define that has no key, as a table without one", async () => {
      const error = await refused({ columnsFrom: { objects: ["o"] } });
      // Past every refusal, it fails reaching the unreachable catalog database.
      expect((error as Error).message).not.toMatch(/INVALID/);
      expect(error).not.toBeInstanceOf(CatalogAdminError);
   });

   it("refuses a define without If-None-Match, and one with an Idempotency-Key", async () => {
      const without = await refused({ columnsFrom: definition }, false);
      expect([without!.status, without!.reason]).toEqual([
         400,
         "INVALID_REQUEST",
      ]);
      expect(without!.message).toContain("If-None-Match: *");
      const keyed = await refused({ columnsFrom: definition }, true, "run-1");
      expect([keyed!.status, keyed!.reason]).toEqual([400, "INVALID_REQUEST"]);
      expect(keyed!.message).toContain("Idempotency-Key");
   });

   it("refuses a define into a reserved schema as a load is, saying where tables go", async () => {
      for (const schema of ["main", "Main"]) {
         const error = (await admin
            .putTable("c", schema, "t", { columnsFrom: definition }, true)
            .catch((e) => e)) as CatalogAdminError;
         expect([error.status, error.reason]).toEqual([400, "SCHEMA_RESERVED"]);
         expect(error.message).toContain(
            "PUT /catalogs/{catalog}/schemas/{schema}",
         );
      }
   });
});

describe("a define (PUT … columnsFrom)", () => {
   const columnsFrom = { objects: ["gs://b/p/a.parquet"], key: ["id"] };
   const TABLE = {
      schema: "s",
      name: "t",
      columns: [{ name: "id", type: "BIGINT" }],
      rowCount: 0,
      partitionedBy: [],
   };

   interface Scenario {
      /** The live table the catalog database finds, if any. */
      exists?: boolean;
      /** What the lock does in place of running its body. */
      lock?: () => Promise<never>;
      define?: () => Promise<void>;
      table?: string;
      /** Whether this process's only load slot is held while the define runs. */
      slotHeld?: boolean;
      /** Whether the lock's connection is gone by the time the define fails. */
      lockLost?: boolean;
   }

   /** The define, with the lock, the catalog database and the write doubled. */
   async function run(s: Scenario = {}) {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
         loadSlotWaitMillis: 30,
      });
      const held = s.slotHeld ? await target.slots.acquire() : undefined;
      const internals = target as unknown as Record<string, unknown>;
      const queries: string[] = [];
      const locked: string[][] = [];
      const pg = async (sql: string) => {
         queries.push(sql);
         if (sql.includes("ducklake_table")) return s.exists ? [{}] : [];
         return sql.includes("ducklake_schema") ? [{}] : [];
      };
      const defined: Record<string, unknown>[] = [];
      const spies = [
         spyOn(target, "withTableLock").mockImplementation(((
            name: string,
            schema: string,
            table: string,
            fn: (lock: unknown) => unknown,
         ) => {
            locked.push([name, schema, table]);
            return s.lock
               ? s.lock()
               : fn({
                    pg,
                    tag: "publisher-load:00ff00ff00ff00ff",
                    assertLockHeld: async () => {
                       if (s.lockLost) {
                          throw new CatalogAdminError(
                             503,
                             "LOAD_BUSY",
                             "The lock was lost; retry the write.",
                             { cause: "lost" },
                          );
                       }
                    },
                 });
         }) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(target, "getTable").mockResolvedValue(TABLE as never),
         spyOn(tableLoad, "defineStorageTable").mockImplementation(((
            params: Record<string, unknown>,
         ) => {
            defined.push(params);
            return s.define?.() ?? Promise.resolve();
         }) as never),
      ];
      try {
         const outcome = await target
            .putTable("c", "s", s.table ?? "t", { columnsFrom }, true)
            .catch((e) => e);
         return { outcome, queries, locked, defined };
      } finally {
         held?.release();
         for (const spy of spies) spy.mockRestore();
      }
   }

   it("answers the empty table, defined from the objects and key, under the table's lock", async () => {
      const { outcome, locked, defined } = await run();
      expect(outcome).toEqual({ table: TABLE, created: true });
      expect(locked).toEqual([["c", "s", "t"]]);
      expect(defined).toHaveLength(1);
      expect(defined[0]).toMatchObject({
         destinationName: "c",
         schemaName: "s",
         tableName: "t",
         ...columnsFrom,
      });
   });

   it("answers a schema dropped during the define's transaction as a missing schema, as the precheck does, whatever the names hold", async () => {
      const { outcome } = await run({
         define: () =>
            Promise.reject(
               new Error(
                  'TransactionContext Error: Failed to commit: Transaction conflict - attempting to create table orders_created in schema s with index "7" - but another transaction has dropped this schema',
               ),
            ),
      });
      expect([outcome.status, outcome.reason]).toEqual([
         404,
         "SCHEMA_NOT_FOUND",
      ]);
   });

   it("takes no load slot: it runs while this process's slot is held", async () => {
      const { outcome, defined } = await run({ slotHeld: true });
      expect(outcome).toEqual({ table: TABLE, created: true });
      expect(defined).toHaveLength(1);
   });

   it("answers a held table lock as 503 LOAD_BUSY, as the lock raises it, and writes nothing", async () => {
      const busy = new CatalogAdminError(
         503,
         "LOAD_BUSY",
         "A write to 'c.s.t' is already running.",
      );
      const { outcome, defined } = await run({
         lock: () => Promise.reject(busy),
      });
      expect(outcome).toBe(busy);
      expect(defined).toEqual([]);
   });

   it("answers a table that exists as 412 TABLE_EXISTS, found by its folded name, without writing", async () => {
      const { outcome, queries, defined } = await run({
         exists: true,
         table: "T",
      });
      expect([outcome.status, outcome.reason]).toEqual([412, "TABLE_EXISTS"]);
      expect(defined).toEqual([]);
      expect(queries.some((q) => q.includes("lower(t.table_name) = 't'"))).toBe(
         true,
      );
   });

   it("answers 503 LOAD_BUSY lost for a define whose session the next write's fence ended, and the plain failure while the lock is held", async () => {
      const failure = () =>
         Promise.reject(
            new Error("terminating connection due to administrator command"),
         );
      const victim = await run({ define: failure, lockLost: true });
      expect([victim.outcome.status, victim.outcome.reason]).toEqual([
         503,
         "LOAD_BUSY",
      ]);
      const held = await run({ define: failure });
      expect(held.outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(held.outcome.message).toContain("terminating connection");
   });

   it("leaves a define whose COMMIT reply was lost as that failure when its lock is lost too, for it may have committed", async () => {
      const { outcome } = await run({
         define: () =>
            Promise.reject(
               new CommitOutcomeUnknownError(new Error("reply lost"), 4),
            ),
         lockLost: true,
      });
      expect(outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(outcome.message).toContain("reply lost");
   });

   it("answers a table another transaction created first as 412 TABLE_EXISTS", async () => {
      const { outcome } = await run({
         define: () =>
            Promise.reject(
               new ConflictError("Table 's.t' already exists in 'c'."),
            ),
      });
      expect([outcome.status, outcome.reason]).toEqual([412, "TABLE_EXISTS"]);
   });

   it("answers a schema dropped meanwhile as 404, and leaves any other failure to answer 500", async () => {
      const dropped = await run({
         define: () =>
            Promise.reject(
               new Error(
                  'Binder Error: Schema "s" not found in DuckLakeCatalog "c"',
               ),
            ),
      });
      expect([dropped.outcome.status, dropped.outcome.reason]).toEqual([
         404,
         "SCHEMA_NOT_FOUND",
      ]);
      const other = new Error("boom");
      expect((await run({ define: () => Promise.reject(other) })).outcome).toBe(
         other,
      );
   });

   it("answers an object the objects refuse as the load does", async () => {
      const { outcome } = await run({
         define: () =>
            Promise.reject(
               new LoadRefusalError(
                  "LOAD_COLUMN_MISMATCH",
                  "Key column 'id' is not a column of the objects.",
                  {
                     violation: "missing_key",
                  },
               ),
            ),
      });
      expect([
         outcome.status,
         outcome.reason,
         outcome.detail?.violation,
      ]).toEqual([422, "LOAD_COLUMN_MISMATCH", "missing_key"]);
   });
});

describe("a {source} PUT", () => {
   const SNAPSHOT = 9;

   interface Scenario {
      /** Whether the table is live. */
      exists?: boolean;
      key?: string;
      /** The copy a key committed, at snapshot 9 (`created` is what it answered). */
      earlier?: { requestDigest?: string; created: boolean };
      /** Reads the key as the lock does before any slot or fence. */
      early?: boolean;
      /** Whether the earlier copy is visible to this read of the key. */
      visible?: () => boolean;
      fence?: { ended: number; stuck: number[] };
      body?: unknown;
      /** What the copy fails with, and whether the lock's connection is gone by then. */
      fail?: Error;
      lockLost?: boolean;
   }

   const put = async (
      ifAbsent: boolean,
      s: Scenario = {},
      table = "t",
   ): Promise<{
      outcome: {
         status: number;
         reason: string;
         message: string;
         detail?: unknown;
         headers?: unknown;
         created?: boolean;
      };
      written: Record<string, unknown>[];
      order: string[];
      queries: string[];
   }> => {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const written: Record<string, unknown>[] = [];
      const order: string[] = [];
      const queries: string[] = [];
      const pg = async (sql: string) => {
         queries.push(sql);
         if (sql.includes("ducklake_snapshot_changes")) {
            order.push("earlier");
            return s.earlier && (s.visible?.() ?? true)
               ? [
                    {
                       snapshot_id: SNAPSHOT,
                       commit_extra_info: JSON.stringify({
                          publisherTable: 1,
                          kind: "copy",
                          keyDigest: sql.match(/"keyDigest":"([0-9a-f]+)"/)![1],
                          requestDigest:
                             s.earlier.requestDigest ??
                             canonicalSha({ ...source, options: {} }),
                          created: s.earlier.created,
                       }),
                    },
                 ]
               : [];
         }
         if (sql.includes("ducklake_table")) return s.exists ? [{}] : [];
         return sql.includes("ducklake_schema") ? [{}] : [];
      };
      const spies = [
         spyOn(target, "withTableLock").mockImplementation((async (
            _name: string,
            _schema: string,
            _table: string,
            fn: (lock: unknown) => unknown,
            arrival?: {
               find: (pg: unknown) => Promise<{
                  replay?: (lock: unknown) => unknown;
                  scanned?: number;
               }>;
            },
         ) => {
            const lock = {
               pg,
               pgAfterCommit: pg,
               assertLockHeld: async () => {
                  if (s.lockLost) {
                     throw new CatalogAdminError(
                        503,
                        "LOAD_BUSY",
                        "The lock was lost; retry the write.",
                        { cause: "lost" },
                     );
                  }
               },
               tag: "publisher-load:00ff00ff00ff00ff",
               fence: async () => {
                  order.push("fence");
                  return s.fence ?? { ended: 0, stuck: [] };
               },
            };
            if (!arrival || !s.early) return fn(lock);
            const found = await arrival.find(pg);
            return found.replay
               ? found.replay(lock)
               : fn({ ...lock, scanned: found.scanned });
         }) as never),
         spyOn(internals, "requireCatalog" as never).mockResolvedValue(
            undefined as never,
         ),
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(internals, "confirmReplay" as never).mockImplementation(((
            _lock: unknown,
            _name: string,
            _schema: string,
            _table: string,
            committed: { snapshotId: number; what?: string },
         ) => {
            expect(committed.what).toBe("copy");
            order.push(`confirm(${committed.snapshotId})`);
            return Promise.resolve();
         }) as never),
         spyOn(target, "getTable").mockResolvedValue({} as never),
         spyOn(tableLoad, "loadStorageTable").mockImplementation(((
            params: Record<string, unknown>,
         ) => {
            written.push(params);
            order.push("write");
            return s.fail
               ? Promise.reject(s.fail)
               : Promise.resolve({ rowCount: 1, columns: [] });
         }) as never),
      ];
      try {
         const outcome = await target
            .putTable("c", "s", table, s.body ?? { source }, ifAbsent, s.key)
            .catch((e) => e);
         return { outcome, written, order, queries };
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   };

   it("finds an existing table in any case for its If-None-Match, as a load does", async () => {
      const { outcome, written, queries } = await put(
         true,
         { exists: true },
         "Orders",
      );
      expect([outcome.status, outcome.reason]).toEqual([412, "TABLE_EXISTS"]);
      expect(written).toEqual([]);
      expect(
         queries.some((q) => q.includes("lower(t.table_name) = 'orders'")),
      ).toBe(true);
   });

   it("answers 503 LOAD_BUSY lost for a copy whose session the next write's fence ended, and the plain failure while the lock is held", async () => {
      const fail = new Error(
         "terminating connection due to administrator command",
      );
      const victim = await put(true, { fail, lockLost: true });
      expect([victim.outcome.status, victim.outcome.reason]).toEqual([
         503,
         "LOAD_BUSY",
      ]);
      const held = await put(true, { fail });
      expect(held.outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(held.outcome.message).toContain("terminating connection");
   });

   it("leaves a copy whose COMMIT reply was lost as that failure when its lock is lost too, for it may have committed", async () => {
      const { outcome } = await put(true, {
         fail: new CommitOutcomeUnknownError(new Error("reply lost"), 4),
         lockLost: true,
      });
      expect(outcome).not.toBeInstanceOf(CatalogAdminError);
      expect(outcome.message).toContain("reply lost");
   });

   it("passes the lock check to the copy, for it to run right before its commit", async () => {
      const { written } = await put(true);
      expect(typeof written[0].assertLockHeld).toBe("function");
   });

   it("commits a copy record that says whether the table is new, with the digest of its source", async () => {
      const fresh = await put(true);
      expect(fresh.written[0].record).toEqual({
         publisherTable: 1,
         kind: "copy",
         requestDigest: canonicalSha({ ...source, options: {} }),
         created: true,
      });
      const replaced = await put(false, { exists: true });
      expect(replaced.written[0].record).toMatchObject({
         kind: "copy",
         created: false,
      });
   });

   it("puts the key's digest, never the key, in the record, ahead of the request's", async () => {
      const { written } = await put(true, { key: "put-1" });
      const record = written[0].record as Record<string, unknown>;
      expect(Object.keys(record)).toEqual([
         "publisherTable",
         "kind",
         "keyDigest",
         "requestDigest",
         "created",
      ]);
      expect(record.keyDigest).toBe(
         createHash("sha256").update("put-1").digest("hex"),
      );
      expect(JSON.stringify(record)).not.toContain("put-1");
   });

   it.each([
      ["a create", true],
      ["a replace", false],
   ])(
      "replays a committed key's first status for %s, before If-None-Match is checked, with no write",
      async (_, created) => {
         const { outcome, written, order } = await put(created, {
            key: "k",
            early: true,
            // The table exists, so a create-only PUT run again would be a 412.
            exists: true,
            earlier: { created },
         });
         expect(outcome.created).toBe(created);
         expect(written).toEqual([]);
         expect(order).toEqual(["earlier", "fence", `confirm(${SNAPSHOT})`]);
      },
   );

   it("answers 409 LOAD_IN_PROGRESS, replaying nothing, when an earlier backend will not end before the replay the early read found", async () => {
      const { outcome, order } = await put(true, {
         key: "k",
         early: true,
         exists: true,
         earlier: { created: true },
         fence: { ended: 0, stuck: [42] },
      });
      expect([outcome.status, outcome.reason]).toEqual([
         409,
         "LOAD_IN_PROGRESS",
      ]);
      expect(order).toEqual(["earlier", "fence"]);
   });

   it("replays the status of the copy that committed, not the resend's own If-None-Match", async () => {
      const { outcome } = await put(false, {
         key: "k",
         early: true,
         exists: true,
         earlier: { created: true },
      });
      expect(outcome.created).toBe(true);
   });

   it.each([true, false])(
      "refuses a key reused with another source as 409 IDEMPOTENCY_KEY_REUSED, and writes nothing (early read %p)",
      async (early) => {
         const { outcome, written, order } = await put(true, {
            key: "k",
            early,
            earlier: { requestDigest: "0".repeat(64), created: true },
         });
         expect([outcome.status, outcome.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         expect(written).toEqual([]);
         // The early read refuses before the fence, which only runs under the table's lock.
         expect(order).toEqual(early ? ["earlier"] : ["fence", "earlier"]);
      },
   );

   it("goes on past a miss at the early read, and replays what the read after the fence finds", async () => {
      let reads = 0;
      const { outcome, written, order } = await put(true, {
         key: "k",
         early: true,
         earlier: { created: true },
         visible: () => reads++ > 0,
      });
      expect(outcome.created).toBe(true);
      expect(written).toEqual([]);
      expect(order).toEqual([
         "earlier",
         "fence",
         "earlier",
         `confirm(${SNAPSHOT})`,
      ]);
   });

   it("answers 409 LOAD_IN_PROGRESS for a keyed PUT, and 503 LOAD_BUSY predecessor for one with no key, when an earlier backend would not end", async () => {
      const stuck = { ended: 0, stuck: [12] };
      const keyed = await put(true, { key: "k", fence: stuck });
      expect([
         keyed.outcome.status,
         keyed.outcome.reason,
         keyed.outcome.headers,
      ]).toEqual([409, "LOAD_IN_PROGRESS", { "Retry-After": "10" }]);
      const unkeyed = await put(true, { fence: stuck });
      expect([
         unkeyed.outcome.status,
         unkeyed.outcome.reason,
         unkeyed.outcome.detail,
      ]).toEqual([503, "LOAD_BUSY", { cause: "predecessor" }]);
      expect(keyed.written).toEqual([]);
      expect(unkeyed.written).toEqual([]);
   });

   it("ends an earlier backend before it reads the table, and hands the write its session's tag", async () => {
      const { written, order } = await put(true);
      expect(order).toEqual(["fence", "write"]);
      expect(
         (
            written[0].destinationConnection as {
               ducklakeConnection: {
                  catalog: { postgresConnection: { connectionString: string } };
               };
            }
         ).ducklakeConnection.catalog.postgresConnection.connectionString,
      ).toContain("application_name=publisher-load:00ff00ff00ff00ff");
   });
});

describe("confirming a replay of a committed write", () => {
   async function confirm(
      committed: {
         id?: string;
         snapshotId: number;
         what?: "copy";
         created?: boolean;
      },
      later: {
         loads?: number;
         compaction?: number;
         /** A compaction ended every file the write left live, so its own window holds none. */
         ended?: boolean;
         /** Whether storage still holds the compaction's files, and with `own` unset, every file that is checked. */
         present?: boolean;
         /** Whether storage still holds the write's own files, where `present` does not say. */
         own?: boolean;
      } = {},
   ) {
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      const pg = async (sql: string) => {
         if (sql.includes("commit_message = ")) {
            return later.compaction ? [{ snapshot_id: later.compaction }] : [];
         }
         if (sql.includes("ducklake_snapshot_changes")) {
            const above = Number(/snapshot_id > (\d+)/.exec(sql)?.[1] ?? 0);
            return later.loads && later.loads > above
               ? [
                    {
                       snapshot_id: later.loads,
                       committed_at: "2026-01-01T00:00:00.000Z",
                       commit_extra_info: JSON.stringify({
                          publisherLoad: 1,
                          table: "s.t",
                          id: "later",
                          mode: "merge",
                          requestDigest: "",
                          result: {},
                       }),
                    },
                 ]
               : [];
         }
         return [];
      };
      const spies = [
         spyOn(internals, "schemaOwner" as never).mockResolvedValue(
            "o" as never,
         ),
         spyOn(tableLoad, "checkFilesPresent").mockImplementation((async (p: {
            files: { path: string }[];
         }) =>
            (
               p.files[0].path === "own.parquet"
                  ? (later.own ?? later.present)
                  : later.present
            )
               ? "present"
               : "missing") as never),
         spyOn(tableLoad, "flushCommittedLoad").mockResolvedValue(
            undefined as never,
         ),
         spyOn(logger, "error").mockImplementation(() => logger),
      ];
      const sql: string[] = [];
      const lock = {
         pg,
         pgAfterCommit: async (query: string) => {
            sql.push(query);
            // The write's own window starts at the snapshot before its commit.
            const own = query.includes(
               `snapshot_id <= ${committed.snapshotId - 1})`,
            );
            return later.ended && own
               ? []
               : [{ id: 1, path: own ? "own.parquet" : "later.parquet" }];
         },
         assertLockHeld: async () => undefined,
         tag: "publisher-load:00ff00ff00ff00ff",
         fence: async () => ({ ended: 0, stuck: [] }),
      };
      try {
         const error = await (
            internals.confirmReplay as (...a: unknown[]) => Promise<void>
         )
            .call(target, lock, "c", "s", "t", committed)
            .catch((e: unknown) => e);
         return { error: error as CatalogAdminError, sql };
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   }

   it("names a copy's snapshot and its restore point in the detail, with no id, when the copy's files are gone", async () => {
      const { error } = await confirm({ snapshotId: 9, what: "copy" });
      expect([error.status, error.reason]).toEqual([424, "LOAD_FILES_LOST"]);
      expect(error.detail).toEqual({ snapshotId: 9, lastGoodSnapshotId: 8 });
      expect(error.message).toContain("a copy committed snapshot 9");
      expect(error.message).toContain("snapshot 8, the last known good");
   });

   it("answers a copy that created the table with deleting it, since the table did not exist before the copy", async () => {
      const { error } = await confirm({
         snapshotId: 9,
         what: "copy",
         created: true,
      });
      expect([error.status, error.reason]).toEqual([424, "LOAD_FILES_LOST"]);
      // A table the copy created has no snapshot to restore from.
      expect(error.detail).toEqual({ snapshotId: 9 });
      expect(error.message).toContain("a copy committed snapshot 9");
      expect(error.message).toContain(
         "Delete the table, then send the copy again",
      );
      expect(error.message).not.toContain("exported");
   });

   it("checks a compaction's files when it ended every file the write left live, and names its snapshot when they are gone", async () => {
      const gone = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12, ended: true },
      );
      expect([gone.error.status, gone.error.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(gone.error.detail).toEqual({
         snapshotId: 12,
         lastGoodSnapshotId: 11,
      });
      expect(gone.error.message).toContain(
         "a compaction committed snapshot 12",
      );
      expect(gone.error.message).toContain("snapshot 11, the last known good");
      const present = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12, ended: true, present: true },
      );
      expect(present.error).toBeUndefined();
   });

   it("checks a compaction's files even when some of the write's own are live, and names the compaction when they are gone", async () => {
      const gone = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12, own: true },
      );
      expect([gone.error.status, gone.error.reason]).toEqual([
         424,
         "LOAD_FILES_LOST",
      ]);
      expect(gone.error.detail).toEqual({
         snapshotId: 12,
         lastGoodSnapshotId: 11,
      });
      expect(gone.error.message).toContain(
         "a compaction committed snapshot 12",
      );
      const present = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12, own: true, present: true },
      );
      expect(present.error).toBeUndefined();
   });

   it("stops the compaction's files at the next load, which are its own", async () => {
      const { sql } = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12, loads: 15, ended: true },
      );
      const files = sql.filter((query) => query.includes("ducklake_data_file"));
      expect(files).toHaveLength(2);
      expect(files[1]).toContain("snapshot_id <= 11)");
      expect(files[1]).toContain("snapshot_id <= 14)");
   });

   it("checks a compaction that came after the next load from its own snapshot on, when that load left none of the write's files", async () => {
      const { error, sql } = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 15, loads: 12, ended: true },
      );
      expect(error.message).toContain("a compaction committed snapshot 15");
      const files = sql.filter((query) => query.includes("ducklake_data_file"));
      expect(files).toHaveLength(2);
      expect(files[1]).toContain("snapshot_id <= 14)");
   });

   it("names a load by its id and snapshot, whatever a compaction after it lost", async () => {
      const { error } = await confirm(
         { id: "L", snapshotId: 9 },
         { compaction: 12 },
      );
      expect(error.detail).toEqual({
         id: "L",
         snapshotId: 9,
         lastGoodSnapshotId: 8,
      });
      expect(error.message).toContain("snapshot 8, the last known good");
   });

   it("reads the files of the write alone: up to the snapshot before the next load or compaction, whichever comes first", async () => {
      for (const [later, through] of [
         [{ compaction: 12 }, 11],
         [{ loads: 12 }, 11],
         [{ compaction: 15, loads: 12 }, 11],
         [{ compaction: 12, loads: 15 }, 11],
      ] as const) {
         const { sql } = await confirm({ snapshotId: 9, what: "copy" }, later);
         const bound = sql.find((query) =>
            query.includes("ducklake_data_file"),
         );
         expect(bound).toContain(`snapshot_id <= ${through}`);
      }
   });
});

describe("a table write's record", () => {
   it("keeps the load list to the load prefix, whatever the author", async () => {
      const queries: string[] = [];
      const target = new CatalogAdmin({
         catalogDatabase: "host=127.0.0.1 port=1 dbname=none",
      });
      const internals = target as unknown as Record<string, unknown>;
      spyOn(internals, "requireCatalog" as never).mockResolvedValue(
         undefined as never,
      );
      spyOn(internals, "withCatalogDatabase" as never).mockImplementation(((
         fn: (pg: unknown) => unknown,
      ) =>
         fn(async (sql: string) => {
            queries.push(sql);
            return [];
         })) as never);
      await target.listLoads("c", "s", "t", 10);
      // A copy or a define record does not start with this prefix, so a reader on it never sees one.
      expect(queries[0]).toContain(`LIKE '${LOAD_RECORD_PREFIX}%'`);
      expect(queries[0]).not.toContain("c.author =");
   });
});
