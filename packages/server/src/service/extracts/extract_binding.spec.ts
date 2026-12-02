// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extract binding over a real DuckLake destination (a DuckDB-file
 * catalog, attached as `credible` on a plain DuckDB session), in process: the
 * bound connection's identity, its digest, the statement check that is the
 * boundary between packages, the typed refusals, and the destination looked
 * up again for every statement. The Postgres-backed end-to-end case is
 * tests/integration/extracts/extracts_binding.integration.spec.ts.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   MalloyConfig,
   type Connection,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   ExtractUnavailableError,
   errorReason,
   internalErrorToHttpError,
} from "../../errors";
import {
   connectionConfigOf,
   connectionTypeOf,
   extractScopeOf,
   isManagedConnection,
   managedSchemas,
   managedSchemasOf,
   recordConnectionType,
   remoteConnectionTypeOf,
} from "../connection_type";
import {
   managedScopeOf,
   recordManagedScope,
} from "../dialects/ducklake_catalog";
import { boundCatalogReadsInParse } from "../managed_catalog_scope";
import { serializeSQL } from "../single_select";
import {
   ExtractBinder,
   ExtractBoundConnection,
   ExtractDeclarationError,
   extractBinderOf,
   extractManifestFactsOf,
   type ExtractEnvironment,
} from "./extract_binding";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-binding-"));
const lake = path.join(tmp, "data") + "/";

/** Both configs name one catalog database, so the build's check calls them one catalog. */
const catalog = {
   postgresConnection: {
      host: "catalog.test",
      port: 5432,
      databaseName: "lake",
   },
};
const managedConfig = {
   name: "credible",
   type: "ducklake",
   managed: true,
   ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
};
const destinationConfig = {
   name: "credible",
   type: "ducklake",
   ducklakeConnection: {
      catalog,
      storage: { bucketUrl: lake },
      destinationSchema: "extracts",
   },
};

const SALES = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src_orders') -> { select: id, name }

source: orders is credible.table('orders') extend { measure: n is count() }
source: customers is credible.table('customers') extend { measure: n is count() }
`;

function writePackage(name: string, files: Record<string, string>): string {
   const dir = path.join(tmp, name);
   fs.mkdirSync(dir, { recursive: true });
   for (const [file, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, file), text);
   }
   return dir;
}

let destination: DuckDBConnection;
let origin: DuckDBConnection;
let managed: Connection;
/** How many times a statement looked the destination up. */
let destinationLookups = 0;
let destinations: MalloyConfig;

const env: ExtractEnvironment = {
   environmentName: "e",
   destinations: () => [destinationConfig as never],
   destinationConfig: () => destinations,
};

function binderFor(name: string, dir: string): ExtractBinder {
   return new ExtractBinder(
      { packageName: name, packagePath: dir },
      env,
      async (n) => {
         if (n === "credible") return managed;
         if (n === "pg") return origin;
         throw new Error(`no connection ${n}`);
      },
   );
}

async function lakeSQL(sql: string) {
   return (await destination.runSQL(sql)).rows;
}

beforeAll(async () => {
   destination = new DuckDBConnection("credible_dest", ":memory:");
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(tmp, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   await destination.runSQL(
      "CREATE TABLE credible.main.customers AS SELECT 1::BIGINT AS id, 'Acme Corp' AS customer_name",
   );
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async () => {
         destinationLookups++;
         return destination;
      },
   }));
   destinations = config;
   origin = new DuckDBConnection("pg", ":memory:");
   await origin.runSQL(
      "CREATE TABLE src_orders AS SELECT 1::BIGINT AS id, 'Acme' AS name",
   );
   // The managed connection: a separate session on the same catalog, scoped
   // to `main` (its own reads never matter here; its identity does).
   const own = new DuckDBConnection("credible", ":memory:");
   managed = recordConnectionType(own, "ducklake", {
      managed: true,
      schemas: managedSchemas(),
      config: managedConfig,
   });
   recordManagedScope(managed, "credible", [`${lake}main/`]);
});

afterAll(async () => {
   await destination?.close();
   await origin?.close();
   fs.rmSync(tmp, { recursive: true, force: true });
});

describe("a package's extract-bound connection", () => {
   let sales: ExtractBinder;
   let bound: ExtractBoundConnection;
   let physical: string;

   beforeAll(async () => {
      sales = binderFor("sales", writePackage("sales", { "s.malloy": SALES }));
      bound = (await sales.lookup("credible")) as ExtractBoundConnection;
      physical = [...bound.boundTables][0];
   });

   it("is a real connection that carries the managed connection's identity", () => {
      expect(bound).toBeInstanceOf(ExtractBoundConnection);
      expect(isManagedConnection(bound)).toBe(true);
      expect(managedSchemasOf(bound)).toBe(managedSchemasOf(managed));
      expect(connectionConfigOf(bound)).toBe(connectionConfigOf(managed));
      expect(connectionTypeOf(bound)).toBe(connectionTypeOf(managed));
      expect(remoteConnectionTypeOf(bound)).toBe(
         remoteConnectionTypeOf(managed),
      );
      expect(managedScopeOf(bound, "credible")).toEqual([`${lake}main/`]);
      expect(extractScopeOf(bound)).toEqual({
         catalog: "credible",
         schemas: new Set(["main"]),
         extractSchema: "extracts",
         extracts: new Set([physical]),
      });
      expect(extractScopeOf(managed)).toBeUndefined();
   });

   it("has its own digest per package and binding, never the managed connection's", async () => {
      const other = binderFor(
         "other",
         writePackage("other", { "o.malloy": SALES }),
      );
      const theirs = (await other.lookup("credible")) as ExtractBoundConnection;
      expect(bound.getDigest()).not.toBe(managed.getDigest());
      expect(theirs.getDigest()).not.toBe(bound.getDigest());
      expect([...theirs.boundTables][0]).not.toBe(physical);
      // The same binding, asked again, is the same object.
      expect(await sales.lookup("credible")).toBe(bound);
   });

   it("is undefined for a connection the package declares no extract into", async () => {
      expect(await sales.lookup("other_conn")).toBeUndefined();
   });

   it("answers a target with a prediction before its build, at its physical table", async () => {
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { k: "orders", k2: "main.orders", k3: "credible.main.orders" },
         {},
      );
      expect(errors).toEqual({});
      for (const key of ["k", "k2", "k3"]) {
         expect(schemas[key].tablePath).toBe(`credible.extracts.${physical}`);
         expect(schemas[key].connection).toBe("credible");
         expect(schemas[key].fields.map((f) => [f.name, f.type])).toEqual([
            ["id", "number"],
            ["name", "string"],
         ]);
      }
   });

   it("moves another table of the managed database to the destination, held to its scope", async () => {
      const ok = await bound.fetchSchemaForTables({ k: "customers" }, {});
      expect(ok.schemas.k.tablePath).toBe("credible.main.customers");
      const refused = await bound.fetchSchemaForTables(
         { a: `extracts.${physical}`, b: "credible.extracts.x" },
         {},
      );
      expect(Object.keys(refused.errors).sort()).toEqual(["a", "b"]);
      expect(refused.schemas).toEqual({});
   });

   it("refuses .sql()", async () => {
      const answer = await bound.fetchSchemaForSQLStruct();
      expect(answer.error).toContain("extract-raw-sql");
   });

   it("fails a read of its unbuilt table EXTRACT_NOT_BUILT, a typed 409, never reading main", async () => {
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.orders AS SELECT 666::BIGINT AS id, 'DECOY' AS name",
      );
      const error = await bound
         .runSQL(`SELECT * FROM credible.extracts.${physical}`)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(error).toBeInstanceOf(ExtractUnavailableError);
      expect(errorReason(error)).toBe("EXTRACT_NOT_BUILT");
      const http = internalErrorToHttpError(error as Error, { log: false });
      expect([http.status, http.json.reason]).toEqual([
         409,
         "EXTRACT_NOT_BUILT",
      ]);
      expect(http.json.message).toContain("credible.orders");
      expect(http.json.message).not.toContain(physical);
      // The target's name in main is never read in its place.
      const decoy = await bound
         .runSQL("SELECT * FROM credible.main.orders")
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(errorReason(decoy)).toBe("EXTRACT_NOT_BUILT");
   });

   it("reads its built table, looking the destination up for every statement", async () => {
      await lakeSQL(
         `CREATE TABLE credible.extracts.${physical} AS SELECT 1::BIGINT AS id, 'Acme' AS name`,
      );
      const before = destinationLookups;
      const result = await bound.runSQL(
         `SELECT name FROM credible.extracts.${physical}`,
      );
      expect(result.rows).toEqual([{ name: "Acme" }]);
      await bound.runSQL(`SELECT name FROM credible.extracts.${physical}`);
      expect(destinationLookups - before).toBe(2);
      // Its built columns now answer the schema.
      const { schemas } = await bound.fetchSchemaForTables({ k: "orders" }, {});
      expect(schemas.k.tablePath).toBe(`credible.extracts.${physical}`);
   });

   it("serves the next statement from a rebuilt destination generation", async () => {
      const previous = destinations;
      const swapped = new MalloyConfig({ connections: {} });
      let looked = 0;
      swapped.wrapConnections(() => ({
         lookupConnection: async () => {
            looked++;
            return destination;
         },
      }));
      destinations = swapped;
      try {
         await bound.runSQL(
            `SELECT 1 AS one FROM credible.extracts.${physical}`,
         );
         expect(looked).toBe(1);
      } finally {
         destinations = previous;
      }
   });

   it("refuses, before it runs, every statement that names anything but its own tables and the managed database's schemas", async () => {
      const other = binderFor(
         "other2",
         writePackage("other2", { "o.malloy": SALES }),
      );
      const theirs = (await other.lookup("credible")) as ExtractBoundConnection;
      const theirPhysical = [...theirs.boundTables][0];
      await lakeSQL(
         `CREATE TABLE credible.extracts.${theirPhysical} AS SELECT 'B-SECRET' AS name`,
      );
      for (const sql of [
         // Another package's extract, by its computable name.
         `SELECT * FROM credible.extracts.${theirPhysical}`,
         `SELECT (SELECT max(name) FROM credible.extracts.${theirPhysical}) AS leak`,
         // Unqualified: only a CTE the statement declares.
         `SELECT * FROM ${physical}`,
         `SELECT * FROM extracts.${physical}`,
         // The catalog, and the destination's other catalogs.
         "SELECT * FROM information_schema.tables",
         "SELECT * FROM duckdb_tables()",
         "SELECT * FROM ducklake_snapshots('credible')",
         "SELECT * FROM memory.main.x",
         // Not a SELECT.
         `DELETE FROM credible.extracts.${physical}`,
      ]) {
         const error = await bound.runSQL(sql).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect([sql, error instanceof BadRequestError]).toEqual([sql, true]);
         expect(String((error as Error).message)).not.toContain("B-SECRET");
      }
      // Its own statement shapes: a CTE over its own table, a join to main.
      const own = await bound.runSQL(
         `WITH __stage0 AS (SELECT * FROM credible.extracts.${physical} AS base) SELECT o.name, c.customer_name FROM __stage0 o LEFT JOIN credible.main.customers c ON true`,
      );
      expect(own.rows).toEqual([{ name: "Acme", customer_name: "Acme Corp" }]);
   });

   it("refuses a view put in place of a table it reads", async () => {
      await lakeSQL("CREATE SCHEMA IF NOT EXISTS credible.crm");
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.crm.secret AS SELECT 'CRM-SECRET' AS name",
      );
      await lakeSQL("DROP TABLE credible.main.customers");
      await lakeSQL(
         "CREATE VIEW credible.main.customers AS SELECT 1::BIGINT AS id, name AS customer_name FROM credible.crm.secret",
      );
      try {
         const error = await bound
            .runSQL("SELECT * FROM credible.main.customers")
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(String((error as Error).message)).not.toContain("CRM-SECRET");
      } finally {
         await lakeSQL("DROP VIEW credible.main.customers");
         await lakeSQL(
            "CREATE TABLE credible.main.customers AS SELECT 1::BIGINT AS id, 'Acme Corp' AS customer_name",
         );
      }
   });
});

describe("a package whose extract has no destination over its catalog", () => {
   it("fails its targets' readers to compile, and reads the managed database's other tables itself", async () => {
      await managed.runSQL(
         "CREATE OR REPLACE TABLE customers AS SELECT 1 AS id",
      );
      const binder = new ExtractBinder(
         {
            packageName: "nodest",
            packagePath: writePackage("nodest", { "n.malloy": SALES }),
         },
         { ...env, destinations: () => [] },
         async (n) => (n === "credible" ? managed : origin),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { t: "orders", c: "customers" },
         {},
      );
      expect(errors.t).toContain("extract-destination-unreachable");
      expect(schemas.c.tablePath).toBe("customers");
      // Held to the managed connection's own checks, not the bound scope.
      expect(extractScopeOf(bound)).toBeUndefined();
      expect((await bound.runSQL("SELECT id FROM customers")).rows).toEqual([
         { id: 1 },
      ]);
   });
});

describe("a binding it refuses to make", () => {
   it("builds no extract where the managed connection itself reads: a destination into main", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "intomain",
            packagePath: writePackage("intomain", { "m.malloy": SALES }),
         },
         {
            ...env,
            destinations: () =>
               [
                  {
                     ...destinationConfig,
                     ducklakeConnection: {
                        ...destinationConfig.ducklakeConnection,
                        destinationSchema: undefined,
                     },
                  },
               ] as never,
         },
         async (n) => (n === "credible" ? managed : origin),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { errors } = await bound.fetchSchemaForTables({ t: "orders" }, {});
      expect(errors.t).toContain(
         "extract-destination-unreachable: credible.orders: no storage destination builds extracts for credible: configure one over its catalog whose destinationSchema is not main or a schema credible reads",
      );
   });

   it("fails, rather than waits, when an extract query reads its own target", async () => {
      const binder = binderFor(
         "selfread",
         writePackage("selfread", {
            "m.malloy": `#(extract) into="credible.loop" freshness.window="1h"
query: loop_extract is credible.table('loop') -> { select: * }
`,
         }),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { errors } = await bound.fetchSchemaForTables({ t: "loop" }, {});
      expect(errors.t).toContain("does not compile on its own");
   });
});

describe("an extract's typed refusals", () => {
   it("fails EXTRACT_EXPIRED past freshness.max, and serves the last good table with no freshness.max", async () => {
      const dir = writePackage("fresh", {
         "f.malloy": `#(extract) into="credible.fresh" freshness.window="1s" freshness.max="1s"
query: fresh_extract is pg.table('main.src_orders') -> { select: id }
#(extract) into="credible.stale_ok" freshness.window="1s"
query: stale_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const bound = (await binderFor("fresh", dir).lookup(
         "credible",
      )) as ExtractBoundConnection;
      const [fresh, staleOk] = ["fresh", "stale_ok"].map(
         (t) => [...bound.boundTables].find((p) => p.startsWith(`${t}__x`))!,
      );
      for (const t of [fresh, staleOk]) {
         await lakeSQL(`CREATE TABLE credible.extracts.${t} AS SELECT 1 AS id`);
      }
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${fresh}`)).rows,
      ).toEqual([{ id: 1 }]);
      await new Promise((resolve) => setTimeout(resolve, 1_200));
      const error = await bound
         .runSQL(`SELECT * FROM credible.extracts.${fresh}`)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(errorReason(error)).toBe("EXTRACT_EXPIRED");
      expect(
         (await bound.runSQL(`SELECT * FROM credible.extracts.${staleOk}`))
            .rows,
      ).toEqual([{ id: 1 }]);
   });

   it("refuses an extract whose column maps to no DuckDB type: its readers compile on a stand-in and fail EXTRACT_REFUSED", async () => {
      await origin.runSQL(
         "CREATE OR REPLACE TABLE src_tags AS SELECT 1::BIGINT AS id, ['a', 'b'] AS tags",
      );
      const dir = writePackage("refused", {
         "r.malloy": `#(extract) into="credible.tagged" freshness.window="1h"
query: tagged_extract is pg.table('main.src_tags') -> { select: id, tags }
`,
      });
      const bound = (await binderFor("refused", dir).lookup(
         "credible",
      )) as ExtractBoundConnection;
      const { schemas, errors } = await bound.fetchSchemaForTables(
         { k: "tagged" },
         {},
      );
      expect(errors).toEqual({});
      expect(schemas.k.fields.map((f) => f.name)).toEqual(["id", "tags"]);
      const t = [...bound.boundTables][0];
      // Even a table at its name is not read: the extract was refused.
      await lakeSQL(`CREATE TABLE credible.extracts.${t} AS SELECT 1 AS id`);
      const error = await bound
         .runSQL(`SELECT * FROM credible.extracts.${t}`)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(errorReason(error)).toBe("EXTRACT_REFUSED");
      expect(String((error as Error).message)).toContain(
         "extract-type-unmapped",
      );
   });

   it("fails a declaration it cannot bind, with every finding", async () => {
      const dir = writePackage("bad", {
         "b.malloy": `#(extract) into="credible.a"\nquery: a is pg.table('t') -> { select: * }`,
      });
      const error = await binderFor("bad", dir)
         .scan()
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(error).toBeInstanceOf(ExtractDeclarationError);
      expect(String((error as Error).message)).toContain(
         "extract-freshness-window-missing",
      );
   });
});

describe("an extract table's age, read durably", () => {
   const dirOf = (name: string, max: string) =>
      writePackage(name, {
         "a.malloy": `#(extract) into="credible.${name}" freshness.window="1s" freshness.max="${max}"
query: ${name}_extract is pg.table('main.src_orders') -> { select: id }
`,
      });

   it("serves within freshness.max after the catalog expires the snapshot that created the table, reading its build's comment", async () => {
      const bound = (await binderFor("aged", dirOf("aged", "1h")).lookup(
         "credible",
      )) as ExtractBoundConnection;
      const t = [...bound.boundTables][0];
      await lakeSQL(`CREATE TABLE credible.extracts.${t} AS SELECT 1 AS id`);
      await lakeSQL(
         `COMMENT ON TABLE credible.extracts.${t} IS '{"publisherExtract":{"builtAt":"${new Date().toISOString()}"}}'`,
      );
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.later_write AS SELECT 1 AS x",
      );
      await lakeSQL(
         "CALL ducklake_expire_snapshots('credible', older_than => now())",
      );
      // A fresh binding, as after a restart: nothing remembered.
      const again = (await binderFor("aged", dirOf("aged", "1h")).lookup(
         "credible",
      )) as ExtractBoundConnection;
      expect(
         (await again.runSQL(`SELECT id FROM credible.extracts.${t}`)).rows,
      ).toEqual([{ id: 1 }]);
   });

   it("fails EXTRACT_EXPIRED, closed, when the age cannot be read at all", async () => {
      const bound = (await binderFor("ageless", dirOf("ageless", "1h")).lookup(
         "credible",
      )) as ExtractBoundConnection;
      const t = [...bound.boundTables][0];
      await lakeSQL(`CREATE TABLE credible.extracts.${t} AS SELECT 1 AS id`);
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.later_write AS SELECT 1 AS x",
      );
      await lakeSQL(
         "CALL ducklake_expire_snapshots('credible', older_than => now())",
      );
      const fresh = (await binderFor("ageless", dirOf("ageless", "1h")).lookup(
         "credible",
      )) as ExtractBoundConnection;
      const error = await fresh
         .runSQL(`SELECT id FROM credible.extracts.${t}`)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(errorReason(error)).toBe("EXTRACT_EXPIRED");
      expect(String((error as Error).message)).toContain("cannot be read");
   });

   it("measures the age from the host's manifest entry's dataAsOf, against the declaration's freshness.max", async () => {
      const binder = binderFor("manifested", dirOf("manifested", "1h"));
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const t = [...bound.boundTables][0];
      await lakeSQL(`CREATE TABLE credible.extracts.${t} AS SELECT 1 AS id`);
      binder.setManifestFacts((qualified) =>
         extractManifestFactsOf(
            {
               e1: {
                  tableName: `extracts.${t}`,
                  dataAsOf: new Date(Date.now() - 7_200_000).toISOString(),
               },
            },
            qualified,
         ),
      );
      const error = await bound
         .runSQL(`SELECT id FROM credible.extracts.${t}`)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(errorReason(error)).toBe("EXTRACT_EXPIRED");
      const body = internalErrorToHttpError(error as Error, {
         log: false,
      }).json;
      expect(body.extract).toMatchObject({
         target: "credible.manifested",
         queryName: "manifested_extract",
         freshnessMaxSeconds: 3600,
      });
      expect(body.extract?.builtAt).toBeDefined();
   });
});

describe("a table swapped while a statement runs", () => {
   it("refuses the answer when the catalog moved and a table it read is no longer a base table", async () => {
      const dir = writePackage("swap", {
         "s.malloy": `#(extract) into="credible.swapped" freshness.window="1h"
query: swapped_extract is pg.table('main.src_orders') -> { select: id }
`,
      });
      const bound = (await binderFor("swap", dir).lookup(
         "credible",
      )) as ExtractBoundConnection;
      await lakeSQL(
         "CREATE OR REPLACE TABLE credible.main.swap_me AS SELECT 1 AS id",
      );
      const previous = destinations;
      let swapped = false;
      const swapping = new MalloyConfig({ connections: {} });
      swapping.wrapConnections(() => ({
         lookupConnection: async () =>
            ({
               ...destination,
               // The writer swaps the table for a view as the statement runs.
               runSQL: async (sql: string, options?: unknown) => {
                  if (
                     !swapped &&
                     sql === "SELECT id FROM credible.main.swap_me"
                  ) {
                     swapped = true;
                     await lakeSQL("DROP TABLE credible.main.swap_me");
                     await lakeSQL(
                        "CREATE VIEW credible.main.swap_me AS SELECT 2 AS id",
                     );
                  }
                  return destination.runSQL(sql, options as never);
               },
               fetchSchemaForTables:
                  destination.fetchSchemaForTables.bind(destination),
            }) as unknown as Connection,
      }));
      destinations = swapping;
      try {
         const error = await bound
            .runSQL("SELECT id FROM credible.main.swap_me")
            .then(
               () => undefined,
               (e: unknown) => e,
            );
         expect(error).toBeInstanceOf(BadRequestError);
      } finally {
         destinations = previous;
         await lakeSQL("DROP VIEW IF EXISTS credible.main.swap_me");
      }
   });
});

describe("a connection an extract reads that gives it no address", () => {
   it("fails its readers to compile, and never hashes the missing identity", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "noaddr",
            packagePath: writePackage("noaddr", {
               "n.malloy": `#(extract) into="credible.n" freshness.window="1h"
query: n_extract is gone.table('main.t') -> { select: * }
`,
            }),
         },
         env,
         async (n) => {
            if (n === "credible") return managed;
            throw new Error(`no connection ${n}`);
         },
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { errors } = await bound.fetchSchemaForTables({ t: "n" }, {});
      expect(errors.t).toContain(
         "extract-connection-identity-incomplete: n_extract reads gone",
      );
      expect(errors.t).toContain("it does not resolve");
   });
});

describe("what an extract-bound connection's statement check refuses", () => {
   const scope = {
      catalog: "credible",
      schemas: new Set(["main"]),
      extractSchema: "extracts",
      extracts: new Set(["orders__xaaaa"]),
   };
   const read = async (sql: string) =>
      boundCatalogReadsInParse((await serializeSQL(sql)).statements, scope);

   it("refuses a function that discloses the session", async () => {
      for (const sql of [
         "SELECT current_setting('memory_limit') AS v",
         "SELECT getvariable('x') AS v",
         "SELECT current_database() AS v",
         "SELECT current_schema() AS v",
         "SELECT current_user AS v",
         "SELECT version() AS v",
         "SELECT duckdb_api() AS v",
      ]) {
         expect([sql, "refused" in (await read(sql))]).toEqual([sql, true]);
      }
      expect("refused" in (await read("SELECT current_date AS d"))).toBe(false);
   });

   it("admits an unqualified name only as a CTE in scope where it is named", async () => {
      expect(
         "refused" in
            (await read(
               "WITH x AS (SELECT * FROM credible.extracts.orders__xaaaa) SELECT * FROM x",
            )),
      ).toBe(false);
      // A CTE declared inside a subquery is not in scope outside it.
      expect(
         "refused" in
            (await read(
               "SELECT * FROM x, (WITH x AS (SELECT 1 AS a) SELECT * FROM x) AS s",
            )),
      ).toBe(true);
      // Nor is a CTE of a sibling union branch.
      expect(
         "refused" in
            (await read(
               "(WITH y AS (SELECT 1 AS a) SELECT * FROM y) UNION ALL (SELECT * FROM y)",
            )),
      ).toBe(true);
   });
});

describe("the tables an extract may read, by dialect", () => {
   const typed = (type: string) => {
      const config = {
         name: "src",
         type,
         postgresConnection: { host: "h", databaseName: "d" },
         bigqueryConnection: { defaultProjectId: "p" },
         snowflakeConnection: { account: "a", database: "d" },
         duckdbConnection: {},
      };
      // Answers no table: a binding that names its tables in full gets as
      // far as predicting, and fails there.
      const fake = {
         name: "src",
         dialectName: "duckdb",
         getDigest: () => "src",
         fetchSchemaForTables: async (tables: Record<string, string>) => ({
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((k) => [k, "no such table"]),
            ),
         }),
         fetchSchemaForSQLStruct: async () => ({ error: "no" }),
      };
      return recordConnectionType(fake, type, {
         config,
      }) as unknown as Connection;
   };
   const errorFor = async (type: string, path: string) => {
      const binder = new ExtractBinder(
         {
            packageName: `q_${type}`,
            packagePath: writePackage(`q_${type}_${path.replace(/\W/g, "_")}`, {
               "q.malloy": `#(extract) into="credible.q" freshness.window="1h"
query: q_extract is src.table('${path}') -> { select: * }
`,
            }),
         },
         env,
         async (n) => (n === "credible" ? managed : typed(type)),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      return (await bound.fetchSchemaForTables({ t: "q" }, {})).errors.t;
   };

   it("names a Postgres table's schema, a BigQuery table's project and a Snowflake table's database and schema, with the contract's wording", async () => {
      expect(await errorFor("postgres", "orders")).toContain(
         "extract-table-unqualified: q_extract reads orders on src without naming its schema: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<schema>.orders')",
      );
      expect(await errorFor("bigquery", "sales.orders")).toContain(
         "reads sales.orders on src without naming its project: an extract's table name hashes the dataset src reaches, never a default schema or search path, so name the table in full, as src.table('<project>.sales.orders')",
      );
      expect(await errorFor("snowflake", "orders")).toContain(
         "without naming its database and schema",
      );
      expect(await errorFor("snowflake", "orders")).toContain(
         "src.table('<database>.<schema>.orders')",
      );
   });

   it("refuses a relative file path, which resolves through the session's directory", async () => {
      expect(await errorFor("duckdb", "data/orders.csv")).toContain(
         "without naming its absolute path",
      );
      expect(await errorFor("duckdb", "orders.parquet")).toContain(
         "without naming its absolute path",
      );
   });

   it("binds a table named in full, or a file by URL or absolute path", async () => {
      for (const [type, path] of [
         ["postgres", "public.orders"],
         ["bigquery", "p.sales.orders"],
         ["snowflake", "D.S.ORDERS"],
         ["duckdb", "s3://bucket/orders.parquet"],
         ["duckdb", "/data/orders.parquet"],
      ]) {
         const error = await errorFor(type, path);
         expect([type, path, error ?? ""]).not.toEqual(
            expect.arrayContaining([expect.stringContaining("unqualified")]),
         );
      }
   });

   it("says which fields an incomplete identity lacks, with the contract's wording", async () => {
      const binder = new ExtractBinder(
         {
            packageName: "incomplete",
            packagePath: writePackage("incomplete", {
               "q.malloy": `#(extract) into="credible.q" freshness.window="1h"
query: q_extract is bq.table('p.sales.orders') -> { select: * }
`,
            }),
         },
         env,
         async (n) =>
            n === "credible"
               ? managed
               : (recordConnectionType({ name: "bq" } as object, "bigquery", {
                    config: {
                       name: "bq",
                       type: "bigquery",
                       bigqueryConnection: {},
                    },
                 }) as Connection),
      );
      const bound = (await binder.lookup("credible")) as ExtractBoundConnection;
      const { errors } = await bound.fetchSchemaForTables({ t: "q" }, {});
      expect(errors.t).toContain(
         "extract-connection-identity-incomplete: q_extract reads bq, whose configuration does not say which dataset it reaches (defaultProjectId): an extract's table name hashes that, so set defaultProjectId on bq",
      );
   });
});

describe("an extract binder's scans", () => {
   it("binds a compile to the targets its own scan declares, and a what-if never moves the served one", async () => {
      const dir = writePackage("scans", { "s.malloy": SALES });
      const binder = binderFor("scans", dir);
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () =>
            new FixedConnectionMap(
               new Map([["credible", managed]]),
               "credible",
            ),
      );
      binder.register(config);
      expect(extractBinderOf(config)).toBe(binder);
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders"]);

      // A what-if that also extracts into customers binds it, alone.
      const whatIf = await binder.scan(
         new Map([
            [
               "s.malloy",
               `${SALES}\n#(extract) into="credible.customers" freshness.window="1h"\nquery: c_extract is pg.table('main.src_orders') -> { select: id }\n`,
            ],
         ]),
      );
      const scoped = (await binder.withWhatIf(
         new Map([
            [
               "s.malloy",
               fs
                  .readFileSync(path.join(dir, "s.malloy"), "utf8")
                  .replace("credible.orders", "credible.customers"),
            ],
         ]),
         () => binder.lookup("credible"),
      )) as ExtractBoundConnection;
      expect([...scoped.boundTables][0]).toMatch(/^customers__x/);
      const jobLookup = binder.connectionsFor(whatIf);
      const jobBound = (await jobLookup.lookupConnection(
         "credible",
      )) as ExtractBoundConnection;
      expect(
         [...jobBound.boundTables].map((t) => t.split("__x")[0]).sort(),
      ).toEqual(["customers", "orders"]);
      // The served binding is unchanged.
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders"]);
      // A compile of the files on disk adopts its scan.
      fs.writeFileSync(
         path.join(dir, "s.malloy"),
         SALES.replace("credible.orders", "credible.orders2"),
      );
      await binder.adopt(await binder.scan());
      expect([...(await binder.targetsOf("credible"))]).toEqual(["orders2"]);
      // A connection it binds nothing into falls through to the package's own.
      expect(await jobLookup.lookupConnection("pg")).toBe(origin);
   });
});
