// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection, RunSQLOptions } from "@malloydata/malloy";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import sinon from "sinon";
import type { components } from "../api";
import { BadRequestError, TableNotFoundError } from "../errors";
import { logger } from "../logger";
import { buildEnvironmentMalloyConfig } from "../service/connections/connection";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { installSettings } from "../test_helpers/settings_env";
import { fakeOf } from "../test_helpers/store_fakes";
import { ConnectionController } from "./connection.controller";

/**
 * The connection resource's metadata operations through the controller: a
 * direct connection answers from Publisher's catalog reads over the table's
 * path (a bare name qualified by the schema), a `publisher` proxy connection
 * forwards without opening a Malloy connection, and every table is held to
 * what the connection's own reads allow: a managed connection's readable
 * schemas, and on a locked DuckDB connection the relations its catalog lists
 * as its own (no file, no system relation, no DuckLake metadata catalog).
 */

type ApiConnection = components["schemas"]["Connection"];

function controllerOn(
   apiConnection: Record<string, unknown>,
   malloyConnection?: Connection,
): { controller: ConnectionController; opened: sinon.SinonStub } {
   const controller = new ConnectionController(
      fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            assertCanAdmitQuery: () => undefined,
            getApiConnection: () => apiConnection,
         }),
      }),
   );
   const internals = controller as unknown as {
      getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
   };
   const opened = sinon
      .stub(internals, "getMalloyConnection")
      .resolves(malloyConnection as Connection);
   return { controller, opened };
}

/** What `run` threw, by class, or undefined when it answered. */
async function thrown(run: () => Promise<unknown>): Promise<unknown> {
   try {
      await run();
      return undefined;
   } catch (error) {
      return error;
   }
}

const COLLATIONS = { include: new Set(["collations"] as const) };

/**
 * Whether a table read with `include=collations` gave no collations: it was
 * refused, or it answered `collationUnsupported` with no column carrying a
 * collation or a native type.
 */
async function noCollations(
   read: () => Promise<{
      collationUnsupported?: string;
      columns?: { collation?: unknown; nativeType?: unknown }[];
   }>,
): Promise<boolean> {
   try {
      const table = await read();
      return (
         typeof table.collationUnsupported === "string" &&
         (table.columns ?? []).every(
            (c) => c.collation === undefined && c.nativeType === undefined,
         )
      );
   } catch {
      return true;
   }
}

/**
 * The access records written from now on, read when called: each is the
 * logger's `info("Access record", record)` line, off a spy that afterEach's
 * sinon.restore() removes.
 */
function accessRecords(): () => Record<string, unknown>[] {
   const info = sinon.spy(logger, "info");
   return () =>
      info
         .getCalls()
         .map((call) => call.args as unknown[])
         .filter(([message]) => message === "Access record")
         .map(([, record]) => record as Record<string, unknown>);
}

describe("ConnectionController metadata operations", () => {
   let duckdb: DuckDBConnection;
   // In-memory DuckDB instances are shared in process: a schema of its own.
   const S = `ccm_${Math.random().toString(36).slice(2, 8)}`;
   const realFetch = globalThis.fetch;
   beforeAll(async () => {
      duckdb = new DuckDBConnection("warehouse", ":memory:");
      await duckdb.runSQL(`CREATE SCHEMA ${S}`);
      await duckdb.runSQL(`CREATE TABLE ${S}.t (id INTEGER, name VARCHAR)`);
      await duckdb.runSQL(`INSERT INTO ${S}.t VALUES (1, 'a'), (2, 'b')`);
   });
   afterAll(async () => {
      await duckdb.runSQL(`DROP SCHEMA ${S} CASCADE`);
      await duckdb.close();
   });
   afterEach(() => {
      sinon.restore();
      globalThis.fetch = realFetch;
   });

   it("answers an Azure SAS attachment's table with no SAS token in its source", async () => {
      const token = "sv=2024-01-01&se=2030-01-01&sig=S3CRETSIG";
      const read: string[] = [];
      const malloy = {
         dialectName: "duckdb",
         fetchTableSchema: async (name: string, tablePath: string) => {
            read.push(tablePath);
            return {
               type: "table",
               name,
               tablePath,
               connection: "lake",
               dialect: "duckdb",
               fields: [{ name: "id", type: "number" }],
            };
         },
      } as unknown as Connection;
      const { controller } = controllerOn(
         {
            name: "lake",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "azure_db",
                     type: "azure",
                     azureConnection: {
                        authType: "sas_token",
                        sasUrl: `https://acct.blob.core.windows.net/data/*.parquet?${token}`,
                     },
                  },
               ],
            },
         },
         malloy,
      );
      const table = await controller.getTable(
         "e",
         "lake",
         "azure_db",
         "azure_db.orders.parquet",
      );
      // The read itself is signed; the answer is not.
      expect(read.join()).toContain("sig=S3CRETSIG");
      expect(JSON.stringify(table)).not.toContain("S3CRETSIG");
      expect(JSON.parse(table.source!).tablePath).toBe(
         "https://acct.blob.core.windows.net/data/orders.parquet",
      );
   });

   it("adds collations to a table read only when asked, and reads nothing more without", async () => {
      const { controller } = controllerOn(
         { name: "warehouse", type: "duckdb" },
         duckdb,
      );
      const sent: string[] = [];
      const runSQL = duckdb.runSQL.bind(duckdb);
      const spy = sinon
         .stub(duckdb, "runSQL")
         .callsFake(async (sql: string, options?: RunSQLOptions) => {
            sent.push(sql);
            return runSQL(sql, options);
         });
      const plain = await controller.getTable("e", "warehouse", S, `${S}.t`);
      expect(plain).not.toHaveProperty("method");
      expect(plain).not.toHaveProperty("defaultCollation");
      expect(plain.columns?.[0]).not.toHaveProperty("nativeType");
      expect(sent.some((q) => /duckdb_tables|duckdb_views/.test(q))).toBe(
         false,
      );
      const withCollations = await controller.getTable(
         "e",
         "warehouse",
         S,
         `${S}.t`,
         undefined,
         undefined,
         { include: new Set(["collations"] as const) },
      );
      spy.restore();
      expect(withCollations).toMatchObject({
         resource: `${S}.t`,
         method: "catalog",
         defaultCollation: "binary",
      });
      expect(withCollations.columns).toEqual([
         expect.objectContaining({
            name: "id",
            type: plain.columns?.[0].type,
            nativeType: "INTEGER",
            collation: null,
         }),
         expect.objectContaining({
            name: "name",
            nativeType: "VARCHAR",
            collation: "binary",
         }),
      ]);
      // Without the include, the table is the plain read, field for field.
      const { method, asOf, defaultCollation, ...rest } = withCollations;
      void method;
      void asOf;
      void defaultCollation;
      expect(rest.source).toBe(plain.source);
   });

   it("writes an ungated access record for a counted stats answer only", async () => {
      const records = accessRecords();
      const { controller } = controllerOn(
         { name: "warehouse", type: "duckdb" },
         duckdb,
      );
      const stats = await controller.getTableStats(
         "e",
         "warehouse",
         S,
         `${S}.t`,
         undefined,
         undefined,
         { identity: { caller: "alice" } },
      );
      expect(stats).toMatchObject({ method: "counted", rowCount: 2 });
      await controller.getTable(
         "e",
         "warehouse",
         S,
         `${S}.t`,
         undefined,
         undefined,
         { include: new Set(["collations"] as const) },
      );
      const declined = await controller.getTableStats(
         "e",
         "warehouse",
         S,
         `${S}.t`,
         undefined,
         undefined,
         { countRows: false },
      );
      expect(declined).toMatchObject({
         status: "answered",
         method: "catalog",
         rowCount: 2,
      });
      expect(records()).toHaveLength(1);
      expect(records()[0]).toMatchObject({
         event: "access",
         connection: "warehouse",
         adHoc: true,
         decision: "ungated",
         caller: "alice",
         outcome: "ok",
      });
   });

   it("holds a query slot for a counted stats read, and releases it", async () => {
      const { controller } = controllerOn(
         { name: "warehouse", type: "duckdb" },
         duckdb,
      );
      const release = sinon.spy();
      const admit = sinon.stub().returns({ release });
      const stats = await controller.getTableStats(
         "e",
         "warehouse",
         S,
         `${S}.t`,
         undefined,
         undefined,
         { admit },
      );
      expect(stats).toMatchObject({ method: "counted", rowCount: 2 });
      expect(admit.calledOnce).toBe(true);
      expect(release.calledOnce).toBe(true);
      expect(release.calledAfter(admit)).toBe(true);
   });

   it("answers a DuckLake table from its catalog: a slot, no access record, no count", async () => {
      const root = mkdtempSync(join(tmpdir(), "ccm-lake-"));
      const lake = new DuckDBConnection("lake", join(root, "primary.duckdb"));
      try {
         await lake.runSQL("INSTALL ducklake; LOAD ducklake;");
         await lake.runSQL(
            `ATTACH 'ducklake:${join(root, "cat.ducklake")}' AS lake (DATA_PATH '${join(root, "data")}/')`,
         );
         await lake.runSQL(
            "CREATE TABLE lake.main.orders AS SELECT range AS id FROM range(40)",
         );
         await lake.runSQL("DELETE FROM lake.main.orders WHERE id < 15");
         const sent: string[] = [];
         const recording = new Proxy(lake, {
            get(target, prop, receiver) {
               if (prop === "runSQL") {
                  return (sql: string, options?: unknown) => {
                     sent.push(sql);
                     return target.runSQL(sql, options as never);
                  };
               }
               return Reflect.get(target, prop, receiver);
            },
         });
         const records = accessRecords();
         const { controller } = controllerOn(
            { name: "lake", type: "ducklake", ducklakeConnection: {} },
            recording,
         );
         const release = sinon.spy();
         const admit = sinon.stub().returns({ release });
         const stats = await controller.getTableStats(
            "e",
            "lake",
            "main",
            "lake.main.orders",
            undefined,
            undefined,
            { admit, identity: { caller: "alice" } },
         );
         expect(stats).toMatchObject({
            status: "answered",
            method: "catalog",
            rowCount: 25,
         });
         // It loads the shared metadata database, so it holds a slot.
         expect(admit.calledOnce).toBe(true);
         expect(release.calledOnce).toBe(true);
         expect(records()).toHaveLength(0);
         expect(sent.length).toBeGreaterThan(0);
         for (const sql of sent) {
            expect(sql).not.toMatch(/FROM\s+"?lake"?\s*\.\s*"?main/i);
         }
      } finally {
         await lake.close();
         rmSync(root, { recursive: true, force: true });
      }
   });

   it("refuses the request before any read when the server sheds load", async () => {
      const controller = new ConnectionController(
         fakeOf<ConnectionAdmin>({
            getEnvironment: sinon.stub().resolves({
               assertCanAdmitQuery: () => {
                  throw new Error("shed");
               },
               getApiConnection: () => ({ name: "warehouse", type: "duckdb" }),
            }),
         }),
      );
      const opened = sinon
         .stub(
            controller as unknown as {
               getMalloyConnection: () => Promise<Connection>;
            },
            "getMalloyConnection",
         )
         .resolves(duckdb);
      await expect(
         controller.getTableStats("e", "warehouse", S, "t"),
      ).rejects.toThrow("shed");
      expect(opened.called).toBe(false);
   });

   it("forwards a publisher proxy's operations without opening a connection", async () => {
      const urls: string[] = [];
      globalThis.fetch = (async (url: unknown) => {
         urls.push(String(url));
         return new Response(
            JSON.stringify({
               status: "answered",
               resource: "s.t",
               method: "catalog",
               asOf: "2026-11-28T00:00:00.000Z",
               rowCount: 9,
               bytes: null,
               lastModified: null,
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
         );
      }) as typeof fetch;
      const { controller, opened } = controllerOn({
         name: "lake",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://host.example/api/v0/projects/p/connections/lake",
         },
      });
      const stats = await controller.getTableStats("e", "lake", "s", "s.t");
      expect(urls).toEqual([
         "https://host.example/api/v0/projects/p/connections/lake/schemas/s/tables/s.t/stats",
      ]);
      expect(stats).toMatchObject({ method: "host", rowCount: 9 });
      expect(opened.called).toBe(false);
   });

   it("relays a host's nested fields and where it read them, even a field its own listing leaves out", async () => {
      globalThis.fetch = (async (url: unknown) => {
         const collations = String(url).endsWith("?include=collations");
         return new Response(
            JSON.stringify({
               resource: "s.t",
               source: '{"fields":[]}',
               // The table's own listing names the record but not its field.
               columns: [{ name: "req", type: "record" }],
               ...(collations
                  ? {
                       asOf: "2026-11-28T00:00:00.000Z",
                       relationKind: "table",
                       collationRead: "information_schema",
                       defaultCollation: "binary",
                       columns: [
                          {
                             name: "req",
                             type: "record",
                             nativeType: "STRUCT<url STRING>",
                             collation: null,
                          },
                          {
                             name: "req.url",
                             type: "string",
                             nativeType: "STRING",
                             collation: "bigquery:und:ci",
                          },
                       ],
                    }
                  : {}),
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
         );
      }) as typeof fetch;
      // The proxy's own listing names the record but not its field.
      const malloy = {
         name: "lake",
         dialectName: "standardsql",
         fetchTableSchema: async (name: string, tablePath: string) => ({
            type: "table",
            name,
            tablePath,
            connection: "lake",
            dialect: "standardsql",
            fields: [
               {
                  type: "record",
                  name: "req",
                  join: "one",
                  dialect: "standardsql",
                  fields: [],
               },
            ],
         }),
      } as unknown as Connection;
      const { controller } = controllerOn(
         {
            name: "lake",
            type: "publisher",
            publisherConnection: {
               connectionUri:
                  "https://host.example/api/v0/projects/p/connections/lake",
            },
         },
         malloy,
      );
      const table = await controller.getTable(
         "e",
         "lake",
         "s",
         "s.t",
         undefined,
         undefined,
         COLLATIONS,
      );
      expect(table).toMatchObject({
         method: "host",
         relationKind: "table",
         collationRead: "information_schema",
      });
      expect(
         table.columns?.map((c) => [c.name, c.nativeType, c.collation]),
      ).toEqual([
         ["req", "STRUCT<url STRING>", null],
         ["req.url", "STRING", "bigquery:und:ci"],
      ]);
   });

   it("places a field its listing leaves out after its record, typed as Malloy reads it", async () => {
      globalThis.fetch = (async (_url: unknown) =>
         new Response(
            JSON.stringify({
               resource: "s.t",
               source: '{"fields":[]}',
               asOf: "2026-11-28T00:00:00.000Z",
               relationKind: "table",
               collationRead: "information_schema",
               defaultCollation: "binary",
               columns: [
                  {
                     name: "req",
                     nativeType:
                        "STRUCT<url STRING, `two words` STRUCT<x STRING>>",
                     collation: null,
                  },
                  { name: "id", nativeType: "INT64", collation: null },
                  // Deeper first: it still lands under the field it extends.
                  {
                     name: "req.two words.x",
                     nativeType: "STRING",
                     collation: "binary",
                  },
                  {
                     name: "req.url",
                     nativeType: "STRING",
                     collation: "bigquery:und:ci",
                  },
                  {
                     name: "req.two words",
                     nativeType: "STRUCT<x STRING>",
                     collation: null,
                  },
                  // A type Malloy does not know stays native, never string.
                  {
                     name: "req.shape",
                     nativeType: "GEOGRAPHY",
                     collation: null,
                  },
                  {
                     name: "req.tags",
                     nativeType: "ARRAY<STRING>",
                     collation: "binary",
                  },
                  {
                     name: "req.price",
                     nativeType: "NUMERIC(10, 2)",
                     collation: null,
                  },
               ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
         )) as typeof fetch;
      // The proxy's own listing names the record and a column after it.
      const malloy = {
         name: "lake",
         dialectName: "standardsql",
         fetchTableSchema: async (name: string, tablePath: string) => ({
            type: "table",
            name,
            tablePath,
            connection: "lake",
            dialect: "standardsql",
            fields: [
               {
                  type: "record",
                  name: "req",
                  join: "one",
                  dialect: "standardsql",
                  fields: [],
               },
               { type: "number", name: "id" },
            ],
         }),
      } as unknown as Connection;
      const { controller } = controllerOn(
         {
            name: "lake",
            type: "publisher",
            publisherConnection: {
               connectionUri:
                  "https://host.example/api/v0/projects/p/connections/lake",
            },
         },
         malloy,
      );
      const table = await controller.getTable(
         "e",
         "lake",
         "s",
         "s.t",
         undefined,
         undefined,
         COLLATIONS,
      );
      expect(table.columns?.map((c) => [c.name, c.type, c.collation])).toEqual([
         ["req", "record", null],
         ["req.url", "string", "bigquery:und:ci"],
         ["req.two words", "record", null],
         ["req.two words.x", "string", "binary"],
         ["req.shape", "sql native", null],
         ["req.tags", "array", "binary"],
         ["req.price", "number", null],
         ["id", "number", null],
      ]);
   });

   it("lists a column once when the read spells its name in another case", async () => {
      globalThis.fetch = (async (_url: unknown) =>
         new Response(
            JSON.stringify({
               resource: "s.t",
               source: '{"fields":[]}',
               asOf: "2026-11-28T00:00:00.000Z",
               relationKind: "table",
               collationRead: "information_schema",
               defaultCollation: "binary",
               columns: [
                  { name: "region", nativeType: "STRING", collation: "binary" },
               ],
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
         )) as typeof fetch;
      const malloy = {
         name: "lake",
         dialectName: "standardsql",
         fetchTableSchema: async (name: string, tablePath: string) => ({
            type: "table",
            name,
            tablePath,
            connection: "lake",
            dialect: "standardsql",
            fields: [{ type: "string", name: "Region" }],
         }),
      } as unknown as Connection;
      const { controller } = controllerOn(
         {
            name: "lake",
            type: "publisher",
            publisherConnection: {
               connectionUri:
                  "https://host.example/api/v0/projects/p/connections/lake",
            },
         },
         malloy,
      );
      const table = await controller.getTable(
         "e",
         "lake",
         "s",
         "s.t",
         undefined,
         undefined,
         COLLATIONS,
      );
      expect(
         table.columns?.map((c) => [c.name, c.nativeType, c.collation]),
      ).toEqual([["Region", "STRING", "binary"]]);
   });
});

describe("a locked environment DuckDB connection's metadata reads", () => {
   const root = mkdtempSync(join(tmpdir(), "ccm-locked-"));
   const outside = mkdtempSync(join(tmpdir(), "ccm-outside-"));
   let env: ReturnType<typeof buildEnvironmentMalloyConfig>;
   let controller: ConnectionController;
   let restoreSettings: () => void;
   const apiConnection = {
      name: "shared_duckdb",
      type: "duckdb",
      duckdbConnection: {
         setupSQL:
            "CREATE TABLE IF NOT EXISTS t1 AS SELECT 1 AS x; CREATE OR REPLACE VIEW v1 AS SELECT x FROM t1",
      },
   } as unknown as ApiConnection;

   beforeAll(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      writeFileSync(join(outside, "secret.csv"), "a,b\n1,2\n3,4\n");
      const envRoot = join(root, "env");
      mkdirSync(envRoot, { recursive: true });
      writeFileSync(join(envRoot, "inside.csv"), "a\n1\n2\n");
      env = buildEnvironmentMalloyConfig([apiConnection], envRoot);
      const malloy = (await env.malloyConfig.connections.lookupConnection(
         "shared_duckdb",
      )) as Connection;
      ({ controller } = controllerOn(
         apiConnection as Record<string, unknown>,
         malloy,
      ));
   });
   afterAll(async () => {
      sinon.restore();
      await env?.releaseConnections().catch(() => {});
      rmSync(root, { recursive: true, force: true });
      rmSync(outside, { recursive: true, force: true });
      restoreSettings();
   });

   it("answers the connection's own table, and a view's columns but not its stats", async () => {
      expect(
         await controller.getTableStats("e", "shared_duckdb", "main", "t1"),
      ).toMatchObject({ status: "answered", method: "counted", rowCount: 1 });
      expect(
         await controller.getTable(
            "e",
            "shared_duckdb",
            "main",
            "v1",
            undefined,
            undefined,
            COLLATIONS,
         ),
      ).toMatchObject({
         method: "catalog",
         collationUnsupported: "Collations are not read for a view",
         columns: [{ name: "x", nativeType: "INTEGER" }],
      });
      expect(
         await controller.getTableStats("e", "shared_duckdb", "main", "v1"),
      ).toMatchObject({ status: "unsupported" });
   });

   it("never reads a file's stats or collations, inside or outside the root, by a path", async () => {
      for (const path of [
         "inside.csv",
         `"${join(envRootOf(root), "inside")}".csv`,
         `"${join(outside, "secret")}".csv`,
      ]) {
         expect(
            await thrown(() =>
               controller.getTableStats("e", "shared_duckdb", "main", path),
            ),
         ).toBeInstanceOf(TableNotFoundError);
         expect(
            await noCollations(() =>
               controller.getTable(
                  "e",
                  "shared_duckdb",
                  "main",
                  path,
                  undefined,
                  undefined,
                  COLLATIONS,
               ),
            ),
         ).toBe(true);
      }
   });

   it("refuses or does not find DuckDB's system relations", async () => {
      for (const path of [
         "pg_catalog.pg_settings",
         "information_schema.tables",
         "duckdb_settings",
      ]) {
         const error = await thrown(() =>
            controller.getTableStats("e", "shared_duckdb", "main", path),
         );
         expect(
            error instanceof BadRequestError ||
               error instanceof TableNotFoundError,
         ).toBe(true);
         expect(
            await noCollations(() =>
               controller.getTable(
                  "e",
                  "shared_duckdb",
                  "main",
                  path,
                  undefined,
                  undefined,
                  COLLATIONS,
               ),
            ),
         ).toBe(true);
      }
   });
});

/** The environment root the locked connection resolves relative files under. */
function envRootOf(root: string): string {
   return join(root, "env");
}

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)(
   "a managed DuckLake connection's metadata reads",
   () => {
      const schema = `ccm_managed_${process.pid}`;
      const root = mkdtempSync(join(tmpdir(), "ccm-managed-"));
      const dataPath = join(root, "data") + "/";
      let pg: Client;
      let env: ReturnType<typeof buildEnvironmentMalloyConfig>;
      let controller: ConnectionController;

      beforeAll(async () => {
         const u = new URL(PG_URL!);
         const pgConn = {
            host: u.hostname,
            port: Number(u.port || 5432),
            databaseName: u.pathname.slice(1),
            userName: decodeURIComponent(u.username),
            password: decodeURIComponent(u.password),
         };
         pg = new Client({ connectionString: PG_URL });
         await pg.connect();
         await pg.query(`CREATE SCHEMA "${schema}"`);
         mkdirSync(dataPath, { recursive: true });
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pgConn.host} port=${pgConn.port} dbname=${pgConn.databaseName} user=${pgConn.userName} password=${pgConn.password}' AS c (DATA_PATH '${dataPath}', METADATA_SCHEMA '${schema}')`,
         );
         await w.run("SET ducklake_default_data_inlining_row_limit = 0");
         await w.run(
            "CREATE TABLE c.main.orders AS SELECT i AS id FROM range(1, 41) t(i)",
         );
         // A delete file, which the catalog read subtracts.
         await w.run("DELETE FROM c.main.orders WHERE id <= 5");
         await w.run("CREATE SCHEMA c.materialized");
         await w.run(
            "CREATE TABLE c.materialized.gated AS SELECT i AS secret_col FROM range(1713) t(i)",
         );
         w.closeSync();
         instance.closeSync();

         const apiConnection = {
            name: "lake",
            type: "ducklake",
            managed: true,
            ducklakeConnection: {
               catalog: { postgresConnection: pgConn, metadataSchema: schema },
               storage: { bucketUrl: dataPath },
            },
         } as ApiConnection;
         const envRoot = join(root, "env");
         mkdirSync(envRoot, { recursive: true });
         env = buildEnvironmentMalloyConfig([apiConnection], envRoot);
         const malloy = (await env.malloyConfig.connections.lookupConnection(
            "lake",
         )) as Connection;
         ({ controller } = controllerOn(
            apiConnection as Record<string, unknown>,
            malloy,
         ));
      });

      afterAll(async () => {
         sinon.restore();
         await env?.releaseConnections().catch(() => {});
         await pg?.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
         await pg?.end();
         rmSync(root, { recursive: true, force: true });
      });

      it("answers a table in main, with collations when asked", async () => {
         expect(
            await controller.getTable(
               "e",
               "lake",
               "main",
               "orders",
               undefined,
               undefined,
               COLLATIONS,
            ),
         ).toMatchObject({ method: "catalog", defaultCollation: "binary" });
         expect(
            await controller.getTableStats("e", "lake", "main", "orders"),
         ).toMatchObject({
            status: "answered",
            // Read from the Postgres catalog's metadata schema, in Postgres
            // (postgres_query), past the locked instance's gate, never
            // counted.
            method: "catalog",
            rowCount: 35,
         });
      });

      it("refuses a schema outside readableSchemas, as getTable does", async () => {
         expect(
            await thrown(() =>
               controller.getTable("e", "lake", "materialized", "gated"),
            ),
         ).toBeDefined();
         const error = await thrown(() =>
            controller.getTableStats("e", "lake", "materialized", "gated"),
         );
         expect(error).toBeInstanceOf(BadRequestError);
         expect(String((error as Error).message)).not.toContain("1713");
         expect(
            await noCollations(() =>
               controller.getTable(
                  "e",
                  "lake",
                  "materialized",
                  "gated",
                  undefined,
                  undefined,
                  COLLATIONS,
               ),
            ),
         ).toBe(true);
      });

      it("refuses the DuckLake metadata catalog", async () => {
         const path = `__ducklake_metadata_lake.${schema}.ducklake_table`;
         expect(
            await thrown(() =>
               controller.getTableStats("e", "lake", "x", path),
            ),
         ).toBeInstanceOf(BadRequestError);
         expect(
            await noCollations(() =>
               controller.getTable(
                  "e",
                  "lake",
                  "x",
                  path,
                  undefined,
                  undefined,
                  COLLATIONS,
               ),
            ),
         ).toBe(true);
      });
   },
);
