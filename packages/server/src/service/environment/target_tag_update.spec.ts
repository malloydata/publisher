// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Which updates of a connection that leave `targetTag` out clear the stored one:
// by connector type, the rule that docs/connections.md gives with a few examples.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../../api";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { fakeOf } from "../../test_helpers/store_fakes";
import { ConnectionService } from "../../usecases/connections";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { mergeConnectionUpdate } from "../connections/connection_public_view";
import type { ConnectionAdmin } from "../server_root/environment_ports";
import { Environment } from "./environment";

type ApiConnection = components["schemas"]["Connection"];
/** Settings of the type's own object, and of the connection beside it. */
type Edit = [what: string, own: object, beside?: object];

const key = (project: string, id: string) =>
   JSON.stringify({
      type: "service_account",
      project_id: project,
      private_key: id,
      client_email: "a@example.com",
   });
const PG = {
   host: "h1",
   port: 5432,
   databaseName: "d1",
   userName: "u1",
   password: "p1",
};
const attached = (fields: object) => ({
   attachedDatabases: [
      { name: "a", type: "postgres", postgresConnection: { ...PG, ...fields } },
   ],
});
const catalog = (fields: object) => ({
   catalog: { postgresConnection: { ...PG, ...fields } },
});
const bucket = (url: string, secret = "s1") => ({
   storage: { bucketUrl: url, gcsConnection: { keyId: secret, secret } },
});

const CONNECTORS: {
   title: string;
   type: string;
   own: object;
   clears: Edit[];
   keeps: Edit[];
}[] = [
   {
      title: "Postgres",
      type: "postgres",
      own: PG,
      clears: [
         ["the database", { databaseName: "d2" }],
         ["the host alone", { host: "h2" }],
         ["the port alone", { port: 6432 }],
      ],
      keeps: [
         ["the password", { password: "p2" }],
         ["the user", { userName: "u2" }],
         [
            "TLS and timeout",
            { sslmode: "require", statementTimeoutMilliseconds: 5 },
         ],
         ["the pooler setting", {}, { pooler: "pgbouncer" }],
         ["the session limit", {}, { sessionLimit: 3 }],
         [
            "a tunnel",
            {},
            {
               proxy: {
                  type: "ssh",
                  ssh: { host: "b", port: 22, username: "x" },
               },
            },
         ],
      ],
   },
   {
      title: "Postgres with no database named",
      type: "postgres",
      own: { host: "h1", userName: "u1", password: "p1" },
      clears: [
         ["the user", { userName: "u2" }],
         ["the session limit", {}, { sessionLimit: 3 }],
         ["the configEtag", {}, { configEtag: "2" }],
      ],
      keeps: [["the password", { password: "p2" }]],
   },
   {
      title: "a Postgres URI",
      type: "postgres",
      own: { connectionString: "postgresql://u1:p1@h1/d1" },
      clears: [
         ["the database", { connectionString: "postgresql://u1:p1@h1/d2" }],
         [
            "the search path",
            { connectionString: "postgresql://u1:p1@h1/d1?search_path=s" },
         ],
      ],
      keeps: [
         [
            "the user and password",
            { connectionString: "postgresql://u2:p2@h1/d1" },
         ],
      ],
   },
   {
      title: "a Postgres URI with no database",
      type: "postgres",
      own: { connectionString: "postgresql://u1:p1@h1" },
      clears: [
         ["the password alone", { connectionString: "postgresql://u1:p2@h1" }],
      ],
      keeps: [["nothing", {}]],
   },
   {
      title: "a Postgres keyword/value string",
      type: "postgres",
      own: { connectionString: "host=h1 dbname=d1 user=u1 password=p1" },
      clears: [
         [
            "the password alone",
            { connectionString: "host=h1 dbname=d1 user=u1 password=p2" },
         ],
      ],
      keeps: [["nothing", {}]],
   },
   {
      title: "BigQuery",
      type: "bigquery",
      own: { defaultProjectId: "p1", serviceAccountKeyJson: key("p1", "k1") },
      clears: [
         ["the project", { defaultProjectId: "p2" }],
         ["another billing project", { billingProjectId: "b" }],
      ],
      keeps: [
         ["the key", { serviceAccountKeyJson: key("p2", "k2") }],
         [
            "the location and the impersonated account",
            { location: "EU", impersonateServiceAccount: "b@example.com" },
         ],
      ],
   },
   {
      title: "BigQuery by its key's project",
      type: "bigquery",
      own: { serviceAccountKeyJson: key("p1", "k1") },
      clears: [
         [
            "a key of another project",
            { serviceAccountKeyJson: key("p2", "k2") },
         ],
      ],
      keeps: [["the key", { serviceAccountKeyJson: key("p1", "k2") }]],
   },
   {
      title: "BigQuery with neither project nor key",
      type: "bigquery",
      own: { location: "EU" },
      clears: [
         [
            "the impersonated account",
            { impersonateServiceAccount: "b@example.com" },
         ],
      ],
      keeps: [["nothing", {}]],
   },
   {
      title: "Snowflake",
      type: "snowflake",
      own: {
         account: "a1",
         database: "d1",
         schema: "s1",
         username: "u1",
         password: "p1",
         role: "r1",
         warehouse: "w1",
      },
      clears: [
         ["the account", { account: "a2" }],
         ["the database", { database: "d2" }],
         ["the schema", { schema: "s2" }],
      ],
      keeps: [
         [
            "the user, role and password",
            { username: "u2", role: "r2", password: "p2" },
         ],
         ["the warehouse", { warehouse: "w2" }],
      ],
   },
   {
      title: "Trino",
      type: "trino",
      own: {
         server: "https://t1",
         port: 443,
         catalog: "c1",
         schema: "s1",
         user: "u1",
         password: "p1",
      },
      clears: [
         ["the server", { server: "https://t2" }],
         ["the port alone", { port: 8443 }],
         ["the catalog", { catalog: "c2" }],
         ["the schema", { schema: "s2" }],
      ],
      keeps: [["the user and password", { user: "u2", password: "p2" }]],
   },
   {
      title: "Databricks",
      type: "databricks",
      own: {
         host: "h1",
         path: "/w1",
         token: "t1",
         defaultCatalog: "c1",
         defaultSchema: "s1",
      },
      clears: [
         ["the host", { host: "h2" }],
         ["the catalog", { defaultCatalog: "c2" }],
         ["the schema", { defaultSchema: "s2" }],
      ],
      keeps: [
         ["the token", { token: "t2" }],
         ["the HTTP path", { path: "/w2" }],
      ],
   },
   {
      title: "Databricks with setupSQL",
      type: "databricks",
      own: { host: "h1", path: "/w1", token: "t1", setupSQL: "USE CATALOG c1" },
      clears: [["the host", { host: "h2" }]],
      keeps: [
         ["setupSQL, a move that is not seen", { setupSQL: "USE CATALOG c2" }],
      ],
   },
   {
      title: "MySQL",
      type: "mysql",
      own: {
         host: "h1",
         port: 3306,
         database: "d1",
         user: "u1",
         password: "p1",
      },
      clears: [
         ["the database", { database: "d2" }],
         ["the host alone", { host: "h2" }],
         ["the port alone", { port: 3307 }],
      ],
      keeps: [["the user and password", { user: "u2", password: "p2" }]],
   },
   {
      title: "SQL Server",
      type: "sqlserver",
      own: {
         server: "h1",
         port: 1433,
         database: "d1",
         user: "u1",
         password: "p1",
      },
      clears: [
         ["the database", { database: "d2" }],
         ["the server alone", { server: "h2" }],
         ["the port alone", { port: 1434 }],
         ["the instance", { instanceName: "i2" }],
      ],
      keeps: [
         ["the user and password", { user: "u2", password: "p2" }],
         [
            "the way it signs in",
            {
               authentication: "azure-service-principal",
               tenantId: "t",
               clientId: "c",
               clientSecret: "s",
            },
         ],
      ],
   },
   {
      title: "DuckDB",
      type: "duckdb",
      own: attached({}),
      clears: [
         ["an attached database's database", attached({ databaseName: "d2" })],
         ["an attached database's port alone", attached({ port: 6432 })],
      ],
      keeps: [
         ["an attached database's password", attached({ password: "p2" })],
      ],
   },
   {
      title: "DuckDB with setupSQL",
      type: "duckdb",
      own: { setupSQL: "ATTACH 'a.db'" },
      clears: [["an attached database", attached({})]],
      keeps: [
         ["setupSQL, a move that is not seen", { setupSQL: "ATTACH 'b.db'" }],
      ],
   },
   {
      title: "MotherDuck",
      type: "motherduck",
      own: { database: "d1", accessToken: "t1" },
      clears: [
         ["the database", { database: "d2" }],
         ["the session limit", {}, { sessionLimit: 3 }],
         ["the configEtag", {}, { configEtag: "2" }],
      ],
      keeps: [
         [
            "the token, a move that is not seen where it is another organization's",
            { accessToken: "t2" },
         ],
      ],
   },
   {
      title: "DuckLake",
      type: "ducklake",
      own: { ...catalog({}), ...bucket("gs://b1") },
      clears: [
         ["the catalog's database", catalog({ databaseName: "d2" })],
         ["the catalog's host alone", catalog({ host: "h2" })],
         ["the catalog's port alone", catalog({ port: 6432 })],
         ["the bucket", bucket("gs://b2")],
      ],
      keeps: [
         [
            "the catalog's password and the bucket's key",
            { ...catalog({ password: "p2" }), ...bucket("gs://b1", "s2") },
         ],
      ],
   },
   {
      title: "a Publisher",
      type: "publisher",
      own: { connectionUri: "https://a.example/x", accessToken: "t1" },
      clears: [["the address", { connectionUri: "https://b.example/x" }]],
      keeps: [["the token", { accessToken: "t2" }]],
   },
];

const connection = (type: string, own: object, beside: object = {}) =>
   ({
      name: "warehouse",
      type,
      [`${type}Connection`]: own,
      ...beside,
   }) as ApiConnection;

describe("an update that leaves targetTag out", () => {
   for (const { title, type, own, clears, keeps } of CONNECTORS) {
      const stored = { ...connection(type, own), targetTag: "db-a" };
      const after = ([, edit, beside]: Edit) =>
         mergeConnectionUpdate(
            stored,
            connection(type, { ...own, ...edit }, beside),
         ).targetTag;

      it(`on ${title} clears the tag where it names another database`, () => {
         expect(clears.map((edit) => [edit[0], after(edit)])).toEqual(
            clears.map(([what]) => [what, undefined]),
         );
      });

      it(`on ${title} keeps the tag otherwise`, () => {
         expect(keeps.map((edit) => [edit[0], after(edit)])).toEqual(
            keeps.map(([what]) => [what, "db-a"]),
         );
      });
   }

   it("keeps it over a first password, where no target can be read", () => {
      // A read then names the password among the withheldFields, which are no setting.
      const { password: _, ...open } = { ...PG, databaseName: undefined };
      const stored = { ...connection("postgres", open), targetTag: "db-a" };
      const patch = connection("postgres", { ...open, password: "p1" });
      expect(mergeConnectionUpdate(stored, patch).targetTag).toBe("db-a");
   });

   it("clears it where the type is another", () => {
      const stored = { ...connection("postgres", PG), targetTag: "db-a" };
      const patch = connection("mysql", { host: "h1", database: "d1" });
      expect(mergeConnectionUpdate(stored, patch).targetTag).toBeUndefined();
   });
});

it("an update that sends targetTag sets it, whatever else it changes", () => {
   const stored = { ...connection("postgres", PG), targetTag: "db-a" };
   for (const own of [PG, { ...PG, host: "h2" }]) {
      for (const targetTag of ["db-a", "db-b", ""]) {
         const patch = connection("postgres", own, { targetTag });
         expect(mergeConnectionUpdate(stored, patch).targetTag).toBe(targetTag);
      }
   }
});

describe("both ways to update a connection do so", () => {
   let envPath: string;
   let environment: Environment;

   beforeEach(() => {
      envPath = fs.mkdtempSync(path.join(os.tmpdir(), "target-tag-update-"));
      const config = buildEnvironmentMalloyConfig(
         [{ ...connection("postgres", PG), targetTag: "db-a" }],
         envPath,
      );
      environment = new Environment(
         "analytics",
         envPath,
         config,
         config.apiConnections,
         [],
      );
      spyOn(environment, "catalogId").mockReturnValue("env-1");
   });
   afterEach(async () => {
      await environment.closeAllConnections().catch(() => undefined);
      fs.rmSync(envPath, { recursive: true, force: true });
   });

   const tag = () => environment.listApiConnections()[0].targetTag;
   const rotated = connection("postgres", { ...PG, password: "p2" });
   const moved = connection("postgres", { ...PG, databaseName: "d2" });

   it("PATCH of the environment's list", async () => {
      await environment.update({ name: "analytics", connections: [rotated] });
      expect(tag()).toBe("db-a");
      await environment.update({ name: "analytics", connections: [moved] });
      expect(tag()).toBeUndefined();
   });

   it("PATCH of one connection, in its row too", async () => {
      let row = environment.listApiConnections()[0];
      const repository = {
         getConnectionByName: async () => ({
            id: "conn-1",
            environmentId: "env-1",
            name: "warehouse",
            config: row,
         }),
         updateConnection: async (
            _id: string,
            { config }: { config: ApiConnection },
         ) => {
            row = config;
         },
      } as unknown as ResourceRepository;
      const service = new ConnectionService(
         fakeOf<ConnectionAdmin>({
            finishedInitialization: Promise.resolve(),
            publisherConfigIsFrozen: false,
            getEnvironment: async () => environment,
            storageManager: {
               getRepository: () => repository,
               getCatalogDriver: () => ({ isUniqueViolation: () => false }),
            },
         }),
      );
      await service.updateConnection("analytics", "warehouse", rotated);
      expect([row.targetTag, tag()]).toEqual(["db-a", "db-a"]);
      await service.updateConnection("analytics", "warehouse", moved);
      expect([row.targetTag, tag()]).toEqual([undefined, undefined]);
   });
});
