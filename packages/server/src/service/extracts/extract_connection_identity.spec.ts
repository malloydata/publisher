// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import { connectionIdentityOf } from "./extract_connection_identity";
import { extractPhysicalName } from "../address/extract_name";

type ApiConnection = components["schemas"]["Connection"];

/** The identity of `config`; throws when it has none. */
function extractConnectionIdentity(
   name: string,
   config: ApiConnection | undefined,
): string {
   const found = connectionIdentityOf(name, config);
   if (!("identity" in found)) {
      throw new Error(`${name} has no identity: ${JSON.stringify(found)}`);
   }
   return found.identity;
}

/** A value no identity may carry: every credential in these configs is one. */
const SECRET = "S3CRET-sentinel";

const name = (config: ApiConnection) =>
   extractPhysicalName({
      environmentName: "e",
      packageName: "p",
      declaration: {
         connection: "credible",
         target: "orders",
         queryText: "q is origin . table ( 't' ) -> { select: * }",
         ancestors: [],
         readsConnections: ["origin"],
      },
      connectionIdentities: {
         origin: extractConnectionIdentity("origin", config),
      },
   });

/** Each type, with every credential its config takes set to a secret. */
const CONFIGS: Record<string, ApiConnection> = {
   postgres: {
      name: "origin",
      type: "postgres",
      postgresConnection: {
         host: "db.internal",
         port: 5432,
         databaseName: "sales",
         userName: `user-${SECRET}`,
         password: SECRET,
      },
   },
   postgresString: {
      name: "origin",
      type: "postgres",
      postgresConnection: {
         connectionString: `postgres://user-${SECRET}:${SECRET}@db.internal:5433/sales?sslpassword=${SECRET}`,
      },
   },
   bigquery: {
      name: "origin",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "proj",
         location: "US",
         billingProjectId: `bill-${SECRET}`,
         serviceAccountKeyJson: `{"private_key":"${SECRET}"}`,
         impersonateServiceAccount: `sa-${SECRET}@x.iam`,
      },
   },
   snowflake: {
      name: "origin",
      type: "snowflake",
      snowflakeConnection: {
         account: "acme-xy",
         database: "SALES",
         schema: "PUBLIC",
         warehouse: `wh-${SECRET}`,
         role: `role-${SECRET}`,
         username: `user-${SECRET}`,
         password: SECRET,
         privateKey: `-----BEGIN ${SECRET}-----`,
         privateKeyPass: SECRET,
      },
   },
   trino: {
      name: "origin",
      type: "trino",
      trinoConnection: {
         server: "trino.internal",
         port: 8080,
         catalog: "hive",
         schema: "sales",
         user: `user-${SECRET}`,
         password: SECRET,
         peakaKey: SECRET,
      },
   },
   mysql: {
      name: "origin",
      type: "mysql",
      mysqlConnection: {
         host: "mysql.internal",
         port: 3306,
         database: "sales",
         user: `user-${SECRET}`,
         password: SECRET,
      },
   },
   databricks: {
      name: "origin",
      type: "databricks",
      databricksConnection: {
         host: "dbx.cloud",
         path: `/sql/${SECRET}`,
         token: SECRET,
         oauthClientId: `client-${SECRET}`,
         oauthClientSecret: SECRET,
         defaultCatalog: "main",
         defaultSchema: "sales",
      },
   },
   sqlserver: {
      name: "origin",
      type: "sqlserver",
      sqlserverConnection: {
         server: "mssql.internal",
         port: 1433,
         database: "sales",
         user: `user-${SECRET}`,
         password: SECRET,
         clientId: `client-${SECRET}`,
         clientSecret: SECRET,
         tenantId: `tenant-${SECRET}`,
      },
   },
   duckdb: {
      name: "origin",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "pg",
               type: "postgres",
               postgresConnection: {
                  host: "db.internal",
                  databaseName: "sales",
                  userName: `user-${SECRET}`,
                  password: SECRET,
               },
            },
         ],
      },
   },
} as never;

/** `config` with every occurrence of the secret replaced: a rotation. */
const rotated = (config: ApiConnection): ApiConnection =>
   JSON.parse(JSON.stringify(config).replaceAll(SECRET, "R0TATED-value"));

describe("an extract's connection identity", () => {
   for (const [label, config] of Object.entries(CONFIGS)) {
      it(`${label}: holds no credential, user, role or compute setting`, () => {
         expect(extractConnectionIdentity("origin", config)).not.toContain(
            SECRET,
         );
      });

      it(`${label}: rotating every credential keeps the extract's table`, () => {
         expect(name(rotated(config))).toBe(name(config));
      });
   }

   it("is renamed when the connection points at other data", () => {
      const pg = CONFIGS.postgres;
      const moved = (change: Record<string, unknown>) =>
         name({
            ...pg,
            postgresConnection: { ...pg.postgresConnection, ...change },
         } as ApiConnection);
      expect(moved({ host: "db2.internal" })).not.toBe(name(pg));
      expect(moved({ databaseName: "sales2" })).not.toBe(name(pg));
      expect(moved({ port: 5440 })).not.toBe(name(pg));
      const viaString = (s: string) =>
         name({
            name: "origin",
            type: "postgres",
            postgresConnection: { connectionString: s },
         } as ApiConnection);
      expect(viaString("postgres://u:p@db.internal:5433/other")).not.toBe(
         viaString("postgres://u:p@db.internal:5433/sales"),
      );
      expect(viaString("postgres://u:p@db.internal:5433/sales")).toBe(
         name(CONFIGS.postgresString),
      );
      const sf = CONFIGS.snowflake;
      expect(
         name({
            ...sf,
            snowflakeConnection: { ...sf.snowflakeConnection, database: "X" },
         } as ApiConnection),
      ).not.toBe(name(sf));
      const bq = CONFIGS.bigquery;
      expect(
         name({
            ...bq,
            bigqueryConnection: {
               ...bq.bigqueryConnection,
               defaultProjectId: "other",
            },
         } as ApiConnection),
      ).not.toBe(name(bq));
   });

   it("ignores the host's stamped fingerprint, which covers the whole connection set", () => {
      const stamped = (fingerprint: string) =>
         name({ ...CONFIGS.postgres, fingerprint } as ApiConnection);
      expect(stamped("fp-1")).toBe(stamped("fp-2"));
      expect(stamped("fp-1")).toBe(name(CONFIGS.postgres));
   });

   it("ignores a host's targetTag, on a type with no identity of its own too", () => {
      const unknown = { name: "x", type: "newdb" } as unknown as ApiConnection;
      for (const config of [CONFIGS.postgres, unknown]) {
         expect(name({ ...config, targetTag: "db-b" })).toBe(name(config));
      }
   });

   it("keeps the name when the principal changes: user, role, service account", () => {
      const sf = CONFIGS.snowflake;
      expect(
         name({
            ...sf,
            snowflakeConnection: {
               ...sf.snowflakeConnection,
               username: "other_user",
               role: "OTHER_ROLE",
               warehouse: "OTHER_WH",
            },
         } as ApiConnection),
      ).toBe(name(sf));
      const bq = CONFIGS.bigquery;
      expect(
         name({
            ...bq,
            bigqueryConnection: {
               ...bq.bigqueryConnection,
               impersonateServiceAccount: "other@x.iam",
               billingProjectId: "other-billing",
               location: "EU",
            },
         } as ApiConnection),
      ).toBe(name(bq));
      const pg = CONFIGS.postgres;
      expect(
         name({
            ...pg,
            postgresConnection: { ...pg.postgresConnection, userName: "u2" },
         } as ApiConnection),
      ).toBe(name(pg));
   });

   it("reads BigQuery's data project from its key when no default project is set", () => {
      const fromKey = (project: string) =>
         name({
            name: "origin",
            type: "bigquery",
            bigqueryConnection: {
               serviceAccountKeyJson: JSON.stringify({
                  project_id: project,
                  private_key: SECRET,
               }),
            },
         } as ApiConnection);
      expect(fromKey("a")).not.toBe(fromKey("b"));
   });

   it("drops an Azure attachment's SAS, and reads its host, container and path", () => {
      const azure = (url: string) =>
         extractConnectionIdentity("origin", {
            name: "origin",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "lake",
                     type: "azure",
                     azureConnection: { sasUrl: url },
                  },
               ],
            },
         } as ApiConnection);
      const base = "https://acct.blob.core.windows.net";
      const one = azure(`${base}/c/data.duckdb?sig=${SECRET}`);
      expect(one).not.toContain(SECRET);
      expect(one).toBe(azure(`${base}/c/data.duckdb?sig=other`));
      expect(one).not.toBe(azure(`${base}/c2/data.duckdb?sig=x`));
   });

   it("names a DuckLake origin by its data path, metadata schema and catalog database", () => {
      const lake = (metadataSchema: string, password: string) =>
         name({
            name: "origin",
            type: "ducklake",
            ducklakeConnection: {
               storage: { bucketUrl: "s3://b/lake/" },
               catalog: {
                  metadataSchema,
                  postgresConnection: {
                     host: "cat",
                     databaseName: "lake",
                     password,
                  },
               },
            },
         } as ApiConnection);
      expect(lake("m", SECRET)).toBe(lake("m", "rotated"));
      expect(lake("m", SECRET)).not.toBe(lake("m2", SECRET));
   });

   it("hashes an unknown type's whole configuration, with no secret field", () => {
      const unknown = (password: string) =>
         extractConnectionIdentity("origin", {
            name: "origin",
            type: "newdb",
            postgresConnection: { host: "h", password },
            configEtag: password,
         } as never);
      expect(unknown(SECRET)).not.toContain(SECRET);
      expect(unknown(SECRET)).toBe(unknown("rotated"));
   });

   it("keeps the name when another connection of the environment is edited", () => {
      const withOther = (other: string) =>
         extractPhysicalName({
            environmentName: "e",
            packageName: "p",
            declaration: {
               connection: "credible",
               target: "orders",
               queryText: "q",
               ancestors: [],
               readsConnections: ["origin"],
            },
            connectionIdentities: {
               origin: extractConnectionIdentity("origin", CONFIGS.postgres),
               other,
            },
         });
      expect(withOther("a")).toBe(withOther("b"));
   });

   it("reads a SQL Server connection with no port as the port its driver dials, and an instance in place of a port", () => {
      const ss = CONFIGS.sqlserver;
      const at = (change: Record<string, unknown>) =>
         name({
            ...ss,
            sqlserverConnection: { ...ss.sqlserverConnection, ...change },
         } as ApiConnection);
      expect(at({ port: undefined })).toBe(name(ss));
      // `host,port`, as the driver reads it: its port when none is set.
      const server = ss.sqlserverConnection!.server;
      expect(at({ server: `${server},1444`, port: undefined })).toBe(
         at({ port: 1444 }),
      );
      expect(at({ server: `${server},1444`, port: undefined })).not.toBe(
         at({ server: `${server},1444`, port: 1433 }),
      );
      expect(at({ server: `${server},1444`, port: 1433 })).toBe(name(ss));
      expect(at({ server: `${server},1433`, port: undefined })).toBe(name(ss));
      expect(at({ port: 1434 })).not.toBe(name(ss));
      expect(at({ instanceName: "SQLEXPRESS" })).not.toBe(name(ss));
      expect(at({ database: "other" })).not.toBe(name(ss));
   });

   it("reads a libpq keyword string's host, port and database, never its password", () => {
      const identity = extractConnectionIdentity("origin", {
         name: "origin",
         type: "postgres",
         postgresConnection: {
            connectionString: `host=db.internal port=5433 dbname=sales user=u password=${SECRET}`,
         },
      } as ApiConnection);
      expect(identity).not.toContain(SECRET);
      expect(identity).toContain("db.internal");
      expect(identity).toContain("sales");
   });

   it("refuses an identity that would not tell datasets apart, naming what to set", () => {
      const missing = (config: unknown) => {
         const found = connectionIdentityOf("origin", config as ApiConnection);
         return "missing" in found ? found.missing : undefined;
      };
      // Application default credentials: no project of the connection's own.
      expect(
         missing({ name: "origin", type: "bigquery", bigqueryConnection: {} }),
      ).toContain("defaultProjectId");
      // A key alone names its project: not refused.
      expect(
         missing({
            name: "origin",
            type: "bigquery",
            bigqueryConnection: {
               serviceAccountKeyJson: JSON.stringify({ project_id: "p" }),
            },
         }),
      ).toBeUndefined();
      // MotherDuck is no origin yet: no field says which organization.
      const motherduck = connectionIdentityOf("origin", {
         name: "origin",
         type: "motherduck",
         motherduckConnection: { database: "sales", accessToken: SECRET },
      } as ApiConnection);
      expect(motherduck).toEqual({
         unsupported:
            "MotherDuck cannot be an extract origin yet: Publisher cannot tell which organization its token reaches, and an extract's table name hashes the dataset it reads",
      });
      expect(JSON.stringify(motherduck)).not.toContain(SECRET);
      expect(
         missing({
            name: "origin",
            type: "ducklake",
            ducklakeConnection: {
               catalog: { duckdbConnection: {} },
               storage: { bucketUrl: "s3://b/" },
            },
         }),
      ).toEqual(["catalog.postgresConnection"]);
      expect(
         missing({
            name: "origin",
            type: "postgres",
            postgresConnection: { host: "h" },
         }),
      ).toEqual(["databaseName"]);
      expect(
         missing({
            name: "origin",
            type: "snowflake",
            snowflakeConnection: { account: "a" },
         }),
      ).toEqual(["database"]);
   });

   it("gives a Databricks connection with any setupSQL no identity", () => {
      const dbx = (setupSQL: string) =>
         connectionIdentityOf("origin", {
            name: "origin",
            type: "databricks",
            databricksConnection: {
               host: "adb-1.azuredatabricks.net",
               path: "/sql/1.0/warehouses/w",
               defaultCatalog: "main",
               defaultSchema: "sales",
               setupSQL,
            },
         } as ApiConnection);
      // A USE SCHEMA there moves an unqualified `.sql()` name to another
      // table, with no change to the fields the identity reads.
      for (const setupSQL of ["USE SCHEMA archive", "SET ansi_mode = true"]) {
         expect(dbx(setupSQL), setupSQL).toMatchObject({
            unread: expect.stringContaining(
               "an extract cannot read a Databricks connection that has setupSQL",
            ),
         });
      }
      expect(dbx(" \n")).toEqual(dbx(""));
      expect(dbx("")).toHaveProperty("identity");
   });

   it("gives a DuckDB connection with any setupSQL no identity, saying to remove it", () => {
      const duck = (setupSQL: string) =>
         connectionIdentityOf("origin", {
            name: "origin",
            type: "duckdb",
            duckdbConnection: { setupSQL },
         } as ApiConnection);
      const unread = {
         unread:
            "whose setupSQL is not read for an extract's identity yet: an extract cannot read a DuckDB connection that has setupSQL, even setupSQL kept only as filler; read the data through the package's built-in duckdb connection, or attach it with attachedDatabases, or extract from another connection",
      };
      for (const setupSQL of [
         `CREATE SECRET s (TYPE s3, KEY_ID '${SECRET}'); ATTACH 's3://bucket/a.duckdb' AS lake; USE lake`,
         "ATTACH 'x.duckdb' AS one",
         "SET threads=4",
         `SET s3_secret_access_key='${SECRET}'`,
         "SELECT 1",
         "-- only a comment",
         "/* a block comment */",
      ]) {
         expect(duck(setupSQL), setupSQL).toEqual(unread);
      }
      // Blank text is no setupSQL: the address is the one it has without.
      expect(duck(" \n\t")).toEqual(duck(""));
      // A setupSQL that is not text is not run as SQL: it is no setupSQL here.
      for (const setupSQL of [1, ["ATTACH 'x.duckdb'"], { sql: "x" }]) {
         expect(duck(setupSQL as never)).toEqual(duck(""));
      }
   });

   it("keeps a DuckDB connection's address without setupSQL", () => {
      const duck = (duckdbConnection: object) =>
         connectionIdentityOf("origin", {
            name: "origin",
            type: "duckdb",
            duckdbConnection,
         } as ApiConnection);
      expect(duck({})).toEqual({
         identity: '["duckdb",{"name":"origin","attached":[],"setup":[]}]',
      });
      expect(duck({ setupSQL: "" })).toEqual(duck({}));
      expect(
         duck({
            attachedDatabases: [
               {
                  name: "lake",
                  type: "azure",
                  azureConnection: {
                     sasUrl: `https://acct.blob.core.windows.net/c/d.duckdb?sig=${SECRET}`,
                  },
               },
            ],
         }),
      ).toEqual({
         identity:
            '["duckdb",{"name":"origin","attached":[{"name":"lake","type":"azure","azure":"https://acct.blob.core.windows.net/c/d.duckdb"}],"setup":[]}]',
      });
      expect(name(CONFIGS.duckdb)).toBe("orders__xb30fa0104d2dd22a");
   });

   it("names a publisher proxy's remote: its base URL, environment and connection, never a credential", () => {
      const identity = (connectionUri: string, token = SECRET) =>
         connectionIdentityOf("origin", {
            name: "origin",
            type: "publisher",
            publisherConnection: { connectionUri, accessToken: token },
         } as ApiConnection);
      const uri = (token: string) =>
         `https://user:${token}@Pub.Example.com/api/v0/environments/sales/connections/wh?access_token=${token}`;
      const found = identity(uri(SECRET));
      expect(JSON.stringify(found)).not.toContain(SECRET);
      expect(found).toEqual(identity(uri("rotated"), "rotated"));
      expect(JSON.parse((found as { identity: string }).identity)).toEqual([
         "publisher",
         {
            base: "https://pub.example.com/api/v0",
            environment: "sales",
            connection: "wh",
         },
      ]);
      // Another remote environment or connection is another dataset.
      expect(
         identity(
            "https://pub.example.com/api/v0/environments/ops/connections/wh",
         ),
      ).not.toEqual(found);
      // A URI that names no remote connection names no dataset.
      expect(identity("https://pub.example.com/api/v0/projects/p")).toEqual({
         missing: [
            "connectionUri (…/environments/<environment>/connections/<connection>)",
         ],
      });
   });

   it("never reads BigQuery's project from anywhere but defaultProjectId or the key", () => {
      // A client's own projectId (which can be a placeholder) is not config.
      const found = connectionIdentityOf("origin", {
         name: "origin",
         type: "bigquery",
         bigqueryConnection: {},
         projectId: "{{projectId}}",
      } as never);
      expect(found).toEqual({ missing: ["defaultProjectId"] });
   });

   it("names a Trino origin by its coordinator's host and port and its catalog, never its scheme or userinfo", () => {
      const trino = (t: Record<string, unknown>) =>
         name({
            name: "origin",
            type: "trino",
            trinoConnection: { catalog: "hive", schema: "sales", ...t },
         } as ApiConnection);
      const base = trino({ server: "http://trino-a.internal:8080" });
      // Two clusters with the same catalog name are two datasets.
      expect(trino({ server: "http://trino-b.internal:8080" })).not.toBe(base);
      expect(trino({ server: "http://trino-a.internal:8081" })).not.toBe(base);
      expect(
         trino({ server: "http://trino-a.internal:8080", catalog: "iceberg" }),
      ).not.toBe(base);
      // A gateway routing to clusters by path prefix: one cluster per path.
      const gatewayA = trino({ server: "https://gw.internal/clusterA" });
      expect(gatewayA).not.toBe(
         trino({ server: "https://gw.internal/clusterB" }),
      );
      expect(gatewayA).not.toBe(trino({ server: "https://gw.internal" }));
      expect(trino({ server: "https://gw.internal/clusterA/" })).toBe(gatewayA);
      // A port set apart names the same route as one in the URL.
      expect(
         trino({ server: "https://gw.internal/clusterA", port: 8443 }),
      ).toBe(trino({ server: "https://gw.internal:8443/clusterA" }));
      // Trailing slashes are read as the session reads them: one route.
      expect(trino({ server: "https://gw.internal/clusterA//" })).toBe(
         gatewayA,
      );
      // One cluster, however its URL is spelled.
      expect(trino({ server: "http://trino-a.internal", port: 8080 })).toBe(
         base,
      );
      expect(
         trino({ server: "https://TRINO-A.internal:8080/", port: 8080 }),
      ).toBe(base);
      expect(
         trino({ server: `https://u:${SECRET}@trino-a.internal:8080?x=1` }),
      ).toBe(base);
      expect(
         extractConnectionIdentity("origin", {
            name: "origin",
            type: "trino",
            trinoConnection: {
               server: `https://u:${SECRET}@trino-a.internal`,
               catalog: "hive",
            },
         } as ApiConnection),
      ).toBe(
         '["trino",{"server":"trino-a.internal","port":"443","catalog":"hive"}]',
      );
   });
});

describe("Snowflake dataset identity", () => {
   const sf = (snowflakeConnection: Record<string, unknown>) =>
      name({
         name: "origin",
         type: "snowflake",
         snowflakeConnection: {
            username: "u",
            password: SECRET,
            warehouse: "WH",
            ...snowflakeConnection,
         },
      } as ApiConnection);

   it("is the account, database and schema as Snowflake resolves them", () => {
      const base = sf({
         account: "acme-xy",
         database: "SALES",
         schema: "PUBLIC",
      });
      // A bare name is case-insensitive; the account may be a host name.
      expect(
         sf({
            account: "https://ACME-XY.snowflakecomputing.com/",
            database: "sales",
            schema: "public",
         }),
      ).toBe(base);
      expect(
         sf({
            account: "acme-xy.privatelink",
            database: "Sales",
            schema: "Public",
         }),
      ).toBe(base);
      // A quoted name is exact.
      expect(
         sf({ account: "acme-xy", database: '"sales"', schema: "PUBLIC" }),
      ).not.toBe(base);
      expect(
         sf({ account: "acme-xy", database: '"SALES"', schema: "PUBLIC" }),
      ).toBe(base);
      // Another account, database or schema is another dataset.
      expect(
         sf({ account: "acme-zz", database: "SALES", schema: "PUBLIC" }),
      ).not.toBe(base);
      expect(
         sf({ account: "acme-xy", database: "SALES", schema: "RAW" }),
      ).not.toBe(base);
      expect(sf({ account: "acme-xy", database: "SALES" })).not.toBe(base);
   });

   it("keeps no userinfo from an account written as a URL", () => {
      for (const account of [
         `https://u:${SECRET}@ACME-XY.snowflakecomputing.com`,
         `https://u:${SECRET}@acme-xy.snowflakecomputing.com/console?x=${SECRET}`,
         `u:${SECRET}@acme-xy`,
      ]) {
         const identity = extractConnectionIdentity("origin", {
            name: "origin",
            type: "snowflake",
            snowflakeConnection: { account, database: "SALES" },
         } as ApiConnection);
         expect(identity).not.toContain(SECRET);
         expect(identity).toBe(
            JSON.stringify([
               "snowflake",
               { account: "acme-xy", database: "SALES" },
            ]),
         );
      }
   });

   it("keeps a setting that is not one identifier apart from any name, a quoted one spelled like it included", () => {
      const raw = sf({ account: "acme-xy", database: "my-db" });
      expect(raw).not.toBe(sf({ account: "acme-xy", database: '"raw:my-db"' }));
      expect(raw).not.toBe(sf({ account: "acme-xy", database: '"my-db"' }));
      expect(raw).toBe(sf({ account: "acme-xy", database: " my-db " }));
   });

   it("never holds the principal, the warehouse or a credential", () => {
      const identity = extractConnectionIdentity("origin", {
         name: "origin",
         type: "snowflake",
         snowflakeConnection: {
            account: "acme-xy",
            database: "SALES",
            username: `user-${SECRET}`,
            role: `role-${SECRET}`,
            warehouse: `wh-${SECRET}`,
            privateKey: SECRET,
         },
      } as ApiConnection);
      expect(identity).not.toContain(SECRET);
      expect(identity).toBe(
         JSON.stringify([
            "snowflake",
            { account: "acme-xy", database: "SALES" },
         ]),
      );
   });

   it("still needs an account and a database: an unqualified .sql() name would resolve in the user's default", () => {
      expect(
         connectionIdentityOf("origin", {
            name: "origin",
            type: "snowflake",
            snowflakeConnection: { account: " ", database: "  " },
         } as ApiConnection),
      ).toEqual({ missing: ["account", "database"] });
   });
});
