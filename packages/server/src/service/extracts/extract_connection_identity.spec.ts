// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { components } from "../../api";
import {
   MOTHERDUCK_UNSUPPORTED,
   connectionIdentityOf,
   extractConnectionIdentity,
   setupSqlDatasets,
} from "./extract_connection_identity";
import { extractPhysicalName } from "./extract_name";

type ApiConnection = components["schemas"]["Connection"];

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
         setupSQL: `CREATE SECRET s (KEY_ID '${SECRET}')`,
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
      duckdbConnection: { setupSQL: `CREATE SECRET (KEY_ID '${SECRET}')` },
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

   it("tells DuckDB connections apart by what their setupSQL attaches and uses, never its secrets", () => {
      const duck = (setupSQL: string) =>
         extractConnectionIdentity("origin", {
            name: "origin",
            type: "duckdb",
            duckdbConnection: { setupSQL },
         } as ApiConnection);
      const a = duck(
         `CREATE SECRET s (TYPE s3, KEY_ID '${SECRET}', SECRET '${SECRET}'); ATTACH 's3://bucket/a.duckdb' AS lake; USE lake`,
      );
      const b = duck(
         "CREATE SECRET s (TYPE s3, KEY_ID 'k2', SECRET 's2'); ATTACH 's3://bucket/b.duckdb' AS lake; USE lake",
      );
      expect(a).not.toContain(SECRET);
      expect(a).not.toBe(b);
      expect(duck("ATTACH '/d/x.duckdb' AS one; USE one")).not.toBe(
         duck("ATTACH '/d/x.duckdb' AS one"),
      );
      expect(
         setupSqlDatasets(
            `ATTACH 'postgres://u:${SECRET}@h:5432/db?sslmode=require' AS pg (TYPE postgres)`,
         ),
      ).toEqual({
         datasets: ["attach host=h port=5432 dbname=db as pg (type postgres)"],
         unread: [],
      });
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

   it("names a local path relative to the environment's root, so every replica names it alike", () => {
      const duck = (root: string) =>
         extractConnectionIdentity(
            "origin",
            {
               name: "origin",
               type: "duckdb",
               duckdbConnection: {
                  setupSQL: `ATTACH '${root}/data/x.duckdb' AS x`,
               },
            } as ApiConnection,
            root,
         );
      expect(duck("/srv/a/env")).toBe(duck("/opt/b/env"));
      expect(duck("/srv/a/env")).toContain("<root>/data/x.duckdb");
   });

   it("reads past only settings that cannot change what a name reads; any other leaves no identity", () => {
      const duck = (setupSQL: string) =>
         connectionIdentityOf("origin", {
            name: "origin",
            type: "duckdb",
            duckdbConnection: { setupSQL },
         } as ApiConnection);
      expect("identity" in duck("SET threads=4; SET memory_limit='1GB'")).toBe(
         true,
      );
      const searched = duck(
         `SET file_search_path='/x'; SET s3_secret_access_key='${SECRET}'`,
      );
      expect(searched).toEqual({
         unread: [
            "setupSQL without SET file_search_path",
            "setupSQL without SET s3_secret_access_key",
         ],
      });
      expect(JSON.stringify(searched)).not.toContain(SECRET);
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
});

/** More fixtures, one per connection kind the table above does not cover. */
const MORE_CONFIGS: Record<string, ApiConnection | undefined> = {
   unconfigured: undefined,
   ducklake: {
      name: "origin",
      type: "ducklake",
      ducklakeConnection: {
         storage: { bucketUrl: "s3://b/lake/" },
         catalog: {
            metadataSchema: "m",
            postgresConnection: { host: "cat", databaseName: "lake" },
         },
      },
   },
   publisher: {
      name: "origin",
      type: "publisher",
      publisherConnection: {
         connectionUri:
            "https://pub.example.com/api/v0/environments/sales/connections/wh",
      },
   },
   unknownType: {
      name: "origin",
      type: "newdb",
      postgresConnection: { host: "h" },
   },
   duckdbAttached: {
      name: "origin",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "pg",
               type: "postgres",
               postgresConnection: { host: "db.internal", databaseName: "s" },
            },
            {
               name: "lake",
               type: "azure",
               azureConnection: {
                  sasUrl: "https://acct.blob.core.windows.net/c/x.duckdb",
               },
            },
         ],
      },
   },
} as never;

/**
 * A DuckDB connection's `setupSQL`, what it reads as datasets, and the
 * extract's address over it. A `;` or an `ATTACH` inside a block comment, an
 * `E'…'` string or a `$tag$` string is not a statement, and a line comment
 * ends at `\r` as at `\n`, as DuckDB reads them.
 */
const SETUP_CASES: {
   setupSQL: string;
   datasets: string[];
   unread?: string[];
   /** Absent when a setting leaves the connection with no identity. */
   address?: string;
}[] = [
   {
      setupSQL: "ATTACH '/d/a.duckdb' AS a; USE a",
      datasets: ["attach /d/a.duckdb as a", "use a"],
      address: "orders__xd7241c1d86ceca7b",
   },
   {
      setupSQL: "-- note; ATTACH '/d/x.duckdb' AS x\nATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
   {
      setupSQL: "ATTACH '/d/a;b.duckdb' AS a",
      datasets: ["attach /d/a;b.duckdb as a"],
      address: "orders__x718db6a804acca1c",
   },
   {
      setupSQL: 'ATTACH "/d/a.duckdb" AS "A"',
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
   {
      setupSQL: "ATTACH '/d/it''s.duckdb' AS a",
      datasets: ["attach /d/it's.duckdb as a"],
      address: "orders__x33fe6203a100b4c7",
   },
   {
      setupSQL: "SET threads=4; ATTACH '/d/a.duckdb' AS a;; USE a;",
      datasets: ["attach /d/a.duckdb as a", "use a"],
      address: "orders__xd7241c1d86ceca7b",
   },
   {
      setupSQL: "SET file_search_path='/x'; ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      unread: ["setupSQL without SET file_search_path"],
   },
   {
      setupSQL:
         "/* setup; ATTACH '/d/x.duckdb' AS x */ ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
   {
      setupSQL: "/* lake */ ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
   {
      setupSQL: "ATTACH '/d/a.duckdb' /* the lake */ AS a",
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
   {
      setupSQL:
         "CREATE MACRO m() AS E'it\\'s; ATTACH ''/d/x.duckdb'' AS x'; ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      unread: ["setupSQL runs CREATE, which an extract's identity cannot read"],
   },
   {
      setupSQL:
         "CREATE MACRO m() AS $$x; ATTACH '/d/x.duckdb' AS x$$; ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      unread: ["setupSQL runs CREATE, which an extract's identity cannot read"],
   },
   {
      setupSQL:
         "CREATE MACRO m() AS $body$x; SET file_search_path='/x'$body$; ATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      unread: ["setupSQL runs CREATE, which an extract's identity cannot read"],
   },
   {
      setupSQL: "-- c\rATTACH '/d/a.duckdb' AS a",
      datasets: ["attach /d/a.duckdb as a"],
      address: "orders__x1aed2eb27341d8cf",
   },
];

describe("pinned extract addresses", () => {
   const duck = (setupSQL: string) => {
      const found = connectionIdentityOf("origin", {
         name: "origin",
         type: "duckdb",
         duckdbConnection: { setupSQL },
      } as ApiConnection);
      return "identity" in found
         ? {
              address: name({
                 name: "origin",
                 type: "duckdb",
                 duckdbConnection: { setupSQL },
              } as ApiConnection),
           }
         : found;
   };
   const ADDRESSES: Record<string, string> = {
      postgres: "orders__x2490d7e162336638",
      postgresString: "orders__xfdc5ace253421e4a",
      bigquery: "orders__xbb1af58e49e93a52",
      snowflake: "orders__x5b55cebc688eb8d0",
      trino: "orders__x4204c493569efd83",
      mysql: "orders__xd6e55d207e3c6a2e",
      databricks: "orders__x7d2dad5c25bda952",
      sqlserver: "orders__x7ad76293fd78b054",
      duckdb: "orders__xb8d22c8aa1815a3b",
      unconfigured: "orders__xa854edf108f7bc82",
      ducklake: "orders__xc78b0c8d90a7dfe4",
      publisher: "orders__x50fd542592fad2c2",
      unknownType: "orders__x41726314c0865091",
      duckdbAttached: "orders__x97ad40eef0d19a5d",
   };
   for (const [label, config] of Object.entries({
      ...CONFIGS,
      ...MORE_CONFIGS,
   })) {
      it(label, () => {
         expect(name(config as ApiConnection)).toBe(ADDRESSES[label]);
      });
   }

   for (const c of SETUP_CASES) {
      it(`duckdb setupSQL ${JSON.stringify(c.setupSQL)}`, () => {
         expect(setupSqlDatasets(c.setupSQL)).toEqual({
            datasets: c.datasets,
            unread: c.unread ?? [],
         });
         if (c.address === undefined) return;
         expect(
            name({
               name: "origin",
               type: "duckdb",
               duckdbConnection: { setupSQL: c.setupSQL },
            } as ApiConnection),
         ).toBe(c.address);
      });
   }

   it("reads past a comment or string to the statement, as DuckDB does", () => {
      const plain = duck("ATTACH '/d/a.duckdb' AS a");
      for (const setupSQL of [
         "/* lake */ ATTACH '/d/a.duckdb' AS a",
         "/* outer /* nested */ still */ ATTACH '/d/a.duckdb' AS a",
         "ATTACH '/d/a.duckdb' /* the lake */ AS a",
         "SET memory_limit=E'1\\'; ATTACH x'; ATTACH '/d/a.duckdb' AS a",
         "SET memory_limit=$q$1'; ATTACH x$q$; ATTACH '/d/a.duckdb' AS a",
         "SET threads=1;/* set */ATTACH '/d/a.duckdb' AS a",
         "-- set up the lake\nATTACH '/d/a.duckdb' AS a",
         "-- c\rATTACH '/d/a.duckdb' AS a",
         'ATTACH "/d/a.duckdb" AS "A"',
      ]) {
         expect(duck(setupSQL)).toEqual(plain);
      }
   });

   it("refuses setupSQL with a character DuckDB reads as whitespace in some places only", () => {
      for (const c of [
         "\u00a0",
         "\u200b",
         "\u3000",
         "\ufeff",
         "\u1680",
         "\u2028",
         "\u2029",
         "\0",
      ]) {
         expect(
            duck(`ATTACH '/d/a.duckdb' AS a; SELECT 1 AS x${c}y`),
         ).toHaveProperty("unread");
      }
   });

   it("reads an ATTACH's target past OR REPLACE, IF NOT EXISTS and DATABASE, and a quoted alias whole", () => {
      expect(
         setupSqlDatasets(
            "ATTACH OR REPLACE '/srv/a.db' AS x;\nATTACH DATABASE IF NOT EXISTS '/srv/b.db' AS \"my db\";\nUSE \"my db\"",
         ),
      ).toEqual({
         datasets: [
            "attach /srv/a.db as x",
            "attach /srv/b.db as my db",
            "use my db",
         ],
         unread: [],
      });
      expect(duck("ATTACH OR REPLACE '/srv/a.db' AS x")).not.toEqual(
         duck("ATTACH OR REPLACE '/srv/b.db' AS x"),
      );
   });

   it("refuses an ATTACH, USE, SET, RESET or PRAGMA it cannot read, by its own verb", () => {
      expect(
         setupSqlDatasets(
            [
               "ATTACH 'a' || '.db' AS x",
               "ATTACH getvariable('p') AS x",
               "USE (x)",
               "SET VARIABLE p = '/srv/a.db'",
               "RESET file_search_path",
               "PRAGMA enable_external_access",
               "PRAGMA threads=4",
            ].join(";\n"),
         ).unread,
      ).toEqual([
         "setupSQL runs ATTACH, which an extract's identity cannot read",
         "setupSQL runs ATTACH, which an extract's identity cannot read",
         "setupSQL runs USE, which an extract's identity cannot read",
         "setupSQL without SET variable",
         "setupSQL without RESET file_search_path",
         "setupSQL without PRAGMA enable_external_access",
      ]);
   });

   it("reads past INSTALL, LOAD and CREATE SECRET; a secret's contents never enter the address", () => {
      const s3 = (keyId: string, secret: string) =>
         [
            `CREATE OR REPLACE SECRET lake_s3 (TYPE s3, KEY_ID '${keyId}', SECRET '${secret}', SCOPE 's3://bucket')`,
            "INSTALL httpfs",
            "LOAD httpfs",
            "INSTALL ducklake FROM core",
            "FORCE INSTALL httpfs",
            "FORCE INSTALL httpfs FROM community",
            "CREATE TEMPORARY SECRET IF NOT EXISTS IN memory (TYPE http, BEARER_TOKEN 't')",
            "ATTACH 's3://bucket/lake.duckdb' AS lake (READ_ONLY)",
         ].join(";\n");
      expect(setupSqlDatasets(s3("AKIA1", SECRET))).toEqual({
         datasets: ["attach s3://bucket/lake.duckdb as lake"],
         unread: [],
      });
      expect(duck(s3("AKIA1", SECRET))).toEqual({
         address: "orders__xf0cca62e98f3593d",
      });
      expect(duck(s3("AKIA1", SECRET))).toEqual(duck(s3("AKIA2", "rotated")));
      expect(duck(s3("AKIA1", SECRET))).toEqual(
         duck("ATTACH 's3://bucket/lake.duckdb' AS lake (READ_ONLY)"),
      );
      expect(JSON.stringify(duck(s3("AKIA1", SECRET)))).not.toContain(SECRET);
   });

   it("refuses a secret with a parameter that can change which data a name reaches, naming it", () => {
      const endpoint = (port: number) =>
         `CREATE SECRET lake (TYPE s3, KEY_ID 'k', SECRET 's', ENDPOINT '127.0.0.1:${port}', URL_STYLE 'path', USE_SSL false);\nLOAD httpfs;\nATTACH 's3://bucket/lake.duckdb' AS lake (READ_ONLY)`;
      expect(duck(endpoint(9001))).toEqual({
         unread: [
            "setupSQL creates a secret with ENDPOINT, which can change which data a name reaches",
         ],
      });
      for (const parameter of [
         "REGION 'eu-west-1'",
         "ENDPOINT 'minio:9000'",
         "URL_STYLE 'path'",
         "USE_SSL false",
         "ACCOUNT_ID 'acct'",
         "ACCOUNT_NAME 'acct'",
         "CONNECTION_STRING 'AccountName=a'",
         "HOST 'db'",
         "PORT 5432",
         "DATABASE 'sales'",
         "HTTP_PROXY 'proxy:3128'",
         "EXTRA_HTTP_HEADERS MAP {'a': 'b'}",
      ]) {
         const key = parameter.split(" ")[0];
         expect(
            duck(`CREATE SECRET s (TYPE s3, KEY_ID 'k', ${parameter})`),
         ).toEqual({
            unread: [
               `setupSQL creates a secret with ${key}, which can change which data a name reaches`,
            ],
         });
      }
      expect(duck("CREATE PERSISTENT SECRET s (TYPE s3, KEY_ID 'k')")).toEqual({
         unread: [
            "setupSQL creates a secret kept outside the connection (PERSISTENT), which an extract's identity cannot read",
         ],
      });
      expect(duck("CREATE SECRET s IN local (TYPE s3, KEY_ID 'k')")).toEqual({
         unread: [
            "setupSQL creates a secret kept outside the connection (IN local), which an extract's identity cannot read",
         ],
      });
      expect(duck("CREATE SECRET s IN memory (TYPE s3, KEY_ID 'k')")).toEqual(
         duck("SET threads=4"),
      );
   });

   it("reads an ATTACH's type and data path into the address, and refuses any other option, a server it cannot name, and MotherDuck", () => {
      expect(
         setupSqlDatasets(
            [
               "ATTACH 'host=db.internal port=5433 dbname=sales user=u password=p' AS pg (TYPE postgres, READ_ONLY)",
               "ATTACH 'postgres:dbname=sales host=db.internal port=5432' AS pg2",
               "ATTACH 'host=my.internal port=3306 database=shop user=u passwd=p' AS my (TYPE mysql)",
               "ATTACH 'ducklake:/srv/lake.ducklake' AS lake (DATA_PATH 's3://bucket/data/')",
               "ATTACH 'ducklake:postgres:dbname=cat host=pg.internal port=5432' AS lake2 (DATA_PATH 's3://b/d/')",
            ].join(";\n"),
         ),
      ).toEqual({
         datasets: [
            "attach host=db.internal port=5433 dbname=sales as pg (type postgres)",
            "attach postgres:host=db.internal port=5432 dbname=sales as pg2",
            "attach host=my.internal port=3306 dbname=shop as my (type mysql)",
            "attach ducklake:/srv/lake.ducklake as lake (data_path s3://bucket/data/)",
            "attach ducklake:postgres:host=pg.internal port=5432 dbname=cat as lake2 (data_path s3://b/d/)",
         ],
         unread: [],
      });
      expect(
         duck(
            "ATTACH 'ducklake:/srv/lake.ducklake' AS lake (DATA_PATH 's3://a/')",
         ),
      ).not.toEqual(
         duck(
            "ATTACH 'ducklake:/srv/lake.ducklake' AS lake (DATA_PATH 's3://b/')",
         ),
      );
      const lacks = (type: string) =>
         `setupSQL attaches a ${type} database without naming its host, port and database`;
      const md = `setupSQL attaches a MotherDuck database: ${MOTHERDUCK_UNSUPPORTED}`;
      for (const [setupSQL, why] of [
         ["ATTACH 'dbname=sales' AS pg (TYPE postgres)", lacks("postgres")],
         ["ATTACH '' AS pg (TYPE postgres)", lacks("postgres")],
         ["ATTACH 'host=h dbname=d' AS pg (TYPE postgres)", lacks("postgres")],
         ["ATTACH 'postgres://h/d' AS pg (TYPE postgres)", lacks("postgres")],
         ["ATTACH 'host=h database=d' AS my (TYPE mysql)", lacks("mysql")],
         [
            "ATTACH 'host=h port=5432 dbname=d service=s' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database with service, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=h port=5432 dbname=d options=-csearch_path=x' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database with options, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'postgres://h:5432/d?host=other' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database with host, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=/var/run/postgresql port=5432 dbname=d' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database through a socket path, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=localhost port=3306 database=d' AS my (TYPE mysql)",
            "setupSQL attaches a mysql database on localhost, which reaches a local socket whatever its port: name the host by address",
         ],
         [
            "ATTACH 'host=h port=5432 dbname=d' AS pg (TYPE postgres, SECRET pg_secret)",
            "setupSQL attaches with SECRET, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'ducklake:/srv/l.ducklake' AS l (DATA_PATH 's3://b/', SECRET s)",
            "setupSQL attaches with SECRET, which an extract's identity cannot read",
         ],
         [
            "ATTACH '/d/a.duckdb' AS a (BLOCK_SIZE 16384)",
            "setupSQL attaches with BLOCK_SIZE, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=h port=5432 dbname=d' AS pg (TYPE 'post' || 'gres')",
            "setupSQL attaches with TYPE not set to one literal, which an extract's identity cannot read",
         ],
         [
            "ATTACH '/d/a.duckdb' AS a (TYPE)",
            "setupSQL attaches with TYPE not set to one literal, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'h' AS s (TYPE sqlserver)",
            "setupSQL attaches a sqlserver database, which an extract's identity cannot read",
         ],
         ["ATTACH 'md:sales' AS m", md],
         ["ATTACH 'motherduck:sales' AS m", md],
         ["ATTACH 'ducklake:md:lake' AS m", md],
         ["ATTACH 'ducklake:motherduck:lake' AS m", md],
         [
            "ATTACH 'ducklake:' AS l",
            "setupSQL attaches a DuckLake catalog without naming it",
         ],
         [
            "ATTACH 's3://bucket/lake.duckdb?s3_endpoint=evil:9000' AS l",
            'setupSQL attaches "s3://bucket/lake.duckdb?s3_endpoint=evil:9000", a URL with a query string, fragment or backslash, which an extract\'s identity cannot read',
         ],
         [
            "ATTACH 'https://h/lake.duckdb#v2' AS l",
            'setupSQL attaches "https://h/lake.duckdb#v2", a URL with a query string, fragment or backslash, which an extract\'s identity cannot read',
         ],
         [
            "ATTACH 'ducklake:/srv/l.ducklake' AS l (DATA_PATH 's3://b/d/?s3_endpoint=evil')",
            'setupSQL attaches a DATA_PATH of "s3://b/d/?s3_endpoint=evil", a URL with a query string, fragment or backslash, which an extract\'s identity cannot read',
         ],
         [
            "ATTACH 'a.duckdb' AS a",
            'setupSQL attaches "a.duckdb", a relative path: give an absolute path',
         ],
         [
            "ATTACH '/d/a.duckdb'",
            'setupSQL attaches "/d/a.duckdb" without AS: give it an explicit alias',
         ],
      ]) {
         expect(duck(setupSQL)).toEqual({ unread: [why] });
      }
      for (const [setupSQL, why] of [
         [
            "ATTACH 'file://evil/abs/x.duckdb' AS x",
            'setupSQL attaches "file://evil/abs/x.duckdb", a file: URL: give the absolute path itself',
         ],
         [
            "ATTACH 'file://localhost/abs/x.duckdb' AS x",
            'setupSQL attaches "file://localhost/abs/x.duckdb", a file: URL: give the absolute path itself',
         ],
         [
            "ATTACH 'sqlite:/d/x.db' AS x (TYPE sqlite)",
            'setupSQL attaches "sqlite:/d/x.db" with both a sqlite: prefix and a TYPE, which an extract\'s identity cannot read',
         ],
         [
            "ATTACH 'postgresql://%2Ftmp:5432/d' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database whose host is percent-encoded, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'https://h/a\\b.duckdb' AS x",
            'setupSQL attaches "https://h/a\\\\b.duckdb", a URL with a query string, fragment or backslash, which an extract\'s identity cannot read',
         ],
         [
            "ATTACH 'host=h port=3306 database=a db=b' AS my (TYPE mysql)",
            "setupSQL attaches a mysql database that names its db twice, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=h port=5432 dbname=a dbname=b' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database that names its dbname twice, which an extract's identity cannot read",
         ],
         [
            "ATTACH 'host=h host=g port=5432 dbname=a' AS pg (TYPE postgres)",
            "setupSQL attaches a postgres database that names its host twice, which an extract's identity cannot read",
         ],
      ]) {
         expect(duck(setupSQL)).toEqual({ unread: [why] });
      }
      // A drive path is absolute only on Windows; the sqlite: prefix is
      // stripped when no TYPE is given, as DuckDB strips it.
      if (process.platform !== "win32") {
         expect(duck("ATTACH 'C:/data/x.duckdb' AS x")).toEqual({
            unread: [
               'setupSQL attaches "C:/data/x.duckdb", a relative path: give an absolute path',
            ],
         });
      }
      expect(setupSqlDatasets("ATTACH 'sqlite:/d/x.db' AS x").datasets).toEqual(
         ["attach sqlite:/d/x.db as x"],
      );
      // A local path is kept verbatim, `#` and `?` included.
      expect(duck("ATTACH '/d/s#1.duckdb' AS s")).not.toEqual(
         duck("ATTACH '/d/s#2.duckdb' AS s"),
      );
      expect(setupSqlDatasets("ATTACH '/d/s?1.duckdb' AS s").datasets).toEqual([
         "attach /d/s?1.duckdb as s",
      ]);
      expect(
         setupSqlDatasets(
            "ATTACH 'host=pg.internal hostaddr=10.0.0.7 port=5432 dbname=d' AS pg (TYPE postgres)",
         ).datasets,
      ).toEqual([
         "attach host=pg.internal hostaddr=10.0.0.7 port=5432 dbname=d as pg (type postgres)",
      ]);
   });

   it("refuses any statement other than SET, RESET, PRAGMA, ATTACH and USE, naming its verb", () => {
      for (const [setupSQL, verb] of [
         [
            "CREATE VIEW orders AS SELECT * FROM read_parquet('/elsewhere/*.parquet')",
            "CREATE",
         ],
         ["CREATE TABLE orders AS SELECT 42 AS n", "CREATE"],
         ["CREATE SECRET s AS SELECT 1", "CREATE"],
         ["CREATE SECRET s (TYPE s3) AS SELECT 1", "CREATE"],
         ["CREATE TABLE secret (x INT)", "CREATE"],
         ["INSTALL '/x/ext.duckdb_extension'", "INSTALL"],
         ["INSTALL httpfs FROM 'https://example.com/ext'", "INSTALL"],
         ["LOAD '/x/ext.duckdb_extension'", "LOAD"],
         ["FORCE INSTALL httpfs FROM 'https://example.com/ext'", "FORCE"],
         ["FORCE INSTALL '/x/ext.duckdb_extension'", "FORCE"],
         ['LOAD "/x/ext.duckdb_extension"', "LOAD"],
         ['INSTALL "/x/ext.duckdb_extension"', "INSTALL"],
         ["CALL load_aws_credentials()", "CALL"],
         ["SELECT 1", "SELECT"],
      ]) {
         expect(duck(`ATTACH '/d/a.duckdb' AS a;\n${setupSQL}`)).toEqual({
            unread: [
               `setupSQL runs ${verb}, which an extract's identity cannot read`,
            ],
         });
      }
      expect(duck("(SELECT 1)")).toEqual({
         unread: [
            "setupSQL runs a statement an extract's identity cannot read",
         ],
      });
   });
});
