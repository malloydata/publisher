// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { mkdirSync, readFileSync, writeFileSync } from "fs";
import { dirname, resolve } from "path";
import type { components } from "../../api";
import { PostgresConnection } from "@malloydata/db-postgres";
import PgConnectionParameters from "pg/lib/connection-parameters";
import {
   driverDigestOf,
   secretFreeDigest,
} from "../connections/secret_free_digest";
import {
   DIGEST_IDENTITY_PREFIX,
   storedIdentity,
   UnknownConnectionKeys,
} from "./stored_identity";

type ApiConnection = components["schemas"]["Connection"];

/** A value no identity may carry: every credential and principal below is one. */
const SECRET = "S3CRET-sentinel";
const DRIVER_DIGEST = "driver-digest-0001";

const GOLDEN = resolve(
   import.meta.dir,
   "../../../tests/goldens/address/stored_identity.json",
);

function identityOf(
   config: ApiConnection,
   unknownKeys = new UnknownConnectionKeys(() => {}),
): string {
   return storedIdentity(config, {
      driverDigest: () => DRIVER_DIGEST,
      unknownKeys,
   });
}

/** One representative configuration per connection type, every credential and principal set. */
const CONFIGS: Record<string, ApiConnection> = {
   postgres: {
      name: "pg",
      type: "postgres",
      fingerprint: "host-fingerprint",
      sessionLimit: 4,
      postgresConnection: {
         host: "DB.Internal",
         port: 5433,
         databaseName: "sales",
         userName: SECRET,
         password: SECRET,
         sslmode: "verify-full",
         statementTimeoutMilliseconds: 30000,
      },
   },
   postgresString: {
      name: "pg",
      type: "postgres",
      postgresConnection: {
         connectionString: `postgres://${SECRET}:${SECRET}@db.internal/sales?sslpassword=${SECRET}&search_path=mart&user=${SECRET}`,
      },
   },
   bigquery: {
      name: "bq",
      type: "bigquery",
      bigqueryConnection: {
         defaultProjectId: "acme-data",
         billingProjectId: "acme-billing",
         location: "US",
         serviceAccountKeyJson: JSON.stringify({
            project_id: "acme-key",
            private_key: SECRET,
         }),
         impersonateServiceAccount: SECRET,
         maximumBytesBilled: "1000",
      },
   },
   snowflake: {
      name: "sf",
      type: "snowflake",
      snowflakeConnection: {
         account: "https://ACME-XY.snowflakecomputing.com",
         username: SECRET,
         password: SECRET,
         role: SECRET,
         warehouse: "COMPUTE_WH",
         database: "sales",
         schema: '"Mart"',
      },
   },
   trino: {
      name: "tr",
      type: "trino",
      trinoConnection: {
         server: `https://${SECRET}@Trino.Internal:8443/gw/`,
         catalog: "Hive",
         schema: "sales",
         user: SECRET,
         password: SECRET,
      },
   },
   databricks: {
      name: "dbx",
      type: "databricks",
      databricksConnection: {
         host: "https://ADB-1.azuredatabricks.net/",
         path: "/sql/1.0/warehouses/abc",
         token: SECRET,
         defaultCatalog: "Main",
         defaultSchema: "sales",
      },
   },
   mysql: {
      name: "my",
      type: "mysql",
      mysqlConnection: {
         host: "mysql.internal",
         port: 3306,
         database: "sales",
         user: SECRET,
         password: SECRET,
      },
   },
   sqlserver: {
      name: "ms",
      type: "sqlserver",
      sqlserverConnection: {
         server: "SQL.internal",
         port: 1434,
         database: "Sales",
         user: SECRET,
         password: SECRET,
         encrypt: true,
      },
   },
   duckdb: {
      name: "dd",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "warehouse",
               type: "postgres",
               postgresConnection: {
                  host: "pg.internal",
                  databaseName: "wh",
                  userName: SECRET,
                  password: SECRET,
               },
            },
            {
               name: "lake",
               type: "azure",
               azureConnection: {
                  authType: "sas_token",
                  sasUrl: `https://acct.blob.core.windows.net/c/data.parquet?sig=${SECRET}`,
               },
            },
         ],
      },
   },
   motherduck: {
      name: "md",
      type: "motherduck",
      motherduckConnection: { accessToken: SECRET, database: "sales" },
   },
   ducklake: {
      name: "dl",
      type: "ducklake",
      ducklakeConnection: {
         storage: {
            bucketUrl: "s3://Lake-Bucket/data/",
            s3Connection: {
               accessKeyId: SECRET,
               secretAccessKey: SECRET,
               region: "us-east-1",
            },
         },
         catalog: {
            postgresConnection: {
               host: "catalog.internal",
               databaseName: "lake",
               userName: SECRET,
               password: SECRET,
            },
            metadataSchema: "meta",
         },
      },
   },
   publisher: {
      name: "pub",
      type: "publisher",
      publisherConnection: {
         connectionUri: `https://${SECRET}@Remote.Example.com/api/v0/environments/e/connections/c?token=${SECRET}`,
         accessToken: SECRET,
      },
   },
};

/** `value` with every object's keys in reverse order. */
function reversedKeys(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(reversedKeys);
   if (value && typeof value === "object") {
      return Object.fromEntries(
         Object.entries(value)
            .reverse()
            .map(([k, v]) => [k, reversedKeys(v)]),
      );
   }
   return value;
}

describe("storedIdentity/1", () => {
   it("matches the golden identity of each connection type", () => {
      const actual = Object.fromEntries(
         Object.entries(CONFIGS).map(([type, config]) => [
            type,
            identityOf(config),
         ]),
      );
      // eslint-disable-next-line no-restricted-syntax
      if (process.env.UPDATE_GOLDENS === "1") {
         mkdirSync(dirname(GOLDEN), { recursive: true });
         writeFileSync(GOLDEN, `${JSON.stringify(actual, null, 3)}\n`);
      }
      // A change here moves stored addresses: it is a new storedIdentity
      // version and an epoch bump (docs/addressing-design.md §2), never an
      // edit of the golden.
      expect(actual).toEqual(JSON.parse(readFileSync(GOLDEN, "utf8")));
   });

   it("holds no credential and no principal", () => {
      for (const config of Object.values(CONFIGS)) {
         expect(identityOf(config)).not.toContain(SECRET);
      }
   });

   it("is the same across key orders", () => {
      for (const config of Object.values(CONFIGS)) {
         expect(identityOf(reversedKeys(config) as ApiConnection)).toBe(
            identityOf(config),
         );
      }
   });

   it("is the same in another process", () => {
      const module = resolve(import.meta.dir, "stored_identity.ts");
      const script = `
         const { storedIdentity, UnknownConnectionKeys } = await import(${JSON.stringify(module)});
         const configs = ${JSON.stringify(CONFIGS)};
         const out = {};
         for (const [k, c] of Object.entries(configs)) {
            out[k] = storedIdentity(c, { driverDigest: () => ${JSON.stringify(DRIVER_DIGEST)}, unknownKeys: new UnknownConnectionKeys(() => {}) });
         }
         process.stdout.write("\\n" + JSON.stringify(out));
      `;
      const child = Bun.spawnSync([process.execPath, "--eval", script], {
         stdout: "pipe",
         stderr: "pipe",
      });
      const lines = child.stdout.toString().trim().split(/\r?\n/);
      expect(JSON.parse(lines[lines.length - 1])).toEqual(
         Object.fromEntries(
            Object.entries(CONFIGS).map(([k, c]) => [k, identityOf(c)]),
         ),
      );
   });

   it("is unchanged by a principal, cost, metadata or secret field", () => {
      const base = identityOf(CONFIGS.postgres);
      const edits: ApiConnection[] = [
         {
            ...CONFIGS.postgres,
            postgresConnection: {
               ...CONFIGS.postgres.postgresConnection,
               userName: "someone-else",
            },
         },
         {
            ...CONFIGS.postgres,
            postgresConnection: {
               ...CONFIGS.postgres.postgresConnection,
               password: "rotated",
            },
         },
         { ...CONFIGS.postgres, fingerprint: "another-environment-edit" },
         { ...CONFIGS.postgres, configEtag: "e2", resource: "/x" },
         { ...CONFIGS.postgres, targetTag: "db-b" },
         { ...CONFIGS.postgres, sessionLimit: 9, queryPoolSize: 3 },
         { ...CONFIGS.postgres, buildPoolSize: 2, pooler: "transaction" },
      ];
      for (const edit of edits) expect(identityOf(edit)).toBe(base);
      // Snowflake's role and user, BigQuery's impersonated account.
      expect(
         identityOf({
            ...CONFIGS.snowflake,
            snowflakeConnection: {
               ...CONFIGS.snowflake.snowflakeConnection,
               role: "ANALYST",
               username: "other",
               warehouse: "BIG_WH",
            },
         }),
      ).toBe(identityOf(CONFIGS.snowflake));
      expect(
         identityOf({
            ...CONFIGS.bigquery,
            bigqueryConnection: {
               ...CONFIGS.bigquery.bigqueryConnection,
               impersonateServiceAccount: "other@acme.iam",
            },
         }),
      ).toBe(identityOf(CONFIGS.bigquery));
   });

   it("reads a DuckLake connection's managed, which sets its search_path", () => {
      const lake = (managed?: boolean) =>
         identityOf({
            ...CONFIGS.ducklake,
            ...(managed === undefined ? {} : { managed }),
         });
      expect(lake(true)).not.toBe(lake());
      // At its default it is dropped.
      expect(lake(false)).toBe(lake());
   });

   it("reads a BigQuery billing project only where it is not the data project", () => {
      // An unqualified `dataset.table` resolves in the billing project, and
      // an unqualified build writes there.
      const bq = (bigqueryConnection: Record<string, unknown>) =>
         identityOf({ name: "bq", type: "bigquery", bigqueryConnection });
      const data = bq({ defaultProjectId: "acme-data" });
      expect(
         bq({ defaultProjectId: "acme-data", billingProjectId: "acme-data" }),
      ).toBe(data);
      expect(
         bq({ defaultProjectId: "acme-data", billingProjectId: " acme-data " }),
      ).toBe(data);
      const billed = bq({
         defaultProjectId: "acme-data",
         billingProjectId: "acme-billing",
      });
      expect(billed).not.toBe(data);
      expect(
         bq({ defaultProjectId: "acme-data", billingProjectId: "other" }),
      ).not.toBe(billed);
      // The key's project is the data project when none is set.
      const key = JSON.stringify({ project_id: "acme-data" });
      expect(
         bq({ serviceAccountKeyJson: key, billingProjectId: "acme-data" }),
      ).toBe(bq({ serviceAccountKeyJson: key }));
   });

   it("moves with an identity field", () => {
      expect(
         identityOf({
            ...CONFIGS.postgres,
            postgresConnection: {
               ...CONFIGS.postgres.postgresConnection,
               databaseName: "finance",
            },
         }),
      ).not.toBe(identityOf(CONFIGS.postgres));
   });

   it("drops a field at its default", () => {
      const pg = (port?: number): ApiConnection => ({
         name: "pg",
         type: "postgres",
         postgresConnection: {
            host: "db",
            databaseName: "d",
            ...(port === undefined ? {} : { port }),
         },
      });
      expect(identityOf(pg(5432))).toBe(identityOf(pg()));
      expect(identityOf(pg(5433))).not.toBe(identityOf(pg()));
   });

   it("reads a connection string's target as the same fields spelled apart", () => {
      expect(
         identityOf({
            name: "pg",
            type: "postgres",
            postgresConnection: {
               connectionString: "postgresql://u:p@DB.internal:5432/sales",
            },
         }),
      ).toBe(
         identityOf({
            name: "pg",
            type: "postgres",
            postgresConnection: { host: "db.internal", databaseName: "sales" },
         }),
      );
   });

   /** node-postgres's own reading of `connectionString` beside `fields`. */
   const pgTarget = (
      connectionString: string,
      fields: { host?: string; port?: number; databaseName?: string },
   ) => {
      // The driver falls back to PGHOST, PGPORT and PGDATABASE, which a CI
      // runner may set; the identity reads only the configuration.
      const vars = ["PGHOST", "PGPORT", "PGDATABASE"] as const;
      const saved = vars.map((name) => process.env[name]);
      for (const name of vars) delete process.env[name];
      try {
         const read = new PgConnectionParameters({
            connectionString,
            host: fields.host,
            port: fields.port,
            database: fields.databaseName,
            // The typings omit the field the driver reads.
         } as never) as unknown as {
            host: string;
            port: number;
            database: string;
         };
         return {
            host: read.host,
            port: read.port,
            databaseName: read.database,
         };
      } finally {
         vars.forEach((name, i) => {
            if (saved[i] !== undefined) process.env[name] = saved[i];
         });
      }
   };

   it("reads a URI's target as node-postgres does", () => {
      const explicit = { host: "h", port: 5433, databaseName: "other" };
      for (const [connectionString, fields] of [
         ["postgres://alpha/sales", explicit],
         ["postgres://alpha:7000/sales", explicit],
         ["postgres:///sales", explicit],
         ["postgres://db/sales?host=alpha", {}],
         ["postgres://db:5432/sales?host=alpha&port=6000", {}],
         ["postgresql://u:p@/sales?host=alpha", explicit],
         // Query keys are case-sensitive: `HOST` is no host.
         ["postgres://db/sales?HOST=alpha", {}],
         // An empty parameter is no override.
         ["postgres://db/sales?host=", {}],
         ["postgres://db:7000/sales?port=", explicit],
         // The path is decoded as a URI, not as a component.
         ["postgres://db/sa%2Fles", {}],
         ["postgres://db/sales?sslmode=no-verify", {}],
      ] as const) {
         const driver = pgTarget(connectionString, fields);
         expect(
            identityOf({
               name: "pg",
               type: "postgres",
               postgresConnection: { connectionString, ...fields },
            }),
         ).toBe(
            identityOf({
               name: "pg",
               type: "postgres",
               postgresConnection: driver,
            }),
         );
      }
   });

   it("reads no certificate file a TLS parameter names", () => {
      const pg = (connectionString: string): ApiConnection => ({
         name: "pg",
         type: "postgres",
         postgresConnection: { connectionString },
      });
      // node-postgres's parser opens it, and throws for a missing one.
      expect(() =>
         pgTarget("postgres://db/sales?sslrootcert=/missing.pem", {}),
      ).toThrow();
      expect(
         identityOf(pg("postgres://db/sales?sslrootcert=/missing.pem")),
      ).toBe(identityOf(pg("postgres://db/sales")));
   });

   it("identifies a string node-postgres reads as no network database by its driver's digest", () => {
      const digest = `${DIGEST_IDENTITY_PREFIX}${DRIVER_DIGEST}`;
      for (const connectionString of [
         // A socket: its path is the host's.
         "/var/run/pg sales",
         "socket:///var/run/pg?db=x",
         // Keyword/value, which node-postgres reads as a relative URL.
         "host=alpha dbname=sales",
         // No database: node-postgres takes the user's name.
         "postgres://alpha",
         "postgres://[::1",
      ]) {
         expect(
            identityOf({
               name: "pg",
               type: "postgres",
               postgresConnection: { connectionString, host: "h" },
            }),
         ).toBe(digest);
      }
      expect(pgTarget("/var/run/pg sales", {}).host).toBe("/var/run/pg");
      expect(pgTarget("socket:///var/run/pg?db=x", {})).toEqual({
         host: "/var/run/pg",
         port: 5432,
         databaseName: "x",
      });
      expect(pgTarget("host=alpha dbname=sales", {}).host).toBe("base");
   });

   it("keeps a URI's hostaddr and dbname, which node-postgres does not target, as parameters", () => {
      const pg = (connectionString: string): ApiConnection => ({
         name: "pg",
         type: "postgres",
         postgresConnection: { connectionString },
      });
      for (const query of ["hostaddr=10.0.0.1", "dbname=d"]) {
         const uri = `postgres://db/sales?${query}`;
         // The driver still connects to the authority and the path.
         expect(pgTarget(uri, {})).toEqual(pgTarget("postgres://db/sales", {}));
         // An edit to it still moves the identity.
         expect(identityOf(pg(uri))).not.toBe(
            identityOf(pg("postgres://db/sales")),
         );
         expect(identityOf(pg(uri))).not.toBe(identityOf(pg(`${uri}0`)));
      }
   });

   it("reads an attached database's string as libpq does", () => {
      const attached = (postgresConnection: Record<string, unknown>) =>
         identityOf({
            name: "dd",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  { name: "w", type: "postgres", postgresConnection },
               ],
            },
         } as ApiConnection);
      expect(
         attached({
            connectionString: "host=alpha dbname=sales",
            host: "db",
            port: 5433,
         }),
      ).toBe(attached({ host: "alpha", port: 5433, databaseName: "sales" }));
      expect(
         attached({
            connectionString: "postgres://db/sales?hostaddr=10.0.0.1",
         }),
      ).toBe(attached({ host: "10.0.0.1", databaseName: "sales" }));
   });

   it("drops an escaped secret option whole", () => {
      const pg = (options: string): ApiConnection => ({
         name: "pg",
         type: "postgres",
         postgresConnection: {
            connectionString: `postgres://db/sales?options=${encodeURIComponent(options)}`,
         },
      });
      const identity = identityOf(pg(`-c app.secret=first\\ ${SECRET}`));
      expect(identity).not.toContain(SECRET);
      expect(identity).toBe(identityOf(pg("-c app.secret=rotated")));
      expect(identityOf(pg("-c search_path=a\\ b"))).toContain("a\\\\ b");
   });

   it("does not hash an unknown key, and logs it once", () => {
      const logged: { code?: unknown; key?: unknown }[] = [];
      const unknownKeys = new UnknownConnectionKeys((_, fields) =>
         logged.push(fields),
      );
      const withUnknown = {
         ...CONFIGS.postgres,
         hostNewField: "anything",
         postgresConnection: {
            ...CONFIGS.postgres.postgresConnection,
            futureKnob: "x",
         },
      } as ApiConnection;
      const first = identityOf(withUnknown, unknownKeys);
      identityOf(
         { ...withUnknown, hostNewField: "something else" } as ApiConnection,
         unknownKeys,
      );
      expect(first).toBe(identityOf(CONFIGS.postgres));
      expect(first).not.toContain("hostNewField");
      expect(
         logged
            .filter((f) => f.code === "M_UNKNOWN_CONNECTION_KEY")
            .map((f) => String(f.key))
            .sort(),
      ).toEqual(["hostNewField", "postgresConnection.futureKnob"]);
   });

   it("logs a key named like an Object prototype member as unknown", () => {
      const logged: { key?: unknown }[] = [];
      const unknownKeys = new UnknownConnectionKeys((_, fields) =>
         logged.push(fields),
      );
      const config = {
         ...CONFIGS.postgres,
         constructor: "x",
         postgresConnection: {
            ...CONFIGS.postgres.postgresConnection,
            toString: "y",
         },
      } as unknown as ApiConnection;
      expect(identityOf(config, unknownKeys)).toBe(
         identityOf(CONFIGS.postgres),
      );
      expect(logged.map((f) => String(f.key)).sort()).toEqual([
         "constructor",
         "postgresConnection.toString",
      ]);
      // A type named like one is no type: it takes the D3 digest.
      expect(
         identityOf({
            name: "x",
            type: "constructor",
         } as unknown as ApiConnection),
      ).toBe(`${DIGEST_IDENTITY_PREFIX}${DRIVER_DIGEST}`);
   });

   it("drops an identity field whose value is not a single value, and logs it", () => {
      const logged: { key?: unknown; reason?: unknown }[] = [];
      const unknownKeys = new UnknownConnectionKeys((_, fields) =>
         logged.push(fields),
      );
      const config = {
         ...CONFIGS.postgres,
         postgresConnection: {
            ...CONFIGS.postgres.postgresConnection,
            databaseName: { password: SECRET } as unknown as string,
         },
      };
      const identity = identityOf(config, unknownKeys);
      expect(identity).not.toContain(SECRET);
      expect(identity).not.toContain("databaseName");
      expect(logged).toEqual([
         expect.objectContaining({
            key: "postgresConnection.databaseName",
            reason: "not_scalar",
         }),
      ]);
   });

   describe("D3: a connection with no identity of its own", () => {
      const digestOnes: Record<string, ApiConnection> = {
         "BigQuery with no project": {
            name: "bq",
            type: "bigquery",
            bigqueryConnection: { billingProjectId: "b" },
         },
         "DuckDB with setupSQL": {
            name: "dd",
            type: "duckdb",
            duckdbConnection: { setupSQL: "ATTACH 'x.db'" },
         },
         "Databricks with setupSQL": {
            name: "dbx",
            type: "databricks",
            databricksConnection: { host: "h", setupSQL: "USE SCHEMA s" },
         },
         MotherDuck: CONFIGS.motherduck,
      };

      it.each(Object.entries(digestOnes))(
         "%s takes the driver's digest, never the fingerprint",
         (_, config) => {
            expect(
               identityOf({ ...config, fingerprint: "host-fingerprint" }),
            ).toBe(`${DIGEST_IDENTITY_PREFIX}${DRIVER_DIGEST}`);
         },
      );

      it("reads the driver's secret-free digest", () => {
         const connection = new PostgresConnection({
            name: "pg",
            connectionString: `postgres://u:${SECRET}@db/sales`,
         });
         expect(driverDigestOf(connection)).toBe(
            secretFreeDigest(connection) as string,
         );
         expect(driverDigestOf(connection)).not.toBe(
            PostgresConnection.prototype.getDigest.call(connection),
         );
      });

      it("a connection with an identity never reads the digest", () => {
         let read = false;
         storedIdentity(CONFIGS.postgres, {
            driverDigest: () => {
               read = true;
               return DRIVER_DIGEST;
            },
            unknownKeys: new UnknownConnectionKeys(() => {}),
         });
         expect(read).toBe(false);
      });
   });
});
