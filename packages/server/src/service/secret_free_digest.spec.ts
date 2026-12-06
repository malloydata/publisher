// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * No connection's digest hashes a credential: a digest is hashed into every
 * stored table's address, which callers, the run store and logs all see.
 * Rotating a credential leaves the digest as it is; moving the host or the
 * database moves it; and a connection whose digest inputs held no credential
 * keeps the digest, and so the stored tables, it had.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { MalloyConfig } from "@malloydata/malloy";
import snowflakeSdk from "snowflake-sdk";
import { components } from "../api";
import { installSettings } from "../test_helpers/settings_env";
import { buildDuckDBConnection, connectionDigestReaders } from "./connection";
import { assembleEnvironmentConnections } from "./connection_config";
import type { CoreConnectionEntry } from "./dialects";
import {
   postgresParametersWithoutSecrets,
   secretFreeDigestParts,
   withoutSecrets,
} from "./secret_free_digest";

type ApiConnection = components["schemas"]["Connection"];

// Made-up credentials, distinct enough that a substring check cannot pass by
// accident.
const PW = "Zq8-madeup-pw-41";
const KEY_ID = "AKIAMADEUPKEY0001";
const SECRET_KEY = "madeupSecretAccessKey/41xyz";
const TOKEN = "dapi-madeup-token-41";

/**
 * One connection per case: its config, and whether its digest moves (it held a
 * credential) relative to the driver's own.
 */
const CASES: { connection: ApiConnection; moves: boolean }[] = [
   {
      moves: false,
      connection: {
         name: "pg_fields",
         type: "postgres",
         postgresConnection: {
            host: "db.example.invalid",
            port: 5432,
            databaseName: "sales",
            userName: "reader",
            password: PW,
         },
      },
   },
   {
      // An sslmode makes Publisher build a connection string, password in it.
      moves: true,
      connection: {
         name: "pg_sslmode",
         type: "postgres",
         postgresConnection: {
            host: "db.example.invalid",
            port: 5432,
            databaseName: "sales",
            userName: "reader",
            password: PW,
            sslmode: "verify-full",
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "pg_url",
         type: "postgres",
         postgresConnection: {
            connectionString: `postgresql://reader:${PW}@db.example.invalid:5432/sales`,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "pg_url_query",
         type: "postgres",
         postgresConnection: {
            connectionString: `postgresql://db.example.invalid/sales?user=reader&password=${PW}`,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "pg_keywords",
         type: "postgres",
         postgresConnection: {
            connectionString: `host=db.example.invalid dbname=sales user=reader password=${PW}`,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "pg_url_encoded_name",
         type: "postgres",
         postgresConnection: {
            connectionString: `postgresql://db.example.invalid/sales?user=reader&pass%77ord=${PW}`,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "pg_url_options",
         type: "postgres",
         postgresConnection: {
            connectionString: `postgresql://reader@db.example.invalid/sales?options=-c%20app.secret%3D${PW}`,
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "pg_url_no_password",
         type: "postgres",
         postgresConnection: {
            connectionString:
               "postgresql://reader@db.example.invalid:5432/sales?sslmode=require",
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "dk_plain_setup",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SET threads = 1" },
      },
   },
   {
      moves: true,
      connection: {
         name: "dk_create_secret",
         type: "duckdb",
         duckdbConnection: {
            setupSQL: `SET threads = 1;\nCREATE SECRET lake (TYPE s3, KEY_ID '${KEY_ID}', SECRET '${SECRET_KEY}', REGION 'us-east-1', SCOPE 's3://bucket-a');`,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "dk_secret_setting",
         type: "duckdb",
         duckdbConnection: {
            setupSQL: `-- the lake's key\nSET s3_access_key_id='${KEY_ID}'; SET s3_secret_access_key = '${SECRET_KEY}'`,
         },
      },
   },
   {
      // An attachment's credentials are not digest inputs at all.
      moves: false,
      connection: {
         name: "dk_attached",
         type: "duckdb",
         duckdbConnection: {
            attachedDatabases: [
               {
                  name: "remote",
                  type: "postgres",
                  postgresConnection: {
                     host: "10.255.255.1",
                     port: 5432,
                     databaseName: "x",
                     userName: "u",
                     password: PW,
                  },
               },
            ],
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "dbx",
         type: "databricks",
         databricksConnection: {
            host: "dbx.example.invalid",
            path: "/sql/1.0/warehouses/w",
            token: TOKEN,
            defaultCatalog: "main",
            defaultSchema: "sales",
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "dbx_setup",
         type: "databricks",
         databricksConnection: {
            host: "dbx.example.invalid",
            path: "/sql/1.0/warehouses/w",
            token: TOKEN,
            defaultCatalog: "main",
            defaultSchema: "sales",
            setupSQL: `SET spark.storage.account.key = '${SECRET_KEY}'`,
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "tr",
         type: "trino",
         trinoConnection: {
            server: "https://trino.example.invalid",
            port: 8443,
            catalog: "hive",
            schema: "sales",
            user: "reader",
            password: PW,
         },
      },
   },
   {
      moves: true,
      connection: {
         name: "tr_userinfo",
         type: "trino",
         trinoConnection: {
            server: `https://reader:${PW}@trino.example.invalid:8443`,
            port: 8443,
            catalog: "hive",
            schema: "sales",
            user: "reader",
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "my",
         type: "mysql",
         mysqlConnection: {
            host: "my.example.invalid",
            port: 3306,
            database: "sales",
            user: "reader",
            password: PW,
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "ms",
         type: "sqlserver",
         sqlserverConnection: {
            server: "ms.example.invalid",
            port: 1433,
            database: "sales",
            user: "reader",
            password: PW,
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "sf",
         type: "snowflake",
         snowflakeConnection: {
            account: "acct-madeup",
            username: "reader",
            password: PW,
            warehouse: "w",
            database: "sales",
            schema: "public",
         },
      },
   },
   {
      moves: false,
      connection: {
         name: "md",
         type: "motherduck",
         motherduckConnection: { database: "sales", accessToken: TOKEN },
      },
   },
] as { connection: ApiConnection; moves: boolean }[];

const SECRETS = [PW, KEY_ID, SECRET_KEY, TOKEN];

/** `connection` with every credential it holds swapped for another made-up one. */
function rotated(connection: ApiConnection): ApiConnection {
   let text = JSON.stringify(connection);
   for (const secret of SECRETS) {
      text = text.split(secret).join(`${secret}-rotated`);
   }
   return JSON.parse(text) as ApiConnection;
}

/** `connection` with its host and database moved, wherever its config names them. */
function relocated(connection: ApiConnection): ApiConnection {
   return JSON.parse(
      JSON.stringify(connection)
         .replace(/db\.example\.invalid/g, "db2.example.invalid")
         .replace(/sales/g, "finance")
         .replace(/bucket-a/g, "bucket-b"),
   ) as ApiConnection;
}

let dir: string;
let restoreSettings: (() => void) | undefined;
let pgSslmode: string | undefined;
let restoreSnowflake: (() => void) | undefined;

beforeAll(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "secret-free-digest-"));
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   // The deployment's sslmode would make every Postgres case build a string.
   pgSslmode = process.env.PGSSLMODE;
   delete process.env.PGSSLMODE;
   // A Snowflake pool that never logs in.
   const spy = spyOn(snowflakeSdk, "createPool").mockImplementation((() => ({
      drain: async () => undefined,
      clear: async () => undefined,
      use: async () => {
         throw new Error("no session in this spec");
      },
      size: 0,
   })) as never);
   restoreSnowflake = () => spy.mockRestore();
});

afterAll(() => {
   restoreSnowflake?.();
   if (pgSslmode !== undefined) process.env.PGSSLMODE = pgSslmode;
   restoreSettings?.();
   fs.rmSync(dir, { recursive: true, force: true });
});

/** Each connection's digest as the environment's readers read it (as lookups serve it). */
async function served(
   connections: ApiConnection[],
): Promise<Record<string, string>> {
   const assembled = assembleEnvironmentConnections(connections, dir);
   const readers = connectionDigestReaders(assembled, dir, undefined as never);
   return Object.fromEntries(
      await Promise.all(
         readers.map(async (r) => [r.name, await r.digest()] as const),
      ),
   );
}

/**
 * Each connection, constructed from its config without the digest Publisher
 * applies: its driver's own digest, and the inputs Publisher hashes instead.
 */
async function driverDigests(
   connections: ApiConnection[],
): Promise<
   Record<string, { own: string; parts: (string | undefined)[] | undefined }>
> {
   const assembled = assembleEnvironmentConnections(connections, dir);
   const config = new MalloyConfig({ connections: assembled.pojo.connections });
   const out: Record<
      string,
      { own: string; parts: (string | undefined)[] | undefined }
   > = {};
   for (const { name } of connections) {
      const entry = assembled.pojo.connections[name!] as CoreConnectionEntry;
      const connection =
         (entry as { is?: unknown }).is === "duckdb"
            ? buildDuckDBConnection(assembled.metadata.get(name!)!, entry)
            : await config.connections.lookupConnection(name);
      try {
         out[name!] = {
            own: await connection.getDigest(),
            parts: secretFreeDigestParts(connection),
         };
      } finally {
         await connection.close().catch(() => undefined);
      }
   }
   return out;
}

describe("a connection's digest hashes no credential", () => {
   it("moves only for a connection whose digest inputs held one", async () => {
      const connections = CASES.map((c) => c.connection);
      const digests = await served(connections);
      const own = await driverDigests(connections);
      const moved = Object.keys(digests)
         .filter((name) => digests[name] !== own[name].own)
         .sort();
      expect(moved).toEqual(
         CASES.filter((c) => c.moves)
            .map((c) => c.connection.name!)
            .sort(),
      );
   });

   it("holds no credential in any digest input", async () => {
      const own = await driverDigests(CASES.map((c) => c.connection));
      for (const [name, { parts }] of Object.entries(own)) {
         const text = JSON.stringify(parts ?? []);
         for (const secret of SECRETS) {
            expect({ name, leaked: text.includes(secret) }).toEqual({
               name,
               leaked: false,
            });
         }
      }
   });

   it("is the driver's own when no input held one", async () => {
      // Guards the driver fields secretFreeDigestParts reads: a driver
      // release that changes its digest's inputs fails here.
      const own = await driverDigests(
         CASES.filter((c) => !c.moves).map((c) => c.connection),
      );
      const digests = await served(
         CASES.filter((c) => !c.moves).map((c) => c.connection),
      );
      for (const [name, { own: digest }] of Object.entries(own)) {
         expect({ name, digest: digests[name] }).toEqual({ name, digest });
      }
   });

   it("stays when only a credential changes", async () => {
      const connections = CASES.map((c) => c.connection);
      expect(await served(connections.map(rotated))).toEqual(
         await served(connections),
      );
   });

   it("moves when the host, the database or the data location changes", async () => {
      const relocatable = CASES.map((c) => c.connection).filter(
         (c) => JSON.stringify(relocated(c)) !== JSON.stringify(c),
      );
      // Every Postgres case, the S3 secret's scope, and each other kind that
      // names a database.
      expect(relocatable.length).toBeGreaterThanOrEqual(12);
      const before = await served(relocatable);
      const after = await served(relocatable.map(relocated));
      for (const { name } of relocatable) {
         expect({ name, same: after[name!] === before[name!] }).toEqual({
            name,
            same: false,
         });
      }
   });
});

describe("withoutSecrets", () => {
   it("leaves text with no credential exactly as it is", () => {
      for (const text of [
         "SET threads = 1",
         "SET threads = 1;\nATTACH 's3://bucket/lake.db' AS lake (READ_ONLY);",
         "postgresql://reader@db.example.invalid:5432/sales?sslmode=require",
         "host=db.example.invalid dbname=sales user=reader",
         "md:sales?attach_mode=single",
         "/srv/env/conn.duckdb",
         "https://trino.example.invalid:8443",
         "CREATE SECRET s (TYPE s3, PROVIDER credential_chain, REGION 'us-east-1')",
         "-- a comment; with a semicolon\nUSE lake.main",
      ]) {
         expect(withoutSecrets(text)).toBe(text);
      }
   });

   it("masks each credential shape", () => {
      const cases: [string, string][] = [
         [
            `postgresql://reader:${PW}@h:5432/d`,
            "postgresql://reader:***@h:5432/d",
         ],
         [`host=h password=${PW} dbname=d`, "host=h password=*** dbname=d"],
         [
            `CREATE OR REPLACE SECRET s (TYPE s3, KEY_ID '${KEY_ID}', SECRET '${SECRET_KEY}', SESSION_TOKEN '${TOKEN}', SCOPE 's3://b')`,
            "CREATE OR REPLACE SECRET s (TYPE s3, KEY_ID '***', SECRET '***', SESSION_TOKEN '***', SCOPE 's3://b')",
         ],
         [
            `CREATE SECRET az (TYPE azure, CONNECTION_STRING '${SECRET_KEY}')`,
            "CREATE SECRET az (TYPE azure, CONNECTION_STRING '***')",
         ],
         [
            `SET s3_secret_access_key = '${SECRET_KEY}';`,
            "SET s3_secret_access_key = '***';",
         ],
         [`SET motherduck_token TO '${TOKEN}'`, "SET motherduck_token = '***'"],
         [
            `ATTACH 'https://acct.blob.example.invalid/c/f.db?sv=1&sig=${SECRET_KEY}' AS f`,
            "ATTACH 'https://acct.blob.example.invalid/c/f.db?sv=1&sig=***' AS f",
         ],
      ];
      for (const [text, expected] of cases) {
         expect(withoutSecrets(text)).toBe(expected);
      }
   });
});

describe("postgresParametersWithoutSecrets", () => {
   it("masks a query parameter by its percent-decoded name", () => {
      expect(
         postgresParametersWithoutSecrets(
            `postgresql://h/d?user=r&pass%77ord=${PW}&sslmode=require`,
         ),
      ).toBe("postgresql://h/d?user=r&pass%77ord=***&sslmode=require");
      expect(
         postgresParametersWithoutSecrets(
            `postgresql://h/d?%73slpassword=${PW}`,
         ),
      ).toBe("postgresql://h/d?%73slpassword=***");
   });

   it("masks a secret setting inside options, in either form", () => {
      expect(
         postgresParametersWithoutSecrets(
            `postgresql://h/d?options=-c%20app.secret%3D${PW}%20-c%20search_path%3Dsales`,
         ),
      ).toBe(
         `postgresql://h/d?options=${encodeURIComponent("-c app.secret=*** -c search_path=sales")}`,
      );
      expect(
         postgresParametersWithoutSecrets(
            `postgresql://h/d?options=--app.api_key%3D${PW}`,
         ),
      ).toBe(
         `postgresql://h/d?options=${encodeURIComponent("--app.api_key=***")}`,
      );
      expect(
         postgresParametersWithoutSecrets(
            `host=h dbname=d options='-c app.api_key=${PW} -c search_path=sales'`,
         ),
      ).toBe(
         "host=h dbname=d options='-c app.api_key=*** -c search_path=sales'",
      );
   });

   it("leaves a string with no secret parameter exactly as written", () => {
      for (const text of [
         "postgresql://reader@h:5432/d?sslmode=require&application_name=a%20b",
         "postgresql://h/d?options=-c%20search_path%3Dsales%2Cpublic",
         "host=h dbname=d options='-c statement_timeout=5000'",
         "postgresql://h/d",
      ]) {
         expect(postgresParametersWithoutSecrets(text)).toBe(text);
      }
   });
});
