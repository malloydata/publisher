// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * No connection's digest hashes a credential: a digest is hashed into every
 * stored table's address, which callers, the run store and logs all see.
 * Rotating a credential leaves the digest as it is; moving the host or the
 * database moves it; a user's setupSQL is never hashed, so editing it moves
 * nothing; and a connection whose digest inputs held no credential and no
 * setupSQL keeps the digest, and so the stored tables, it had. An address is
 * `makeDigest(digest, SQL)`, so an address moves exactly when its digest does.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { MalloyConfig } from "@malloydata/malloy";
import { parse as parsePg } from "pg-connection-string";
import snowflakeSdk from "snowflake-sdk";
import { components } from "../../api";
import { installSettings } from "../../test_helpers/settings_env";
import {
   applyConnectionFingerprint,
   buildDuckDBConnection,
   buildProxiedPostgresConnection,
   connectionDigestReaders,
} from "./connection";
import { assembleEnvironmentConnections } from "./connection_config";
import type { CoreConnectionEntry } from "./types";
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
 * credential, or Publisher's own MySQL session setup, which is left out)
 * relative to the driver's own.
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
      // A user's setupSQL is never hashed, credential or not.
      moves: true,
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
      moves: true,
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
         .replace(/sales/g, "finance"),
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
   const readers = connectionDigestReaders(assembled, dir);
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

   it("is what it always was for a setting that holds a link with a Signature", async () => {
      const server =
         "https://trino.example.invalid/x?AWSAccessKeyId=AKIAX&Expires=1&Signature=abc";
      const trinoConnection = { server, catalog: "hive", user: "reader" };
      expect(
         await served([{ name: "tr", type: "trino", trinoConnection }]),
      ).toEqual({
         tr: "6e7f86ab0f47960a85c6f971ba7805a6a2135d40b984a067e6ff1ab074ae88d6",
      });
   });

   it("moves when the host or the database changes", async () => {
      const relocatable = CASES.map((c) => c.connection).filter(
         (c) => JSON.stringify(relocated(c)) !== JSON.stringify(c),
      );
      // Every Postgres case and each other kind that names a database.
      expect(relocatable.length).toBeGreaterThanOrEqual(11);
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

/** SetupSQL holding a credential in each way SQL can spell one. */
const SETUP_BYPASSES = [
   `/* KEY_ID '${KEY_ID}' */ SELECT 1`,
   `CREATE SECRET s (TYPE s3, KEY_ID $$${KEY_ID}$$, SECRET $tag$${SECRET_KEY}$tag$)`,
   `SET VARIABLE k = ${TOKEN}`,
   `SET s3_secret_access_key = 'madeup' || '${SECRET_KEY}'`,
   `SET VARIABLE k = '${SECRET_KEY}'; CREATE SECRET s (TYPE s3, SECRET getvariable('k'))`,
   `-- ${PW}\nSELECT 1`,
   `ATTACH 'postgres:dbname=sales password=${PW}' AS pg (TYPE postgres)`,
];

function duck(name: string, setupSQL: string): ApiConnection {
   return {
      name,
      type: "duckdb",
      duckdbConnection: { setupSQL },
   } as ApiConnection;
}

function dbx(
   setupSQL: string,
   {
      host = "dbx.example.invalid",
      path: httpPath = "/sql/1.0/warehouses/w",
      catalog = "main",
   } = {},
): ApiConnection {
   return {
      name: "dbx",
      type: "databricks",
      databricksConnection: {
         host,
         path: httpPath,
         token: TOKEN,
         defaultCatalog: catalog,
         defaultSchema: "sales",
         setupSQL,
      },
   } as ApiConnection;
}

describe("a user's setupSQL is never hashed", () => {
   it("so no credential in it reaches a digest input, however it is spelled", async () => {
      const own = await driverDigests([
         ...SETUP_BYPASSES.map((sql, i) => duck(`dk_${i}`, sql)),
         dbx(SETUP_BYPASSES.join(";\n")),
      ]);
      for (const [name, { parts }] of Object.entries(own)) {
         const text = JSON.stringify(parts);
         for (const secret of SECRETS) {
            expect({ name, leaked: text.includes(secret) }).toEqual({
               name,
               leaked: false,
            });
         }
      }
   });

   it("so editing it moves no address", async () => {
      const variants = ["SET threads = 1", ...SETUP_BYPASSES];
      const first = await served([duck("dk", variants[0]), dbx(variants[0])]);
      for (const sql of variants) {
         expect(await served([duck("dk", sql), dbx(sql)])).toEqual(first);
      }
   });

   it("while the DuckDB path and the Databricks host, path and catalog still move it", async () => {
      const sql = SETUP_BYPASSES[1];
      const base = (await served([duck("dk", sql)])).dk;
      // The path is the environment's directory and the connection's name.
      expect((await served([duck("dk_other", sql)])).dk_other).not.toBe(base);
      const elsewhere = path.join(dir, "elsewhere");
      fs.mkdirSync(elsewhere);
      const [reader] = connectionDigestReaders(
         assembleEnvironmentConnections([duck("dk", sql)], elsewhere),
         elsewhere,
      );
      expect(await reader.digest()).not.toBe(base);

      const dbxBase = (await served([dbx(sql)])).dbx;
      for (const moved of [
         dbx(sql, { host: "dbx2.example.invalid" }),
         dbx(sql, { path: "/sql/1.0/warehouses/other" }),
         dbx(sql, { catalog: "finance" }),
      ]) {
         expect((await served([moved])).dbx).not.toBe(dbxBase);
      }
   });
});

describe("withoutSecrets", () => {
   it("leaves text with no credential exactly as it is", () => {
      for (const text of [
         "postgresql://reader@db.example.invalid:5432/sales?sslmode=require",
         "host=db.example.invalid dbname=sales user=reader",
         "md:sales?attach_mode=single",
         "/srv/env/conn.duckdb",
         "https://trino.example.invalid:8443",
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
   it("masks every credential node-postgres would read from the string", () => {
      // Each string's credential is a distinct made-up value; node-postgres's
      // own parser says what it would send, and none of it may survive.
      const strings = [
         `postgres:sales?user=r&pass%77ord=FAKEa1`,
         `sales?user=r&pass%77ord=FAKEa2`,
         `postgresql://h/d?PASSWORD=FAKEa3&password=FAKEa4`,
         `postgresql://h/d?ssl%70assword=FAKEa5`,
         `postgres://u@h/db?options=-c+app.my_key%3DFAKEa6`,
         `postgres://u@h/db?options=-c%20app.credential=FAKEa7%ZZ`,
         `postgres://u@h/db?options=-c%20app.api-key%3DFAKEa8`,
         `postgres://u@h/db?options=--app.api-key%3DFAKEa9`,
         `postgres://u@h/db?options=-capp.secret%3DFAKEb1`,
         `postgres://u@h/db?options=-c%09app.token%3DFAKEb2`,
         `postgresql://u:FAKEb3@h/d?sslmode=require`,
         `postgresql://h/d?user=r&password=FAKEb4#frag`,
         `postgresql://h/d?x=1 &password=FAKEb5`,
      ];
      for (const text of strings) {
         const read = parsePg(text) as Record<string, unknown>;
         const sent = Object.entries(read)
            .filter(([key]) => /pass|secret|token|key|credential/i.test(key))
            .map(([, value]) => String(value ?? ""));
         const options = String(read.options ?? "");
         for (const m of options.matchAll(/=(\S+)/g)) sent.push(m[1]);
         const fake = /FAKE\w\d/.exec(text)![0];
         expect(sent.some((value) => value.includes(fake))).toBe(true);
         const masked = withoutSecrets(postgresParametersWithoutSecrets(text));
         for (const f of text.match(/FAKE\w\d/g)!) {
            expect({ text, masked: masked.includes(f) }).toEqual({
               text,
               masked: false,
            });
         }
      }
   });

   it("masks a keyword-form options value with an escaped space", () => {
      expect(
         postgresParametersWithoutSecrets(
            `host=h options=-c\\ app.credential=${PW}`,
         ),
      ).toBe("host=h options=-c\\ app.credential=***");
   });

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

describe("a proxied Postgres connection's digest", () => {
   const proxied = (
      name: string,
      host: string,
      bastion: { host: string; port?: number } = {
         host: "bastion.example.invalid",
      },
   ): ApiConnection =>
      ({
         name,
         type: "postgres",
         postgresConnection: {
            host,
            port: 5432,
            databaseName: "sales",
            userName: "reader",
            password: PW,
         },
         proxy: {
            type: "ssh",
            ssh: {
               ...bastion,
               username: "tunnel",
               privateKey: "made-up-key",
            },
         },
      }) as ApiConnection;

   /** A tunnel endpoint on `port`, as openProxy hands one back; never dialed. */
   const endpoint = (port: number) => ({
      host: "127.0.0.1",
      port,
      close: async () => undefined,
      onClose: () => undefined,
   });

   it("names the database it reaches, not the tunnel: two opens on two ports agree", async () => {
      const assembled = assembleEnvironmentConnections(
         [proxied("pg_proxied", "db.example.invalid")],
         dir,
      );
      const m = assembled.metadata.get("pg_proxied")!;
      const first = buildProxiedPostgresConnection(m, endpoint(41001));
      const second = buildProxiedPostgresConnection(m, endpoint(52002));
      try {
         const digest = await first.getDigest();
         expect(await second.getDigest()).toBe(digest);
         // As the lookup serves it, and as the peer check reads it, with no
         // tunnel opened (the reader is given no lookup to open one with).
         expect(await applyConnectionFingerprint(first, m).getDigest()).toBe(
            digest,
         );
         expect(
            (await served([proxied("pg_proxied", "db.example.invalid")]))
               .pg_proxied,
         ).toBe(digest);
      } finally {
         await first.close().catch(() => undefined);
         await second.close().catch(() => undefined);
      }
   });

   it("moves when only the host does", async () => {
      const digests = await served([
         proxied("a", "db.example.invalid"),
         proxied("b", "db2.example.invalid"),
      ]);
      expect(digests.a).not.toBe(digests.b);
   });

   it("moves when only the bastion's host or SSH port does", async () => {
      const digests = await served([
         proxied("a", "db.example.invalid"),
         proxied("b", "db.example.invalid", {
            host: "bastion2.example.invalid",
         }),
         proxied("c", "db.example.invalid", {
            host: "bastion.example.invalid",
            port: 2222,
         }),
      ]);
      expect(new Set(Object.values(digests)).size).toBe(3);
   });
});
