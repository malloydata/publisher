// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection's digest, read for connection_digest_peers.ts without opening
 * the connection (`connectionDigestReaders`), is the digest the live lookup
 * resolves for it: a change to a live builder that moves its digest fails
 * here. And reading it opens nothing: a Snowflake reader's pool starts no
 * session, so no login is attempted, and no DuckDB-backed reader opens an
 * instance, so MotherDuck is never logged in to and no file is locked.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { DuckDBInstance } from "@duckdb/node-api";
import snowflakeSdk from "snowflake-sdk";
import { components } from "../api";
import {
   buildDuckDBConnection,
   buildEnvironmentMalloyConfig,
   connectionDigestReaders,
} from "./connection";
import { assembleEnvironmentConnections } from "./connection_config";
import type { CoreConnectionEntry } from "./dialects";
import { installSettings } from "../test_helpers/settings_env";

type ApiConnection = components["schemas"]["Connection"];

const CONNECTIONS: ApiConnection[] = [
   {
      name: "pg",
      type: "postgres",
      postgresConnection: {
         host: "h",
         port: 5432,
         databaseName: "d",
         userName: "u",
         password: "p",
      },
   },
   {
      name: "pg_string",
      type: "postgres",
      postgresConnection: { connectionString: "postgres://u:p@h:5432/d" },
   },
   {
      name: "bq",
      type: "bigquery",
      bigqueryConnection: { defaultProjectId: "p" },
   },
   {
      name: "tr",
      type: "trino",
      trinoConnection: {
         server: "http://t",
         port: 8080,
         catalog: "c",
         schema: "s",
         user: "u",
      },
   },
   {
      name: "my",
      type: "mysql",
      mysqlConnection: {
         host: "h",
         port: 3306,
         database: "d",
         user: "u",
         password: "p",
      },
   },
   {
      name: "sf",
      type: "snowflake",
      snowflakeConnection: {
         account: "a",
         username: "u",
         password: "p",
         warehouse: "w",
         database: "d",
         schema: "s",
      },
   },
   {
      name: "dbx",
      type: "databricks",
      databricksConnection: {
         host: "h",
         path: "/p",
         token: "t",
         defaultCatalog: "c",
         defaultSchema: "s",
      },
   },
   {
      name: "dk",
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
                  password: "p",
               },
            },
         ],
      },
   },
   {
      name: "md",
      type: "motherduck",
      motherduckConnection: { database: "db", accessToken: "bogus" },
   },
   {
      name: "dk_setup",
      type: "duckdb",
      duckdbConnection: { setupSQL: "SET threads = 1" },
   },
   {
      name: "az",
      type: "duckdb",
      duckdbConnection: {
         attachedDatabases: [
            {
               name: "az_files",
               type: "azure",
               azureConnection: {
                  authType: "sas_token",
                  sasUrl: "https://acct.blob.core.windows.net/c/f.parquet?sv=x",
               },
            },
         ],
      },
   },
   {
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: "10.255.255.1",
               port: 5432,
               databaseName: "x",
               userName: "u",
               password: "p",
            },
         },
         storage: { bucketUrl: "s3://b/lake" },
      },
   },
] as ApiConnection[];

/** A Snowflake pool that never logs in: what each test stubs the SDK with. */
function stubSnowflakePool() {
   const calls: { min: unknown }[] = [];
   const spy = spyOn(snowflakeSdk, "createPool").mockImplementation(((
      _options: unknown,
      poolOptions: { min?: unknown },
   ) => {
      calls.push({ min: poolOptions?.min });
      return {
         drain: async () => undefined,
         clear: async () => undefined,
         use: async () => {
            throw new Error("no session in this spec");
         },
         size: 0,
      };
   }) as never);
   return { calls, spy };
}

let restore: (() => void) | undefined;
afterEach(() => restore?.());

// `dk_setup` carries a setupSQL, which a deployment must allow.
let restoreSettings: (() => void) | undefined;
beforeAll(() => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});
afterAll(() => restoreSettings?.());

describe("a connection's digest read without opening it", () => {
   it("equals the live lookup's for every driver", async () => {
      const { spy } = stubSnowflakePool();
      restore = () => spy.mockRestore();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "digest-readers-"));
      const live = buildEnvironmentMalloyConfig(CONNECTIONS, dir);
      const assembled = assembleEnvironmentConnections(CONNECTIONS, dir);
      try {
         const readers = connectionDigestReaders(
            assembled,
            dir,
            live.malloyConfig,
         );
         const read = Object.fromEntries(
            await Promise.all(
               readers.map(async (r) => [r.name, await r.digest()] as const),
            ),
         );
         const liveDigests: Record<string, string> = {};
         for (const { name } of CONNECTIONS) {
            const m = assembled.metadata.get(name!)!;
            // A DuckDB-backed connection's live lookup opens it (its
            // attaches, MotherDuck's login): its live builder's digest,
            // which that lookup returns, is read here without them.
            if (
               (assembled.pojo.connections[name!] as { is?: unknown }).is ===
               "duckdb"
            ) {
               const built = buildDuckDBConnection(
                  m,
                  assembled.pojo.connections[name!] as CoreConnectionEntry,
               );
               liveDigests[name!] = await built.getDigest();
               await built.close().catch(() => undefined);
               continue;
            }
            const connection =
               await live.malloyConfig.connections.lookupConnection(name);
            liveDigests[name!] = await connection.getDigest();
         }
         expect(read).toEqual(liveDigests);
         expect(Object.keys(read).sort()).toEqual(
            CONNECTIONS.map((c) => c.name!).sort(),
         );
      } finally {
         await live.releaseConnections();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("opens no DuckDB file: a file-backed connection's digest is read without creating its database", async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "digest-readers-"));
      const filed: ApiConnection[] = [
         {
            name: "filedb",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1;" },
         } as ApiConnection,
      ];
      const assembled = assembleEnvironmentConnections(filed, dir);
      const live = buildEnvironmentMalloyConfig(filed, dir);
      try {
         const [reader] = connectionDigestReaders(
            assembled,
            dir,
            live.malloyConfig,
         );
         const digest = await reader!.digest();
         // An open would have created the database file; the read did not.
         expect(
            fs.readdirSync(dir).filter((f) => f.includes("duckdb")),
         ).toEqual([]);
         // And it is the digest the live builder resolves.
         const built = buildDuckDBConnection(
            assembled.metadata.get("filedb")!,
            assembled.pojo.connections["filedb"] as CoreConnectionEntry,
         );
         expect(digest).toBe(await built.getDigest());
         await built.close().catch(() => undefined);
      } finally {
         await live.releaseConnections();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("opens no Snowflake session: its reader's pool keeps none", async () => {
      const { calls, spy } = stubSnowflakePool();
      restore = () => spy.mockRestore();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "digest-readers-"));
      const sf = CONNECTIONS.filter((c) => c.type === "snowflake");
      const live = buildEnvironmentMalloyConfig(sf, dir);
      try {
         const [reader] = connectionDigestReaders(
            assembleEnvironmentConnections(sf, dir),
            dir,
            live.malloyConfig,
         );
         expect(typeof (await reader.digest())).toBe("string");
         // The reader's one pool, and it keeps no standing session: a pool
         // with a minimum starts that many logins as it is created.
         expect(calls).toEqual([{ min: 0 }]);
      } finally {
         await live.releaseConnections();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("opens no DuckDB instance: MotherDuck is never logged in to, no file is locked", async () => {
      // db-duckdb's constructor opens its database; for MotherDuck that is
      // the extension load and a login with the token, which took longer
      // than the digest read's timeout on the macOS runners.
      const create = spyOn(DuckDBInstance, "create");
      restore = () => create.mockRestore();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "digest-readers-"));
      const duck: ApiConnection[] = [
         ...CONNECTIONS.filter((c) =>
            ["dk", "md", "dk_setup", "az", "lake"].includes(c.name!),
         ),
      ];
      const assembled = assembleEnvironmentConnections(duck, dir);
      try {
         const readers = connectionDigestReaders(
            assembled,
            dir,
            undefined as never,
         );
         const digests = await Promise.all(readers.map((r) => r.digest()));
         expect(readers.map((r) => r.name).sort()).toEqual(
            duck.map((c) => c.name!).sort(),
         );
         for (const d of digests) expect(d).toMatch(/\S/);
         expect(create).not.toHaveBeenCalled();
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
