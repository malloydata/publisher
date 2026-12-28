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
import type { Connection } from "@malloydata/malloy";
import { components } from "../../api";
import { UnknownConnectionKeys } from "../address/stored_identity";
import {
   configuredStoredIdentity,
   connectionStoredIdentity,
} from "../package/stored_address_port";
import {
   connectionAsConfigured,
   connectionTypeOf,
   managedSchemasOf,
   recordConnectionType,
} from "./connection_type";
import {
   applyConnectionFingerprint,
   buildDuckDBConnection,
   buildEnvironmentMalloyConfig,
   connectionDigestReaders,
} from "./connection";
import { assembleEnvironmentConnections } from "./connection_config";
import type { CoreConnectionEntry } from "./types";
import { installSettings } from "../../test_helpers/settings_env";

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
   // No project: its settings do not say what it reads.
   { name: "bq_no_project", type: "bigquery", bigqueryConnection: {} },
   {
      name: "ss",
      type: "sqlserver",
      sqlserverConnection: {
         server: "h",
         port: 1433,
         database: "d",
         user: "u",
         password: "p",
      },
   },
   // Malloy's own lookup fills in a port and an authentication; the
   // connection Publisher serves does not.
   {
      name: "ss_defaults",
      type: "sqlserver",
      sqlserverConnection: { server: "h", database: "d", user: "u" },
   },
   // No server: its settings do not say what it reads.
   {
      name: "ss_no_server",
      type: "sqlserver",
      sqlserverConnection: { database: "d", user: "u", password: "p" },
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

/**
 * A connection's cleanup, given at most `ms` to settle. Closing a DuckDB
 * connection whose attach is still dialing an unroutable catalog host can
 * hang past the test's budget; the cleanup checks nothing, so it is cut off
 * rather than left to time the test out.
 */
async function cleanup(
   settle: () => Promise<unknown>,
   ms = 5_000,
): Promise<void> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   await Promise.race([
      settle().catch(() => undefined),
      new Promise((resolve) => {
         timer = setTimeout(resolve, ms);
         timer.unref?.();
      }),
   ]);
   clearTimeout(timer);
}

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
         const readers = connectionDigestReaders(assembled, dir);
         const read = Object.fromEntries(
            await Promise.all(
               readers.map(async (r) => [r.name, await r.digest()] as const),
            ),
         );
         const liveDigests: Record<string, string> = {};
         for (const { name } of CONNECTIONS) {
            const m = assembled.metadata.get(name!)!;
            // A DuckDB-backed connection's live lookup opens it (its
            // attaches, MotherDuck's login): its live builder's digest, as
            // that lookup applies it, is read here without them.
            if (
               (assembled.pojo.connections[name!] as { is?: unknown }).is ===
               "duckdb"
            ) {
               const built = buildDuckDBConnection(
                  m,
                  assembled.pojo.connections[name!] as CoreConnectionEntry,
               );
               liveDigests[name!] = await applyConnectionFingerprint(
                  built,
                  m,
               ).getDigest();
               await cleanup(() => built.close());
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
         await cleanup(() => live.releaseConnections());
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("is one of the facts a connection's settings give as its lookup does, none opened", async () => {
      const { calls, spy } = stubSnowflakePool();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "as-configured-"));
      const tunneled = {
         ...CONNECTIONS[0],
         name: "pg_tunnel",
         proxy: {
            type: "ssh",
            ssh: { host: "bastion", port: 22, username: "u", privateKey: "k" },
         },
      } as ApiConnection;
      const all = [...CONNECTIONS, tunneled];
      const live = buildEnvironmentMalloyConfig(all, dir, false, {
         openProxy: (async () => ({
            host: "127.0.0.1",
            port: 6543,
            close: async () => undefined,
            onClose: () => undefined,
         })) as never,
      });
      const factsOf = async (connection: Connection) => ({
         dialect: connection.dialectName,
         type: connectionTypeOf(connection),
         managed: managedSchemasOf(connection),
         digest: await connection.getDigest(),
         stored: connectionStoredIdentity(
            connection.name,
            connection,
            new UnknownConnectionKeys(() => {}),
         ),
      });
      const create = spyOn(DuckDBInstance, "create");
      restore = () => {
         create.mockRestore();
         spy.mockRestore();
      };
      try {
         const configured = new Map<string, Connection>();
         for (const { name } of all) {
            const connection = await connectionAsConfigured(
               live.malloyConfig,
               name!,
            );
            expect(connection?.name).toBe(name!);
            configured.set(name!, connection!);
         }
         expect(create).not.toHaveBeenCalled();
         expect(calls).toEqual([{ min: 0 }]);
         // The same object each time: what is cached against it stays good.
         expect(await connectionAsConfigured(live.malloyConfig, "bq")).toBe(
            configured.get("bq")!,
         );
         expect(
            await connectionAsConfigured(live.malloyConfig, "nope"),
         ).toBeUndefined();
         // A lookup of the rest dials a host this spec does not have; their
         // digests are compared above.
         const opens = ["dk", "md", "az", "lake"];
         for (const { name } of all.filter((c) => !opens.includes(c.name!))) {
            const looked =
               await live.malloyConfig.connections.lookupConnection(name);
            expect(await factsOf(configured.get(name!)!)).toEqual(
               await factsOf(looked),
            );
         }
         expect(connectionTypeOf(configured.get("lake")!)).toBe("ducklake");
         expect(connectionTypeOf(configured.get("md")!)).toBe("motherduck");
      } finally {
         await cleanup(() => live.releaseConnections());
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("fails with the configured credentials masked when its driver does", async () => {
      const password = "hunter2-not-a-shape";
      const spy = spyOn(snowflakeSdk, "createPool").mockImplementation((() => {
         throw new Error(`cannot create a pool for u:${password}`);
      }) as never);
      restore = () => spy.mockRestore();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "as-configured-"));
      const live = buildEnvironmentMalloyConfig(
         [
            {
               name: "sf",
               type: "snowflake",
               snowflakeConnection: {
                  account: "a",
                  username: "u",
                  password,
                  warehouse: "w",
               },
            },
         ],
         dir,
      );
      try {
         const error = await connectionAsConfigured(
            live.malloyConfig,
            "sf",
         ).then(
            () => undefined,
            (e: unknown) => e as Error,
         );
         expect(error?.message).toContain("cannot create a pool for u:***");
         expect(error?.message).not.toContain(password);
      } finally {
         await cleanup(() => live.releaseConnections());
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
         );
         expect(typeof (await reader.digest())).toBe("string");
         // The reader's one pool, and it keeps no standing session: a pool
         // with a minimum starts that many logins as it is created.
         expect(calls).toEqual([{ min: 0 }]);
      } finally {
         await cleanup(() => live.releaseConnections());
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
         const readers = connectionDigestReaders(assembled, dir);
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

describe("a connection's stored identity read from its settings", () => {
   const unknownKeys = new UnknownConnectionKeys(() => {});

   /** Each connection's identity as a lookup builds it, attaching nothing. */
   async function lookedUp(
      connections: ApiConnection[],
      dir: string,
      live: ReturnType<typeof buildEnvironmentMalloyConfig>,
   ): Promise<Record<string, string>> {
      const assembled = assembleEnvironmentConnections(connections, dir);
      const identities: Record<string, string> = {};
      for (const name of connections.map((c) => c.name!)) {
         const metadata = assembled.metadata.get(name)!;
         const entry = assembled.pojo.connections[name] as CoreConnectionEntry;
         const duck = (entry as { is?: unknown }).is === "duckdb";
         const connection = duck
            ? applyConnectionFingerprint(
                 recordConnectionType(
                    buildDuckDBConnection(metadata, entry),
                    metadata.apiConnection.type,
                    { config: metadata.apiConnection },
                 ),
                 metadata,
              )
            : await live.malloyConfig.connections.lookupConnection(name);
         identities[name] = connectionStoredIdentity(
            name,
            connection,
            unknownKeys,
         );
         if (duck) await cleanup(() => connection.close());
      }
      return identities;
   }

   /** A config of `connections`, and what reads each identity from it. */
   function configured(connections: ApiConnection[]) {
      const { spy } = stubSnowflakePool();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "identity-"));
      const live = buildEnvironmentMalloyConfig(connections, dir);
      const read = async (extractBound: boolean) =>
         Object.fromEntries(
            await Promise.all(
               connections.map(async ({ name }) => [
                  name!,
                  await configuredStoredIdentity(live.malloyConfig, name!, {
                     unknownKeys,
                     extractBound,
                  }),
               ]),
            ),
         ) as Record<string, string | undefined>;
      const release = async () => {
         spy.mockRestore();
         await cleanup(() => live.releaseConnections());
         fs.rmSync(dir, { recursive: true, force: true });
      };
      return { dir, live, read, release };
   }

   it("is its lookup's for every driver, whatever the fingerprint, and opens no DuckDB", async () => {
      const { dir, live, read, release } = configured(CONNECTIONS);
      const create = spyOn(DuckDBInstance, "create");
      try {
         const identities = await read(false);
         const fingerprinted = buildEnvironmentMalloyConfig(
            CONNECTIONS.map((c) => ({ ...c, fingerprint: "host" })),
            dir,
         );
         for (const name of Object.keys(identities)) {
            expect(
               await configuredStoredIdentity(
                  fingerprinted.malloyConfig,
                  name,
                  { unknownKeys, extractBound: false },
               ),
            ).toBe(identities[name]);
         }
         expect(create).not.toHaveBeenCalled();
         create.mockRestore();
         expect(identities).toEqual(await lookedUp(CONNECTIONS, dir, live));
         await cleanup(() => fingerprinted.releaseConnections());
      } finally {
         create.mockRestore();
         await release();
      }
   });

   it("is never guessed for one extracts are declared into: its digest is its own", async () => {
      const { read, release } = configured(CONNECTIONS);
      try {
         const plain = await read(false);
         const bound = await read(true);
         const digests = Object.keys(plain).filter((name) =>
            plain[name]!.startsWith("digest:"),
         );
         expect(digests.length).toBeGreaterThan(0);
         expect(digests.length).toBeLessThan(CONNECTIONS.length);
         for (const name of Object.keys(plain)) {
            expect(bound[name]).toBe(
               digests.includes(name) ? undefined : plain[name],
            );
         }
      } finally {
         await release();
      }
   });

   it("is undefined for a connection its settings do not hold", async () => {
      const { live, release } = configured([]);
      try {
         expect(
            await configuredStoredIdentity(live.malloyConfig, "nope", {
               unknownKeys,
               extractBound: false,
            }),
         ).toBeUndefined();
      } finally {
         await release();
      }
   });
});
