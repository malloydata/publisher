// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a server answers while the Postgres of its managed DuckLake catalog
 * cannot be reached: from its start on, and once it already served. An extract
 * answers 503 `EXTRACT_CATALOG_UNREADABLE`; a stored table of a package with
 * no extract, and a live query on the database's own table, 502
 * `CONNECTION_FAILED`. Each answers again, on the same process, once the
 * catalog is back.
 *
 * A real server over a published version. Its catalog is reached through a TCP
 * relay that the spec closes and opens. Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as net from "net";
import {
   getFreePort,
   pollUntil,
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const STORED_MODEL = `#(materialize)
source: kept is credible.table('amounts') -> { group_by: id; aggregate: total is amount.sum() }
source: amounts is credible.table('amounts') extend { measure: s is amount.sum() }
`;
const MODEL = `#(extract) into="credible.down_orders"
query: copied is duckdb.sql("SELECT 1 AS id, 10 AS amount UNION ALL SELECT 2, 20") -> { select: id, amount }
source: reader is copied extend { measure: revenue is amount.sum() }

${STORED_MODEL}`;
const EXTRACT = "run: reader -> { aggregate: revenue }";
const STORED = "run: kept -> { aggregate: s is total.sum() }";
const LIVE = "run: amounts -> { aggregate: s }";

/** A relay to `target` on a port of its own, closed and opened again there. */
class Relay {
   private readonly sockets = new Set<net.Socket>();
   private server: net.Server | undefined;

   constructor(
      readonly port: number,
      private readonly target: { host: string; port: number },
   ) {}

   async open(): Promise<void> {
      if (this.server) return;
      const server = net.createServer((client) => {
         const upstream = net.connect(this.target.port, this.target.host);
         for (const [from, to] of [
            [client, upstream],
            [upstream, client],
         ]) {
            this.sockets.add(from);
            from.pipe(to);
            from.on("error", () => to.destroy());
            from.on("close", () => {
               this.sockets.delete(from);
               to.destroy();
            });
         }
      });
      await new Promise<void>((resolve, reject) => {
         server.once("error", reject);
         server.listen(this.port, "127.0.0.1", () => resolve());
      });
      this.server = server;
   }

   /** Ends every connection; a new one is refused. */
   async close(): Promise<void> {
      const closed = new Promise<void>((resolve) =>
         this.server ? this.server.close(() => resolve()) : resolve(),
      );
      for (const socket of this.sockets) socket.destroy();
      this.server = undefined;
      await closed;
   }
}

describe.skipIf(!url)("a managed database whose Postgres is down", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_down_catalog_${token}`;
   const lake = tempDir("extract-down-lake-");
   const root = tempDir("extract-down-root-");
   const packages = {
      down: writeSourcePackage("down", { "m.malloy": MODEL }),
      plain: writeSourcePackage("plain", { "m.malloy": STORED_MODEL }),
   };
   let admin: PostgresConnection;
   let relay: Relay;
   let config: unknown;
   let server: SpawnedServer | undefined;

   const stop = async () => {
      server?.proc.kill("SIGTERM");
      await server?.waitForExit(60_000);
      server = undefined;
   };
   const start = async () => {
      await stop();
      server = await spawnServer({ config, serverRoot: root.dir });
      await server.waitUntilServing(120_000);
   };
   const post = async (route: string, body: unknown) =>
      fetch(`${server!.baseUrl}/api/v0/environments/e/packages/${route}`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
   const ask = async (query: string, name = "down") => {
      const res = await post(`${name}/models/m.malloy/query`, {
         query,
         compactJson: true,
      });
      const text = await res.text();
      const { result, reason, servedFrom, message } = JSON.parse(
         text,
      ) as Record<string, unknown>;
      return res.status === 200
         ? { result, servedFrom }
         : {
              status: res.status,
              reason,
              retryAfter: res.headers.get("retry-after"),
              message,
           };
   };
   /** A run of everything in package `name`: how it ended, and what it says of a retry for each failure. */
   const build = async (name: string) => {
      const res = await post(`${name}/materializations`, {
         forceRefresh: true,
      });
      const { id } = (await res.json()) as { id: string };
      const run = await pollFor(
         async () =>
            (await (
               await fetch(
                  `${server!.baseUrl}/api/v0/environments/e/packages/${name}/materializations/${id}`,
               )
            ).json()) as {
               status: string;
               metadata?: { errorRetryable?: boolean };
            },
         ({ status }) => TERMINAL_STATUSES.includes(status),
         "the build did not settle",
         120_000,
      );
      return { status: run.status, retry: run.metadata?.errorRetryable };
   };
   const FROM_EXTRACT = {
      result: '[{"revenue":30}]',
      servedFrom: "extract",
   };
   const FROM_TABLE = { result: '[{"s":12}]', servedFrom: "database" };
   const FROM_LIVE = { result: '[{"s":12}]', servedFrom: null };
   const UP = [FROM_EXTRACT, FROM_TABLE, FROM_LIVE, FROM_TABLE, FROM_LIVE];
   const EXTRACT_DOWN = {
      status: 503,
      reason: "EXTRACT_CATALOG_UNREADABLE",
      retryAfter: "5",
      message:
         "This cannot be read now: the catalog of the managed database 'credible' could not be read. Retry shortly",
   };
   const TABLE_DOWN = {
      status: 502,
      reason: "CONNECTION_FAILED",
      retryAfter: null,
      message:
         "The database connection is down: the database could not be reached, so the query did not run.",
   };
   /** Of a query on `source`, whose tables have not been read since the start. */
   const unread = (source: string) => ({
      status: 503,
      reason: "INPUT_CHECK_PENDING",
      retryAfter: "60",
      message: `Source ${source} cannot answer yet: the last check of something it reads got no answer from its database. It is tried again by the first query after a minute. The server's log names it and the reason.`,
   });
   type Down = typeof TABLE_DOWN | typeof EXTRACT_DOWN;
   /**
    * Each query, asked twice: a first failure decides nothing for the next.
    * `beside` and `alone` are the answers of a stored table and of a live
    * query: beside an extract, whose binding checks their statements once its
    * catalog was attached, and in the package with none.
    */
   const down = async (beside: [Down, Down], alone: [Down, Down]) => {
      for (const again of [false, true]) {
         expect([
            again,
            await ask(EXTRACT),
            await ask(STORED),
            await ask(LIVE),
            await ask(STORED, "plain"),
            await ask(LIVE, "plain"),
         ]).toEqual([again, EXTRACT_DOWN, ...beside, ...alone]);
      }
   };
   /** A build is a failure to retry, never a refusal. */
   const noneBuilt = async () => {
      for (const name of Object.keys(packages)) {
         expect([name, await build(name)]).toEqual([
            name,
            { status: "FAILED", retry: true },
         ]);
      }
   };
   /** Each answers again, with no restart. */
   const recovered = async () => {
      let last: unknown;
      await pollUntil(
         async () => {
            last = [
               await ask(EXTRACT),
               await ask(STORED),
               await ask(LIVE),
               await ask(STORED, "plain"),
               await ask(LIVE, "plain"),
            ];
            return Bun.deepEquals(last, UP);
         },
         150_000,
         1_000,
      );
      expect(last).toEqual(UP);
   };

   beforeAll(async () => {
      admin = new PostgresConnection({
         name: "admin",
         connectionString: url!,
      });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      const parsed = new URL(url!);
      relay = new Relay(await getFreePort(), {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
      });
      await relay.open();
      const pg = {
         host: "127.0.0.1",
         port: relay.port,
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
         databaseName: catalogDb,
      };
      const storage = { bucketUrl: `${lake.dir}/` };
      const instance = await DuckDBInstance.create(":memory:");
      const host = await instance.connect();
      try {
         await host.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await host.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${storage.bucketUrl}')`,
         );
         await host.run("CREATE SCHEMA credible.extracts");
         await host.run(
            "CREATE TABLE credible.main.amounts AS SELECT * FROM (VALUES (1, 5), (2, 7)) AS t(id, amount)",
         );
      } finally {
         host.closeSync();
         instance.closeSync();
      }
      const ducklakeConnection = {
         catalog: { postgresConnection: pg },
         storage,
      };
      config = {
         environments: [
            {
               name: "e",
               packages: Object.entries(packages).map(([name, { dir }]) => ({
                  name,
                  location: dir,
               })),
               connections: [
                  {
                     name: "credible",
                     type: "ducklake",
                     managed: true,
                     ducklakeConnection,
                  },
               ],
               storageDestinations: [
                  {
                     name: "credible",
                     type: "ducklake",
                     ducklakeConnection: {
                        ...ducklakeConnection,
                        destinationSchema: "extracts",
                     },
                  },
               ],
            },
         ],
      };
      await start();
      for (const name of Object.keys(packages)) {
         expect(await build(name)).toEqual({
            status: "MANIFEST_FILE_READY",
            retry: undefined,
         });
      }
      await recovered();
      await stop();
   }, 300_000);

   afterAll(async () => {
      await server?.stop();
      await relay?.close();
      await admin
         ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
         .catch(() => undefined);
      await admin?.close().catch(() => undefined);
      for (const { cleanup } of Object.values(packages)) cleanup();
      root.cleanup();
      lake.cleanup();
   }, 60_000);

   it("says to retry when it was down at the start, and answers once it is back", async () => {
      await relay.close();
      await start();
      const pending: [Down, Down] = [unread("kept"), unread("amounts")];
      await down(pending, pending);
      await noneBuilt();
      await relay.open();
      await recovered();
   }, 300_000);

   it("says the same when it goes down after it answered, and answers once it is back", async () => {
      await relay.open();
      await start();
      await recovered();
      await relay.close();
      await down([EXTRACT_DOWN, EXTRACT_DOWN], [TABLE_DOWN, TABLE_DOWN]);
      await noneBuilt();
      await relay.open();
      await recovered();
   }, 300_000);
});
