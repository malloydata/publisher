// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a server answers while the Postgres of its managed DuckLake catalog
 * cannot be reached: from its start on, and once it already served. An extract
 * answers 503 `EXTRACT_CATALOG_UNREADABLE`, and it and a stored table in the
 * same database answer again, on the same process, once the catalog is back.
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
const MODEL = `#(extract) into="credible.down_orders"
query: copied is duckdb.sql("SELECT 1 AS id, 10 AS amount UNION ALL SELECT 2, 20") -> { select: id, amount }
source: reader is copied extend { measure: revenue is amount.sum() }

#(materialize)
source: kept is credible.table('amounts') -> { group_by: id; aggregate: total is amount.sum() }
`;
const EXTRACT = "run: reader -> { aggregate: revenue }";
const STORED = "run: kept -> { aggregate: s is total.sum() }";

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

describe.skipIf(!url)("an extract whose catalog's database is down", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_down_catalog_${token}`;
   const lake = tempDir("extract-down-lake-");
   const root = tempDir("extract-down-root-");
   const pkg = writeSourcePackage("down", { "m.malloy": MODEL });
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
      fetch(`${server!.baseUrl}/api/v0/environments/e/packages/down${route}`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
   const ask = async (query: string) => {
      const res = await post("/models/m.malloy/query", {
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
   const FROM_EXTRACT = { result: '[{"revenue":30}]', servedFrom: "extract" };
   const FROM_TABLE = { result: '[{"s":12}]', servedFrom: "database" };
   const EXTRACT_DOWN = {
      status: 503,
      reason: "EXTRACT_CATALOG_UNREADABLE",
      retryAfter: "5",
      message:
         "This cannot be read now: the catalog of the managed database 'credible' could not be read. Retry shortly",
   };
   /** Both answer again within a minute, with no restart. */
   const recovered = async () => {
      let last: unknown;
      await pollUntil(
         async () => {
            last = [await ask(EXTRACT), await ask(STORED)];
            return Bun.deepEquals(last, [FROM_EXTRACT, FROM_TABLE]);
         },
         90_000,
         1_000,
      );
      expect(last).toEqual([FROM_EXTRACT, FROM_TABLE]);
   };

   beforeAll(async () => {
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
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
               packages: [{ name: "down", location: pkg.dir }],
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
      const { id } = (await (
         await post("/materializations", { forceRefresh: true })
      ).json()) as { id: string };
      const run = await pollFor(
         async () =>
            (await (
               await fetch(
                  `${server!.baseUrl}/api/v0/environments/e/packages/down/materializations/${id}`,
               )
            ).json()) as { status: string },
         ({ status }) => TERMINAL_STATUSES.includes(status),
         "the build did not settle",
         120_000,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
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
      pkg.cleanup();
      root.cleanup();
      lake.cleanup();
   }, 60_000);

   it("says to retry when it was down at the start, and answers once it is back", async () => {
      await relay.close();
      await start();
      expect([await ask(EXTRACT), await ask(EXTRACT)]).toEqual([
         EXTRACT_DOWN,
         EXTRACT_DOWN,
      ]);
      await relay.open();
      await recovered();
   }, 300_000);

   it("says the same when it goes down after it answered, and answers once it is back", async () => {
      await relay.open();
      await start();
      await recovered();
      await relay.close();
      expect([await ask(EXTRACT), await ask(EXTRACT)]).toEqual([
         EXTRACT_DOWN,
         EXTRACT_DOWN,
      ]);
      await relay.open();
      await recovered();
   }, 300_000);
});
