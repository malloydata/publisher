// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extracts published, built and read on a real server, also across a time
 * their origin is down.
 *
 * A server process over a DuckLake catalog in Postgres (the managed database
 * and its storage destination) and a Postgres origin. Opt-in: set
 * PUBLISHER_TEST_POSTGRES_URL to a server the test may create databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as net from "net";
import * as path from "path";
import {
   pollUntil,
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(600_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";
const A_QUERY = `source: d is pg.table('public.orders')
query: q is d -> { select: id }
`;
type Json = Record<string, unknown>;

/** A relay to `host`:`port` on one local port, so an origin can go down and answer again. */
async function relayTo(host: string, port: number) {
   const open = new Set<net.Socket>();
   const relay = net.createServer((client) => {
      const origin = net.connect(port, host);
      for (const [from, to] of [
         [client, origin],
         [origin, client],
      ]) {
         open.add(from);
         from.on("error", () => to.destroy());
         from.on("close", () => {
            open.delete(from);
            to.destroy();
         });
         from.pipe(to);
      }
   });
   const listen = (at: number) =>
      new Promise<void>((resolve, reject) => {
         relay.once("error", reject);
         relay.listen(at, "127.0.0.1", () => {
            relay.off("error", reject);
            resolve();
         });
      });
   await listen(0);
   const local = (relay.address() as net.AddressInfo).port;
   const down = () =>
      new Promise<void>((resolve) => {
         relay.close(() => resolve());
         for (const socket of open) socket.destroy();
      });
   return { port: local, down, up: () => listen(local) };
}

describe.skipIf(!url)("an extract over a real origin, end to end", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `refused_alone_catalog_${token}`;
   const originDb = `refused_alone_origin_${token}`;
   let admin: PostgresConnection;
   let server: SpawnedServer;
   let origin: Awaited<ReturnType<typeof relayTo>>;
   /** Start a server, or the next one over the same root. */
   let start: () => Promise<void>;
   const cleanups: (() => void)[] = [];

   const packagesUrl = () =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages`;
   async function send(method: string, at: string, body?: unknown) {
      const res = await fetch(`${packagesUrl()}${at}`, {
         method,
         ...(body === undefined
            ? {}
            : {
                 headers: { "content-type": "application/json" },
                 body: JSON.stringify(body),
              }),
      });
      return { status: res.status, body: (await res.json()) as Json };
   }
   const query = (pkg: string, malloy: string) =>
      send("POST", `/${pkg}/models/m.malloy/query`, {
         query: malloy,
         compactJson: true,
      });

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      for (const db of [catalogDb, originDb]) {
         await admin.runSQL(`CREATE DATABASE ${db}`);
      }
      const seed = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${pg.userName}:${pg.password}@${pg.host}:${pg.port}/${originDb}`,
      });
      await seed.runSQL(
         "CREATE TABLE public.orders AS SELECT 1::bigint AS id, 'a'::text AS org",
      );
      await seed.close();
      origin = await relayTo(pg.host, pg.port);

      const data = tempDir("refused-alone-data-");
      cleanups.push(data.cleanup);
      const instance = await DuckDBInstance.create(":memory:");
      const lake = await instance.connect();
      await lake.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await lake.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${data.dir}/')`,
      );
      await lake.run("CREATE SCHEMA lake.extracts");
      lake.closeSync();
      instance.closeSync();

      // An environment with no package is not created.
      const first = writeSourcePackage("first");
      cleanups.push(first.cleanup);
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      const storage = { bucketUrl: `${data.dir}/` };
      const root = tempDir("refused-alone-root-");
      cleanups.push(root.cleanup);
      const config = {
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [{ name: "first", location: first.dir }],
               connections: [
                  {
                     name: "pg",
                     type: "postgres",
                     postgresConnection: {
                        ...pg,
                        host: "127.0.0.1",
                        port: origin.port,
                        databaseName: originDb,
                     },
                  },
                  {
                     name: "credible",
                     type: "ducklake",
                     managed: true,
                     ducklakeConnection: { catalog, storage },
                  },
               ],
               storageDestinations: [
                  {
                     name: "credible",
                     type: "ducklake",
                     ducklakeConnection: {
                        catalog,
                        storage,
                        destinationSchema: "extracts",
                     },
                  },
               ],
            },
         ],
      };
      start = async () => {
         server = await spawnServer({ serverRoot: root.dir, config });
         await server.waitUntilServing();
      };
      await start();
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.down();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   async function publish(pkg: string, files: Record<string, string>) {
      const source = tempDir(`refused-alone-${pkg}-`);
      cleanups.push(source.cleanup);
      for (const [name, text] of Object.entries({
         ...files,
         "publisher.json": JSON.stringify({ name: pkg, version: "1.0.0" }),
      })) {
         fs.writeFileSync(path.join(source.dir, name), text);
      }
      const published = await send("POST", "", {
         name: pkg,
         location: source.dir,
      });
      expect([published.status, published.body.message]).toEqual([
         200,
         undefined,
      ]);
   }

   /** Run every source of `pkg`, and the entries the run wrote. */
   async function runOf(pkg: string) {
      const created = await send("POST", `/${pkg}/materializations`, {});
      expect(created.status).toBe(201);
      let run: Json = {};
      await pollUntil(async () => {
         run = (
            await send(
               "GET",
               `/${pkg}/materializations/${String(created.body.id)}`,
            )
         ).body;
         return /FILE_READY|FAILED|CANCELLED/.test(String(run.status));
      }, 240_000);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const { entries } = run.manifest as {
         entries: Record<string, { sourceName: string }>;
      };
      return entries;
   }

   it("keeps the copy of a stored source's default, and no other's, in a load while the origin is down, and builds it after the next", async () => {
      await publish("outage", {
         "m.malloy": `##! experimental { persistence parameters }
source: raw is pg.table('public.orders')
#(materialize)
source: s(who::string is 'a') is raw extend { where: org = who }
#(extract) into="credible.same"
query: same is s(who is 'a') -> { select: id }
source: reads_same is same extend { dimension: next is id + 1 }
#(extract) into="credible.other"
query: other is s(who is 'b') -> { select: id }
source: reads_other is other extend { dimension: next is id + 1 }
`,
      });
      const built = async () =>
         Object.values(await runOf("outage"))
            .map((e) => e.sourceName)
            .sort();
      const reads = async () => {
         let same = await query(
            "outage",
            "run: reads_same -> { select: next }",
         );
         // Right after a start its extracts may not be planned yet.
         for (let i = 0; i < 60 && same.status === 503; i++) {
            await new Promise((resolve) => setTimeout(resolve, 1000));
            same = await query("outage", "run: reads_same -> { select: next }");
         }
         expect([same.status, same.body.result, same.body.servedFrom]).toEqual([
            200,
            '[{"next":2}]',
            "extract",
         ]);
         const other = await query(
            "outage",
            "run: reads_other -> { select: next }",
         );
         expect([other.status, other.body.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
         expect(JSON.stringify(other.body)).toContain(
            "extract-upstream-refused",
         );
      };
      const again = async () => {
         server.proc.kill("SIGTERM");
         await server.waitForExit();
         await start();
      };
      expect(await built()).toEqual(["s", "same"]);
      await reads();

      await origin.down();
      await again();
      await reads();
      await origin.up();
      await reads();
      const reloaded = await send("GET", "/outage?reload=true");
      expect([reloaded.status, reloaded.body.reloadMode]).toEqual([
         200,
         "unchanged",
      ]);
      await reads();
      await again();
      await reads();
      expect(await built()).toEqual(["s", "same"]);
      await reads();
   });

   it("builds an extract over a source that a file imports", async () => {
      await publish("as_live", {
         "a.malloy": `${A_QUERY}source: s is q -> { select: id }
`,
         "m.malloy": `import { s } from "a.malloy"
source: d is pg.sql("SELECT 7::bigint AS id")
#(extract) into="credible.t"
query: t is s -> { select: id }
query: live is s -> { select: id }
`,
      });
      const { warnings } = (await send("GET", "/as_live")).body;
      expect(JSON.stringify(warnings ?? [])).not.toContain("extract-refused");
      const entries = await runOf("as_live");
      expect(Object.values(entries).map((e) => e.sourceName)).toEqual(["t"]);
      for (const [reader, servedFrom] of [
         ["t", "extract"],
         ["live", null],
      ]) {
         const answer = await query("as_live", `run: ${reader}`);
         expect([answer.status, answer.body.result]).toEqual([
            200,
            '[{"id":1}]',
         ]);
         expect(answer.body.servedFrom).toBe(servedFrom);
      }
   });
});
