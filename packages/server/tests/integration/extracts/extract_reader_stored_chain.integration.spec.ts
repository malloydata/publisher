// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Stored sources chained over an extract's reader, on a real server: a
 * `#(materialize)` base over the reader and an extension that persists by its
 * own `persist` are refused as `materialize-not-built` (reason
 * `extract_reader_stored`); an extension that
 * writes only `#@ name=` over that base is refused as `upstream_unread`,
 * since its build would read the base's generation-less extract address,
 * which no build writes. None is ever built, a reload plans none of them,
 * and every one answers from the extract's current generation, never from
 * the origin, before and after a refresh.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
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
import * as path from "path";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);
const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";
const PKG = "chain";

const MODEL = `##! experimental.persistence
#(extract) into="credible.st_q" freshness.window="1h"
query: st_q is pg.table('public.orders') -> { select: id, name, amount }
source: st_reader is st_q extend { measure: revenue is amount.sum() }

#(materialize)
source: pbase is st_reader -> { select: id, name, amount }

#@ name="pext_t"
source: pext is pbase extend { measure: total is amount.sum() }

#(materialize) name="pctl_t"
source: pctl is pbase extend { measure: total is amount.sum() }
`;

const SOURCES = ["st_reader", "pbase", "pext", "pctl"] as const;

describe.skipIf(!url)("stored sources chained over an extract's reader", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `chain_catalog_${token}`;
   const originDb = `chain_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   let server: SpawnedServer;
   const api = () =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}`;

   /** Run a standalone build and wait for it to settle. */
   async function build(): Promise<{
      status: string;
      entries: { sourceName?: string; physicalTableName?: string }[];
   }> {
      const res = await fetch(`${api()}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: "{}",
      });
      expect(res.status).toBe(201);
      const created = (await res.json()) as { id: string };
      let settled: Record<string, unknown> = {};
      await pollUntil(async () => {
         settled = (await (
            await fetch(`${api()}/materializations/${created.id}`)
         ).json()) as Record<string, unknown>;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(String(settled.status));
      }, 240_000);
      const manifest = settled.manifest as
         | { entries?: Record<string, { sourceName?: string }> }
         | undefined;
      return {
         status: String(settled.status),
         entries: Object.values(manifest?.entries ?? {}),
      };
   }

   /** Each source's total and count, and the generation that answered it. */
   async function answers(): Promise<Record<string, unknown>> {
      const out: Record<string, unknown> = {};
      for (const s of SOURCES) {
         const res = await fetch(`${api()}/models/m.malloy/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
               query: `run: ${s} -> { aggregate: v is amount.sum(), c is count() }`,
               compactJson: true,
            }),
         });
         const body = (await res.json()) as {
            result?: string;
            path?: {
               servedBy?: {
                  kind?: string;
                  extracts?: { generation: number }[];
               };
            };
         };
         out[s] = [
            res.status,
            res.status === 200 ? JSON.parse(String(body.result)) : body,
            body.path?.servedBy?.kind,
            body.path?.servedBy?.extracts?.map((e) => e.generation),
         ];
      }
      return out;
   }

   async function refusals(): Promise<{
      warnings: [string?, string?, string?][];
      deprecated: string[];
      planned: string[];
      pext: string;
   }> {
      const pkg = (await (await fetch(api())).json()) as {
         warnings?: {
            subject?: string;
            code?: string;
            reason?: string;
            message?: string;
         }[];
      };
      const plan = (await (await fetch(`${api()}/build-plan`)).json()) as {
         sources?: Record<string, unknown>;
      };
      // `#(materialize)` on a source warns `deprecated-persist`, and a keyed one
      // `deprecated-persist-keys`; they are read apart from the refusals.
      const isDeprecation = (code?: string) =>
         code === "deprecated-persist" || code === "deprecated-persist-keys";
      const deprecated = (pkg.warnings ?? [])
         .filter((w) => isDeprecation(w.code))
         .map((w) => w.subject ?? "")
         .sort();
      const warnings = (pkg.warnings ?? [])
         .filter((w) => w.subject && SOURCES.includes(w.subject as never))
         .filter((w) => !isDeprecation(w.code))
         .map(
            (w) => [w.subject, w.code, w.reason] as [string?, string?, string?],
         )
         .sort();
      return {
         warnings,
         deprecated,
         planned: Object.keys(plan.sources ?? {}).sort(),
         pext:
            (pkg.warnings ?? []).find(
               (w) =>
                  w.subject === "pext" && w.code === "materialize-not-built",
            )?.message ?? "",
      };
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${originDb}`);
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, name text, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 'a', 10.00), (2, 'b', 20.00)",
      );
      const data = tempDir("chain-data-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      await w.run("CREATE SCHEMA credible.extracts");
      w.closeSync();
      instance.closeSync();
      const dir = tempDir("chain-pkg-");
      cleanups.push(dir.cleanup);
      fs.writeFileSync(path.join(dir.dir, "m.malloy"), MODEL);
      fs.writeFileSync(
         path.join(dir.dir, "publisher.json"),
         JSON.stringify({ name: PKG, version: "0.0.1" }),
      );
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: PKG, location: dir.dir }],
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: originDb },
                     },
                     {
                        name: "credible",
                        type: "ducklake",
                        managed: true,
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        name: "credible",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                           destinationSchema: "extracts",
                        },
                     },
                  ],
               },
            ],
         },
         env: { PUBLISHER_WATCH: ENV },
      });
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const c of cleanups) c();
   });

   it("refuses each stored source alone, builds only the extract, and answers every source from its current generation", async () => {
      const expected = {
         warnings: [
            // `#(materialize)` on a source is `#(materialize)`'s synonym.
            ["pbase", "materialize-not-built", "extract_reader_stored"],
            ["pctl", "materialize-not-built", "extract_reader_stored"],
            ["pext", "materialize-not-built", "upstream_unread"],
         ],
         deprecated: ["pbase", "pctl", "pext"],
         planned: ["st_q@m.malloy"],
      };
      const atLoad = await refusals();
      expect(atLoad).toMatchObject(expected);
      expect(atLoad.pext).toContain(
         "an extract's address, which no build writes (a reader reads the extract's bound generation), so its table is never built",
      );
      expect(atLoad.pext).not.toContain("reload");

      const first = await build();
      expect([first.status, first.entries.map((e) => e.sourceName)]).toEqual([
         "MANIFEST_FILE_READY",
         ["st_q"],
      ]);
      // A reload plans none of them: the refusals are what they were.
      const reloaded = await fetch(`${api()}?reload=true`);
      expect(reloaded.status).toBe(200);
      await reloaded.body?.cancel();
      expect(await refusals()).toMatchObject(expected);

      const second = await build();
      expect(second.entries.map((e) => e.sourceName)).toEqual(["st_q"]);
      await pollUntil(
         async () =>
            JSON.stringify((await answers()).st_reader).includes("[2]"),
         30_000,
      );
      const before = await answers();
      for (const s of SOURCES) {
         expect([s, before[s]]).toEqual([
            s,
            [200, [{ v: 30, c: 2 }], "extract", [2]],
         ]);
      }

      await origin.runSQL("INSERT INTO public.orders VALUES (3, 'c', 1000.00)");
      const third = await build();
      expect(third.entries.map((e) => e.sourceName)).toEqual(["st_q"]);
      await pollUntil(
         async () =>
            JSON.stringify((await answers()).st_reader).includes("[3]"),
         30_000,
      );
      const after = await answers();
      for (const s of SOURCES) {
         expect([s, after[s]]).toEqual([
            s,
            [200, [{ v: 1030, c: 3 }], "extract", [3]],
         ]);
      }
      expect(await refusals()).toMatchObject(expected);
   });
});
