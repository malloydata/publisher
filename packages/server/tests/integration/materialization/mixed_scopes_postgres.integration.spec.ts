// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two versions of one package that declare different `materialization.scope`s,
 * on a real server: a table stored in Postgres, a table stored in a managed
 * database, and an incremental extract of one address both versions declare.
 * Neither version's builds, archive, delete or reclaim changes what the other
 * answers, whichever is `latest`, and a restart changes nothing.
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
const V1 = "1.0.0";
const V2 = "2.0.0";
type Scope = "version" | "package";

const model = (
   target: string,
) => `#(extract) into="credible.${target}" freshness.window="100h" refresh="incremental" watermark="updated_at"
query: orders_extract is pg.table('public.orders') -> { select: id, updated_at }

source: copied is credible.table('${target}') extend { measure: n is count() }

#(materialize)
source: in_pg is pg.table('public.orders') -> { aggregate: n is count() }

#(materialize) name="named_${target}"
source: named is pg.table('public.orders') -> { aggregate: n is count() }

#(materialize) refresh="incremental" watermark="updated_at"
source: grown is pg.table('public.orders') -> { select: id, updated_at }

#(materialize)
source: in_lake is credible.table('amounts') -> { aggregate: n is count() }
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: { entries?: Record<string, Record<string, unknown>> };
}

describe.skipIf(!url)(
   "versions that declare different scopes, on Postgres",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const catalogDb = `mixed_scopes_catalog_${token}`;
      const originDb = `mixed_scopes_origin_${token}`;
      let admin: PostgresConnection;
      let origin: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      const cleanups: (() => void)[] = [];
      let root: string;
      let dataPath: string;
      let server: SpawnedServer;
      let seed: string;
      let rows = 2;

      async function start(): Promise<void> {
         const catalog = {
            postgresConnection: { ...pg, databaseName: catalogDb },
         };
         server = await spawnServer({
            serverRoot: root,
            config: {
               frozenConfig: false,
               versionPromotion: "explicit",
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: "seed", location: seed }],
                     connections: [
                        {
                           name: "pg",
                           type: "postgres",
                           postgresConnection: {
                              ...pg,
                              databaseName: originDb,
                           },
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
                              destinationSchema: "materialized",
                           },
                        },
                     ],
                  },
               ],
            } as never,
         });
         await server.waitUntilServing(150_000);
      }

      async function restart(): Promise<void> {
         await server.stop();
         await start();
      }

      async function call(method: string, target: string, body?: unknown) {
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV}/packages${target}`,
            {
               method,
               ...(body !== undefined
                  ? {
                       headers: { "content-type": "application/json" },
                       body: JSON.stringify(body),
                    }
                  : {}),
            },
         );
         const text = await res.text();
         return {
            status: res.status,
            body: (text ? JSON.parse(text) : {}) as Record<string, unknown>,
         };
      }

      async function ok(method: string, target: string, body?: unknown) {
         const answer = await call(method, target, body);
         expect([
            Math.floor(answer.status / 100),
            answer.body.message ?? null,
         ]).toEqual([2, null]);
         return answer.body;
      }

      async function publish(pkg: string, version: string, scope: Scope) {
         const dir = tempDir(`mixed-scopes-${pkg}-${version}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, "m.malloy"), model(pkg));
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name: pkg, version, materialization: { scope } }),
         );
         await ok("POST", "", { name: pkg, location: dir.dir });
      }

      async function build(
         pkg: string,
         versionId: string,
         body = {},
      ): Promise<Run> {
         const { id } = await ok("POST", `/${pkg}/materializations`, {
            versionId,
            ...body,
         });
         let run: Run | undefined;
         await pollUntil(async () => {
            run = (await call(
               "GET",
               `/${pkg}/materializations/${String(id)}?versionId=${versionId}`,
            ).then((r) => r.body)) as unknown as Run;
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               run.status,
            );
         }, 200_000);
         expect([run!.status, run!.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         expect(Object.keys(run!.manifest?.entries ?? {}).length).toBe(5);
         return run!;
      }

      /** What a version answers of its extract and its two stored tables. */
      async function answers(
         pkg: string,
         versionId: string,
      ): Promise<unknown[]> {
         const found: unknown[] = [];
         for (const query of [
            "run: copied -> { aggregate: n }",
            "run: in_pg -> { select: n }",
            "run: in_lake -> { select: n }",
            "run: named -> { select: n }",
            "run: grown -> { aggregate: n is count() }",
         ]) {
            const { status, body } = await call(
               "POST",
               `/${pkg}/models/m.malloy/query`,
               { query, compactJson: true, versionId },
            );
            const served = body.servedFrom ?? null;
            found.push(
               status === 200
                  ? [
                       (JSON.parse(String(body.result)) as { n: number }[])[0]
                          .n,
                       served,
                    ]
                  : [status, body.reason ?? body.message],
            );
         }
         return found;
      }
      const built = (n: number) => [
         [n, "extract"],
         [n, "database"],
         [n, "database"],
         [n, "database"],
         [n, "database"],
      ];

      async function withLake(sql: string): Promise<void> {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         try {
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            await w.run(
               `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
            );
            await w.run(sql);
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      }

      /** One more row at every origin, so each build is told apart by its count. */
      async function addRow(): Promise<number> {
         rows += 1;
         const day = `2026-01-01 00:${String(rows).padStart(2, "0")}:00`;
         await origin.runSQL(
            `INSERT INTO public.orders VALUES (${rows}, '${day}')`,
         );
         await withLake(`INSERT INTO credible.main.amounts VALUES (${rows})`);
         return rows;
      }

      const pgTables = async () =>
         (
            await origin.runSQL(
               // The connection reads each row's `row` column.
               "SELECT row_to_json(t) AS row FROM (SELECT table_name FROM information_schema.tables WHERE table_schema = 'public') t",
            )
         ).rows.map((r) => String(r.table_name));
      const tableNames = (run: Run) =>
         Object.values(run.manifest!.entries!).map((e) =>
            String(e.physicalTableName),
         );

      beforeAll(async () => {
         const parsed = new URL(url!);
         pg = {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
         };
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
         await admin.runSQL(`CREATE DATABASE ${originDb}`);
         origin = new PostgresConnection({
            name: "seed",
            connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
         });
         await origin.runSQL(
            "CREATE TABLE public.orders (id bigint primary key, updated_at timestamp)",
         );
         await origin.runSQL(
            "INSERT INTO public.orders VALUES (1, '2026-01-01 00:01:00'), (2, '2026-01-01 00:02:00')",
         );
         const data = tempDir("mixed-scopes-data-");
         const serverRoot = tempDir("mixed-scopes-root-");
         cleanups.push(data.cleanup, serverRoot.cleanup);
         dataPath = data.dir + "/";
         root = serverRoot.dir;
         // An environment is configured with at least one package.
         const seeded = tempDir("mixed-scopes-seed-");
         cleanups.push(seeded.cleanup);
         seed = seeded.dir;
         fs.writeFileSync(
            path.join(seed, "publisher.json"),
            JSON.stringify({ name: "seed", version: "1.0.0" }),
         );
         await withLake(
            "CREATE SCHEMA credible.materialized; CREATE TABLE credible.main.amounts (id BIGINT); INSERT INTO credible.main.amounts VALUES (1), (2);",
         );
         await start();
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
         for (const cleanup of cleanups) cleanup();
      });

      for (const [s1, s2] of [
         ["package", "version"],
         ["version", "package"],
      ] as [Scope, Scope][]) {
         for (const latest of [V1, V2, null]) {
            for (const gone of [V1, V2]) {
               // latest is never archived: the other one goes.
               if (gone === latest) continue;
               it(`${V1} "${s1}", ${V2} "${s2}", latest ${latest}, ${gone} goes`, async () => {
                  const pkg = `p_${s1}_${latest ?? "none"}_${gone}`.replaceAll(
                     ".",
                     "",
                  );
                  await publish(pkg, V1, s1);
                  await publish(pkg, V2, s2);
                  const n1 = rows;
                  const r1 = await build(pkg, V1);
                  expect(await answers(pkg, V1)).toEqual(built(n1));
                  const n2 = await addRow();
                  const r2 = await build(pkg, V2);
                  expect([
                     await answers(pkg, V1),
                     await answers(pkg, V2),
                  ]).toEqual([built(n1), built(n2)]);
                  expect(
                     tableNames(r1).filter((t) => tableNames(r2).includes(t)),
                  ).toEqual([]);

                  if (latest)
                     await ok("PUT", `/${pkg}/latest`, { version: latest });
                  const stay = gone === V1 ? V2 : V1;
                  // The one that stays builds again, twice, over the other's.
                  const n3 = await addRow();
                  // Extends the extract and the incremental table, and carries the rest.
                  await build(pkg, stay);
                  const stayed = built(stay === V1 ? n1 : n2);
                  expect(await answers(pkg, stay)).toEqual([
                     [n3, "extract"],
                     ...stayed.slice(1, 4),
                     [n3, "database"],
                  ]);
                  const n4 = await addRow();
                  const newest = await build(pkg, stay, { forceRefresh: true });
                  const goneAnswers = built(gone === V1 ? n1 : n2);
                  expect([
                     await answers(pkg, stay),
                     await answers(pkg, gone),
                  ]).toEqual([built(n4), goneAnswers]);
                  await restart();
                  expect([
                     await answers(pkg, stay),
                     await answers(pkg, gone),
                  ]).toEqual([built(n4), goneAnswers]);

                  await ok("PATCH", `/${pkg}/versions/${gone}`, {
                     archived: true,
                  });
                  const goneRun = gone === V1 ? r1 : r2;
                  const goneScope = gone === V1 ? s1 : s2;
                  const goneInPg = async () =>
                     (await pgTables()).filter((t) =>
                        tableNames(goneRun).includes(t),
                     );
                  if (goneScope === "version") {
                     expect(
                        await pollUntil(
                           async () => (await goneInPg()).length === 0,
                           60_000,
                        ),
                     ).toBe(true);
                  }
                  expect(await answers(pkg, stay)).toEqual(built(n4));
                  await restart();
                  expect(await answers(pkg, stay)).toEqual(built(n4));
                  const present = await pgTables();
                  expect(
                     tableNames(newest).filter((t) => present.includes(t))
                        .length,
                  ).toBe(3);

                  await ok("DELETE", `/${pkg}/versions/${gone}`);
                  await Bun.sleep(1500);
                  expect((await goneInPg()).length).toBe(
                     goneScope === "version" ? 0 : 3,
                  );
                  expect(await answers(pkg, stay)).toEqual(built(n4));
                  const n5 = await addRow();
                  await build(pkg, stay, { forceRefresh: true });
                  expect(await answers(pkg, stay)).toEqual(built(n5));
               });
            }
         }
      }
   },
);
