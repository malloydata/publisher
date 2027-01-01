// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A query that compares text, over a table stored in a managed DuckLake
 * database, in a package that also declares an extract, on a real server.
 * The package reads the database through its own view of it, which Publisher
 * asks nothing: a bind reads the database's `COLLATE` definitions on the
 * managed connection and the default collation of the destination's
 * session. While both say that text is compared by bytes the stored table
 * answers; once a view, a macro or a view over a macro in the database names
 * `COLLATE`, the next bind's read says so and the query is answered live.
 * The same with the storage destination named as the managed connection is,
 * and named apart from it.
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
const PKG = "texts";
const VERSION = "1.0.0";

const MODEL = `#(extract) into="credible.copied" freshness.window="100h"
query: orders_extract is pg.table('public.orders') -> { select: id }

source: copied is credible.table('copied') extend { measure: n is count() }

#(materialize)
source: labels is credible.table('labels') -> { select: label }
`;

/** Compares text three ways: a filter, a grouping and an ordering. */
const TEXT_QUERY =
   "run: labels -> { where: label != 'A'; group_by: label; order_by: label }";

for (const destination of ["credible", "store"]) {
   describe.skipIf(!url)(
      `a text query over a managed database's stored table, its storage destination named ${destination}`,
      () => {
         const token = Math.random().toString(36).slice(2, 8);
         const catalogDb = `managed_text_catalog_${token}`;
         const originDb = `managed_text_origin_${token}`;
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
                              name: destination,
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

         /** A statement on the catalog from outside the server, as its owner runs one. */
         async function onLake(...statements: string[]): Promise<void> {
            const instance = await DuckDBInstance.create(":memory:");
            const w = await instance.connect();
            try {
               await w.run(
                  "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
               );
               await w.run(
                  `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
               );
               for (const sql of statements) await w.run(sql);
            } finally {
               w.closeSync();
               instance.closeSync();
            }
         }

         /** What answers the text query, and its rows, after the server's next start reads the database again. */
         async function afterNextBind(): Promise<[unknown, string[]]> {
            await server.stop();
            await start();
            const { status, body } = await call(
               "POST",
               `/${PKG}/models/m.malloy/query`,
               { query: TEXT_QUERY, compactJson: true, versionId: VERSION },
            );
            expect([status, body.message ?? null]).toEqual([200, null]);
            const { servedBy } = body.path as { servedBy: { kind: string } };
            return [
               servedBy.kind,
               (JSON.parse(String(body.result)) as { label: string }[]).map(
                  ({ label }) => label,
               ),
            ];
         }
         // Compared by bytes, as the stored table and this database both compare.
         const STORED: [unknown, string[]] = ["materialized", ["a", "b"]];
         const LIVE: [unknown, string[]] = ["live", ["a", "b"]];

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
            await origin.runSQL("CREATE TABLE public.orders (id bigint)");
            await origin.runSQL("INSERT INTO public.orders VALUES (1), (2)");
            const data = tempDir("managed-text-data-");
            const serverRoot = tempDir("managed-text-root-");
            const seeded = tempDir("managed-text-seed-");
            const pkg = tempDir("managed-text-pkg-");
            cleanups.push(
               data.cleanup,
               serverRoot.cleanup,
               seeded.cleanup,
               pkg.cleanup,
            );
            dataPath = data.dir + "/";
            root = serverRoot.dir;
            // An environment is configured with at least one package.
            seed = seeded.dir;
            fs.writeFileSync(
               path.join(seed, "publisher.json"),
               JSON.stringify({ name: "seed", version: "1.0.0" }),
            );
            await onLake(
               "CREATE SCHEMA credible.materialized",
               "CREATE TABLE credible.main.labels (label VARCHAR)",
               "INSERT INTO credible.main.labels VALUES ('a'), ('A'), ('b')",
            );
            await start();
            fs.writeFileSync(path.join(pkg.dir, "m.malloy"), MODEL);
            fs.writeFileSync(
               path.join(pkg.dir, "publisher.json"),
               JSON.stringify({ name: PKG, version: VERSION }),
            );
            await ok("POST", "", { name: PKG, location: pkg.dir });
            const { id } = await ok("POST", `/${PKG}/materializations`, {
               versionId: VERSION,
            });
            let run: { status?: string; error?: string | null } = {};
            await pollUntil(async () => {
               run = (
                  await call(
                     "GET",
                     `/${PKG}/materializations/${String(id)}?versionId=${VERSION}`,
                  )
               ).body;
               return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
                  String(run.status),
               );
            }, 200_000);
            expect([run.status, run.error ?? null]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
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

         it("is answered from the table while nothing in the database names COLLATE", async () => {
            expect(await afterNextBind()).toEqual(STORED);
         });

         it("is answered live once a view names COLLATE, and from the table once it is gone", async () => {
            await onLake(
               "CREATE VIEW credible.main.labels_ci AS SELECT label COLLATE NOCASE AS label FROM credible.main.labels",
            );
            expect(await afterNextBind()).toEqual(LIVE);
            await onLake("DROP VIEW credible.main.labels_ci");
            expect(await afterNextBind()).toEqual(STORED);
         });

         it("is answered live once a macro names COLLATE, with a view over it too, and from the table once both are gone", async () => {
            await onLake(
               "CREATE MACRO credible.main.ci(x) AS x::VARCHAR COLLATE NOCASE",
            );
            expect(await afterNextBind()).toEqual(LIVE);
            // The view's own text names no COLLATE.
            await onLake(
               "CREATE VIEW credible.main.labels_m AS SELECT credible.main.ci(label) AS label FROM credible.main.labels",
            );
            expect(await afterNextBind()).toEqual(LIVE);
            await onLake(
               "DROP VIEW credible.main.labels_m",
               "DROP MACRO credible.main.ci",
            );
            expect(await afterNextBind()).toEqual(STORED);
         });
      },
   );
}
