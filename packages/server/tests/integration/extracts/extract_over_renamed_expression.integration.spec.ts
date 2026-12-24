// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extracts over a DuckDB `.sql()` source whose SELECT has an expression with
 * no alias, in a version captured by a release whose DuckDB named that column
 * otherwise (docs/inputs.md, "A contract captured by another release").
 *
 * This server publishes the package and builds both extracts. It is stopped,
 * the version's stored contract is given the names DuckDB 1.5.5 used, as one
 * published on 0.29.x holds, and a second server starts on the same root:
 *
 * - a source whose old column nothing names keeps answering, and so does the
 *   reader of an extract over it, which builds again;
 * - a source an extract copies whole, the old column included, is refused,
 *   and the extract's reader never answers with a column under another name.
 *
 * A server process over a DuckLake catalog in Postgres. Opt-in: set
 * PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may create and
 * drop databases on.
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

const MODEL = `source: free is duckdb.sql("""SELECT 1 AS id, trim(' a ')""") extend {
   measure: n is count()
}
#(extract) into="credible.free_x"
query: free_extract is free -> { select: id }
source: free_x is credible.table('free_x') extend { measure: n is count() }

source: used is duckdb.sql("""SELECT 2 AS id, trim(' b ')""") extend {
   measure: n is count()
}
#(extract) into="credible.used_x"
query: used_extract is used -> { select: * }
source: used_x is credible.table('used_x') extend { measure: n is count() }
`;

/** This DuckDB's names for the two expressions, and 1.5.5's. */
const NAMES = [" a ", " b "].map((text) => ({
   now: `"trim"('${text}')`,
   old: `main."trim"('${text}')`,
}));

describe.skipIf(!url)(
   "extracts over an expression another DuckDB named",
   () => {
      const catalogDb = `ren_expr_${Math.random().toString(36).slice(2, 8)}`;
      const cleanups: (() => void)[] = [];
      let admin: PostgresConnection;
      let config: unknown;
      let root: string;
      let server: SpawnedServer | undefined;

      const api = () =>
         `${server!.baseUrl}/api/v0/environments/e/packages/renamed`;

      async function start() {
         server = await spawnServer({ config, serverRoot: root });
         await server.waitUntilServing(200_000);
      }

      async function stop() {
         server!.proc.kill("SIGTERM");
         await server!.waitForExit();
      }

      async function answer(query: string) {
         const res = await fetch(`${api()}/models/m.malloy/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query, compactJson: true }),
         });
         const body = (await res.json()) as {
            result?: string;
            reason?: string;
            servedFrom?: string | null;
         };
         return res.status === 200
            ? {
                 status: 200,
                 rows: JSON.parse(String(body.result)) as unknown,
                 servedFrom: body.servedFrom,
              }
            : { status: res.status, reason: body.reason };
      }

      /** Build every extract; the sources that failed. */
      async function build(): Promise<(string | undefined)[]> {
         const res = await fetch(`${api()}/materializations`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ forceRefresh: true }),
         });
         expect(res.status).toBe(201);
         const { id } = (await res.json()) as { id: string };
         let run: {
            status?: string;
            manifest?: { failures?: Record<string, { sourceName?: string }> };
         } = {};
         await pollUntil(async () => {
            run = (await (
               await fetch(`${api()}/materializations/${id}`)
            ).json()) as typeof run;
            return [
               "MANIFEST_FILE_READY",
               "FAILED",
               "CANCELLED",
               "MANIFEST_FAILED",
            ].includes(String(run.status));
         }, 200_000);
         expect(run.status).toBe("MANIFEST_FILE_READY");
         return Object.values(run.manifest?.failures ?? {}).map(
            (f) => f.sourceName,
         );
      }

      /** Give the stored contract the names DuckDB 1.5.5 used. */
      async function captureAsBefore() {
         const instance = await DuckDBInstance.create(
            path.join(root, "publisher.db"),
         );
         const c = await instance.connect();
         try {
            const rows = (
               await c.runAndReadAll("SELECT contract FROM version_contracts")
            ).getRowObjects();
            expect(rows).toHaveLength(1);
            let contract = String(rows[0].contract);
            for (const { now, old } of NAMES) {
               const from = `"name":${JSON.stringify(now)}`;
               // A DuckDB that names it otherwise needs its name in NAMES.
               expect(contract).toContain(from);
               contract = contract.replaceAll(
                  from,
                  `"name":${JSON.stringify(old)}`,
               );
            }
            await c.run("UPDATE version_contracts SET contract = $1", [
               contract,
            ]);
         } finally {
            c.closeSync();
            instance.closeSync();
         }
      }

      async function refusedSources(): Promise<string[]> {
         const status = (await (
            await fetch(`${server!.baseUrl}/api/v0/status`)
         ).json()) as { degraded?: { refused: { source: string }[] }[] };
         return (status.degraded ?? [])
            .flatMap((d) => d.refused.map((r) => r.source))
            .sort();
      }

      beforeAll(async () => {
         const parsed = new URL(url!);
         const pg = {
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
         const [data, src, server_] = ["data", "src", "root"].map((d) =>
            tempDir(`ren-expr-${d}-`),
         );
         cleanups.push(data.cleanup, src.cleanup, server_.cleanup);
         root = server_.dir;
         const dataPath = data.dir + "/";
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`,
         );
         await w.run("CREATE SCHEMA lake.extracts");
         w.closeSync();
         instance.closeSync();
         fs.writeFileSync(path.join(src.dir, "m.malloy"), MODEL);
         fs.writeFileSync(
            path.join(src.dir, "publisher.json"),
            JSON.stringify({ name: "renamed", version: "1.0.0" }),
         );
         const ducklakeConnection = {
            catalog: { postgresConnection: { ...pg, databaseName: catalogDb } },
            storage: { bucketUrl: dataPath },
         };
         config = {
            frozenConfig: false,
            environments: [
               {
                  name: "e",
                  packages: [{ name: "renamed", location: src.dir }],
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
      });

      afterAll(async () => {
         await server?.stop();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         for (const c of cleanups) c();
      });

      it("keeps what does not use the old name, and refuses what copies it", async () => {
         const count = (source: string) =>
            answer(`run: ${source} -> { aggregate: n }`);
         const fromExtract = {
            status: 200,
            rows: [{ n: 1 }],
            servedFrom: "extract",
         };
         await start();
         expect(await build()).toEqual([]);
         expect(await count("free_x")).toEqual(fromExtract);
         expect(await count("used_x")).toEqual(fromExtract);
         await stop();
         await captureAsBefore();
         await start();

         // The check runs behind the load.
         await pollUntil(
            async () => (await refusedSources()).includes("used"),
            60_000,
         );
         const refused = await refusedSources();
         expect(refused).toContain("used");
         expect(refused).not.toContain("free");
         expect(refused).not.toContain("free_x");
         expect((await count("free")).status).toBe(200);
         expect(await count("used")).toEqual({
            status: 409,
            reason: "SOURCE_REFUSED",
         });

         const failed = await build();
         expect(await count("free_x")).toEqual(fromExtract);
         // The copy that holds the old column is not built under this
         // DuckDB's name for it.
         expect(failed).toEqual(["used_extract"]);
         const used = await count("used_x");
         expect(used.status === 409 || used.servedFrom === "extract").toBe(
            true,
         );
      });
   },
);
