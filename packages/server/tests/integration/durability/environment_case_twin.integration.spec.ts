// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `DELETE /api/v0/environments/{name}` of one of two environments whose names
 * differ only in letter case and which share one folder (as macOS and Windows
 * make them; a link makes them so on a case-sensitive file system), on a real
 * server: the other answers from its own files, its stored table and its
 * extract during the delete, after it, and after a restart, with the
 * scheduler on.
 *
 * On a `publisher.db` catalog always; on a Postgres catalog, and with an
 * extract, when PUBLISHER_TEST_POSTGRES_URL names a server the test may create
 * databases on.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Client } from "pg";
import {
   pollUntil,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import {
   boot,
   get,
   json,
   post,
   query,
   runOnDuckDbFile,
   settle,
   stopCleanly,
   writeFiles,
} from "./helpers";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const cleanups: (() => unknown)[] = [];
let server: SpawnedServer | undefined;

afterEach(async () => {
   await server?.stop();
   server = undefined;
   for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** Run `sql` in a Postgres database, dropped after the test when `drop` names it. */
async function onPostgres(url: string, sql: string, drop?: string) {
   const client = new Client({ connectionString: url });
   await client.connect();
   try {
      return await client.query(sql);
   } finally {
      await client.end();
      if (drop) {
         cleanups.push(() =>
            onPostgres(url, `DROP DATABASE IF EXISTS ${drop} WITH (FORCE)`),
         );
      }
   }
}

async function newDatabase(prefix: string): Promise<URL> {
   const name = `${prefix}_${Date.now()}`;
   await onPostgres(PG_URL!, `CREATE DATABASE ${name}`, name);
   const url = new URL(PG_URL!);
   url.pathname = `/${name}`;
   return url;
}

/** A DuckLake on Postgres that both environments write extracts into. */
async function lake(root: string) {
   const url = await newDatabase("case_twin_lake");
   const bucketUrl = path.join(root, "lake-data") + "/";
   fs.mkdirSync(bucketUrl);
   const pg = {
      host: url.hostname,
      port: Number(url.port || 5432),
      userName: decodeURIComponent(url.username),
      password: decodeURIComponent(url.password) || "unused",
      databaseName: url.pathname.slice(1),
   };
   await runOnDuckDbFile(
      ":memory:",
      `INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;
       ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${pg.databaseName} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${bucketUrl}');
       CREATE SCHEMA lake.materialized;`,
   );
   const ducklakeConnection = {
      catalog: { postgresConnection: pg },
      storage: { bucketUrl },
   };
   return {
      connection: {
         name: "lake",
         type: "ducklake",
         managed: true,
         ducklakeConnection,
      },
      destination: {
         name: "lake",
         type: "ducklake",
         ducklakeConnection: {
            ...ducklakeConnection,
            destinationSchema: "materialized",
         },
      },
   };
}

const api = (environment: string, rest = "") =>
   `/api/v0/environments/${environment}${rest}`;

/** Publish `pkg`, whose every source answers `n`. */
async function publish(
   root: string,
   environment: string,
   pkg: string,
   n: number,
   extract: boolean,
): Promise<void> {
   const location = writeFiles(path.join(root, "src", `${pkg}-${n}`), {
      "publisher.json": JSON.stringify({
         name: pkg,
         version: `${n}.0.0`,
         materialization: { schedule: "0 5 1 1 *" },
      }),
      "model.malloy": [
         "##! experimental.persistence",
         `source: base is file_${n}.sql("SELECT ${n} AS n")`,
         "#(materialize)",
         "source: kept is base -> { group_by: n }",
         ...(extract
            ? [
                 '#(extract) into="lake.copied"',
                 `query: copied is duckdb.sql("SELECT ${n} AS n") -> { group_by: n }`,
              ]
            : []),
         "",
      ].join("\n"),
   });
   const reply = await post(server!, api(environment, "/packages"), {
      name: pkg,
      location,
   });
   expect(reply).toMatchObject({ status: 200 });
}

async function start(root: string, env: Record<string, string>) {
   server = await boot(root, { env });
   expect(await settle(server)).toMatchObject({ state: "ready" });
   return server;
}

async function build(environment: string, pkg: string): Promise<void> {
   const runs = api(environment, `/packages/${pkg}/materializations`);
   const started = await post(server!, runs, {});
   expect(started.status).toBeLessThan(300);
   let run: { status?: string } = {};
   await pollUntil(async () => {
      run = (await get(server!, `${runs}/${started.body.id}`)).body;
      return !["PENDING", "RUNNING"].includes(run.status ?? "PENDING")
         ? ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(run.status!)
         : false;
   }, 90_000);
   expect(run).toMatchObject({ status: "MANIFEST_FILE_READY" });
}

/** What `run:` gives and where it was served from. */
async function ask(environment: string, pkg: string, run: string) {
   const reply = await post(
      server!,
      api(environment, `/packages/${pkg}/models/model.malloy/query`),
      { query: run, compactJson: true },
   );
   return reply.status === 200
      ? [JSON.parse(reply.body.result), reply.body.servedFrom ?? null]
      : reply;
}

const KEPT = "run: kept -> { select: n }";
const COPIED = "run: copied";

describe.each([
   ["publisher.db", "sales", "Sales"],
   ["publisher.db", "Sales", "sales"],
   ["postgres", "sales", "Sales"],
   ["postgres", "Sales", "sales"],
] as const)("with the catalog in %s, deleting %s", (catalog, gone, kept) => {
   it.skipIf(catalog === "postgres" && !PG_URL)(
      "leaves the other answering, through a restart",
      async () => {
         const { dir, cleanup } = tempDir("case-twin-");
         cleanups.push(cleanup);
         const root = fs.realpathSync(dir);
         const store =
            catalog === "postgres"
               ? await newDatabase("case_twin_store")
               : undefined;
         const env = {
            PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true",
            ...(store && {
               PUBLISHER_STORE_BACKEND: "postgres",
               PUBLISHER_STORE_POSTGRES_URL: store.toString(),
            }),
         };
         const extracts = PG_URL ? await lake(root) : undefined;
         fs.writeFileSync(
            path.join(root, "publisher.config.json"),
            JSON.stringify({ frozenConfig: false, environments: [] }),
         );

         // `sales` is made under another name, empty, and renamed in the
         // store, since a create refuses it beside `Sales`.
         await start(root, env);
         const settingsOf = (n: number) => ({
            connections: [
               {
                  // Two environments never open one DuckDB file, which is
                  // named after its connection.
                  name: `file_${n}`,
                  type: "duckdb",
                  duckdbConnection: { setupSQL: "SELECT 1;" },
               },
               ...(extracts ? [extracts.connection] : []),
            ],
            ...(extracts
               ? { storageDestinations: [extracts.destination] }
               : {}),
         });
         for (const made of [
            { name: "Sales", ...settingsOf(1) },
            { name: "twin", connections: [] },
         ]) {
            const reply = await post(server!, "/api/v0/environments", made);
            expect(reply.status).toBe(200);
         }
         await publish(root, "Sales", "both", 1, !!extracts);
         await publish(root, "Sales", "upper", 1, false);
         await stopCleanly(server!);
         const data = path.join(root, "publisher_data");
         fs.rmSync(path.join(data, "twin"), { recursive: true, force: true });
         const shared = path.join(data, "sales");
         if (!fs.existsSync(shared)) {
            fs.symlinkSync(path.join(data, "Sales"), shared);
         }
         const rename = `UPDATE environments SET name = 'sales', path = '${shared}' WHERE name = 'twin'`;
         if (store) await onPostgres(store.toString(), rename);
         else await runOnDuckDbFile(path.join(root, "publisher.db"), rename);

         await start(root, env);
         const patched = await fetch(`${server!.baseUrl}${api("sales")}`, {
            method: "PATCH",
            headers: json,
            body: JSON.stringify({ name: "sales", ...settingsOf(2) }),
         });
         expect(patched.status).toBe(200);
         await publish(root, "sales", "both", 2, !!extracts);
         await publish(root, "sales", "lower", 2, false);
         await stopCleanly(server!);
         // A publish into a folder the other's rows own takes that folder's
         // files away: put back, as that environment's next load would.
         fs.cpSync(
            path.join(root, "src", "both-1"),
            path.join(data, "Sales", "both", "1.0.0"),
            { recursive: true },
         );
         fs.rmSync(path.join(root, "src"), { recursive: true });

         // The pair starts, says what to do, and builds its tables.
         await start(root, env);
         expect(server!.output()).toContain(
            "Delete one of the two by its exact name",
         );
         const n = { Sales: 1, sales: 2 };
         const own = { Sales: "upper", sales: "lower" };
         for (const name of ["Sales", "sales"] as const) {
            await build(name, "both");
            await build(name, own[name]);
         }
         const expected: [string, string, unknown][] = [
            ["both", KEPT, [[{ n: n[kept] }], "database"]],
            [own[kept], KEPT, [[{ n: n[kept] }], "database"]],
            ...(extracts
               ? [
                    ["both", COPIED, [[{ n: n[kept] }], "extract"]] as [
                       string,
                       string,
                       unknown,
                    ],
                 ]
               : []),
         ];
         const answersAsBefore = async () => {
            for (const [pkg, run, answer] of expected) {
               expect([pkg, run, await ask(kept, pkg, run)]).toEqual([
                  pkg,
                  run,
                  answer,
               ]);
            }
         };
         await answersAsBefore();

         let deleted = false;
         const asking = (async () => {
            while (!deleted) await answersAsBefore();
         })();
         const reply = await fetch(`${server!.baseUrl}${api(gone)}`, {
            method: "DELETE",
         });
         deleted = true;
         await asking;
         expect([reply.status, await reply.json()]).toMatchObject([
            200,
            { name: gone },
         ]);
         for (let starts = 0; starts < 2; starts++) {
            if (starts > 0) {
               await stopCleanly(server!);
               await start(root, env);
               expect(server!.output()).not.toContain(
                  "names differ only in letter case",
               );
            }
            const listed = (await get(server!, "/api/v0/environments")).body;
            expect(listed.map((e: { name: string }) => e.name)).not.toContain(
               gone,
            );
            expect((await get(server!, api(gone))).status).toBe(404);
            expect(
               (await query(server!, gone, "both", "model.malloy", KEPT))
                  .status,
            ).toBe(404);
            await answersAsBefore();
         }
         // A build of the one left still finds and replaces its own table.
         await build(kept, "both");
         await answersAsBefore();
      },
      300_000,
   );
});
