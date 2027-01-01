// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over BigQuery whose connection is edited to lead to another project: a run
 * plans it again, over the table that its name leads to now, and builds nothing of it
 * until the project is set back, whether or not the server refuses on drift.
 *
 * A server process over a DuckLake catalog in Postgres and a BigQuery on this machine.
 * The destination's schema is left out of the catalog: a run that may build fails there,
 * before it reads BigQuery's rows, which only the real one could give. Opt-in: set
 * PUBLISHER_TEST_POSTGRES_URL to a server the test may create databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   type BigQueryOverHttp,
   bigQueryOverHttp,
} from "../../../src/test_helpers/bigquery_over_http";
import {
   pollUntil,
   type SpawnedServer,
   spawnServer,
   tempDir,
   writeSourcePackage,
} from "../../harness/spawn_server";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
type Json = Record<string, unknown>;

const connectionOf = (defaultProjectId: string) => ({
   name: "bq",
   type: "bigquery",
   bigqueryConnection: { defaultProjectId },
});
// Quoted with a dot: an extract has to name its table in three parts, and BigQuery's
// client puts the project before one of two.
const MODEL = `#(extract) into="credible.users_x"
source: users_x is bq.table('d.\`us.ers\`') -> { select: id }
`;
const ENDED = ["MANIFEST_FILE_READY", "MANIFEST_FAILED", "FAILED", "CANCELLED"];

describe.skipIf(!url).each(["true", "false"])(
   "an extract whose name leads to another project, refuseOnDrift=%s",
   (refuseOnDrift) => {
      const catalogDb = `led_elsewhere_${Math.random().toString(36).slice(2, 8)}`;
      const cleanups: (() => void)[] = [];
      const temp = (prefix: string) => {
         const made = tempDir(`led-elsewhere-${prefix}-`);
         cleanups.push(made.cleanup);
         return made.dir;
      };
      let bigQuery: BigQueryOverHttp;
      let admin: PostgresConnection;
      let server: SpawnedServer;

      async function send(method: string, at: string, body?: unknown) {
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/e${at}`,
            {
               method,
               ...(body !== undefined && {
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify(body),
               }),
            },
         );
         const text = await res.text();
         return {
            status: res.status,
            body: (text ? JSON.parse(text) : {}) as Json,
         };
      }

      /** Why a run of the package built no extract: one line for each. */
      async function failuresOfRun(): Promise<Json[]> {
         const at = "/packages/led/materializations";
         const made = await send("POST", `${at}?versionId=1.0.0`, {});
         expect([made.status, made.body.message]).toEqual([201, undefined]);
         let run: Json = {};
         const isEnded = await pollUntil(async () => {
            run = (await send("GET", `${at}/${made.body.id}`)).body;
            return ENDED.includes(String(run.status));
         }, 60_000);
         expect(isEnded).toBe(true);
         const { failures = {} } = (run.manifest ?? {}) as {
            failures?: Record<string, Json>;
         };
         return Object.values(failures);
      }

      const lead = async (project: string) => {
         const { status } = await send(
            "PATCH",
            "/connections/bq",
            connectionOf(project),
         );
         expect(status).toBe(200);
      };

      beforeAll(async () => {
         bigQuery = bigQueryOverHttp(["p-1.d.us.ers", "q-1.d.us.ers"]);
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
         const data = `${temp("data")}/`;
         const ducklake = {
            catalog: { postgresConnection: { ...pg, databaseName: catalogDb } },
            storage: { bucketUrl: data },
         };
         const lake = await DuckDBInstance.create(":memory:");
         const session = await lake.connect();
         await session.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await session.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${data}')`,
         );
         session.closeSync();
         lake.closeSync();
         // An environment with no package is not created.
         const first = writeSourcePackage("first");
         cleanups.push(first.cleanup);
         const location = temp("package");
         fs.writeFileSync(path.join(location, "m.malloy"), MODEL);
         fs.writeFileSync(
            path.join(location, "publisher.json"),
            JSON.stringify({ name: "led", version: "1.0.0" }),
         );
         server = await spawnServer({
            serverRoot: temp("root"),
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: "e",
                     packages: [{ name: "first", location: first.dir }],
                     connections: [
                        connectionOf("p-1"),
                        {
                           name: "credible",
                           type: "ducklake",
                           managed: true,
                           ducklakeConnection: ducklake,
                        },
                     ],
                     storageDestinations: [
                        {
                           name: "credible",
                           type: "ducklake",
                           ducklakeConnection: {
                              ...ducklake,
                              destinationSchema: "extracts",
                           },
                        },
                     ],
                  },
               ],
            },
            env: {
               BIGQUERY_EMULATOR_HOST: bigQuery.host,
               PUBLISHER_REFUSE_ON_DRIFT: refuseOnDrift,
            },
            preload: path.join(
               import.meta.dir,
               "preload",
               "bigquery_without_credential.ts",
            ),
         });
         await server.waitUntilServing();
         const { status, body } = await send("POST", "/packages", {
            name: "led",
            location,
         });
         expect([status, body.message]).toEqual([200, undefined]);
      }, 120_000);

      afterAll(async () => {
         await server?.stop();
         bigQuery?.stop();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         for (const cleanup of cleanups) cleanup();
      });

      it("builds nothing until the project is set back", async () => {
         const mayBuild = [
            { reason: expect.stringContaining("has no schema by that name") },
         ];
         expect(await failuresOfRun()).toMatchObject(mayBuild);

         await lead("q-1");
         expect(await failuresOfRun()).toMatchObject([
            {
               code: "source_refused",
               reason: expect.stringContaining("leads to another table now"),
            },
         ]);

         await lead("p-1");
         expect(await failuresOfRun()).toMatchObject(mayBuild);
         expect(bigQuery.ran).toEqual([]);
      }, 200_000);
   },
);
