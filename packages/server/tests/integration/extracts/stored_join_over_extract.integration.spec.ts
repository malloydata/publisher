// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source that joins an extract fails to load with Malloy's own
 * cross-connection diagnostic, so no served copy ever holds a join across
 * connections: a stored table is read on its source's own connection, and an
 * extract on its managed catalog's, and Malloy refuses the join between them
 * when it compiles the author's file. The served copy has no path for such a
 * join, and this pins why it needs none.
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
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);
const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";
const PKG = "xc";

const MODEL = `##! experimental.persistence
#(extract) into="credible.d_q"
source: d_q is pg.table('public.orders') -> { select: id, name, amount }

#(materialize)
source: kept is pg.table('public.orders') extend { primary_key: id }

source: kept_x is kept extend {
  join_one: o is d_q on id = o.id
  measure: n is o.count()
}
`;

const REFUSAL =
   "Cannot join 'o', which is on connection 'credible', into a source on connection 'pg'";

describe.skipIf(!url)("a stored source joining an extract", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `xc_catalog_${token}`;
   const originDb = `xc_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   let server: SpawnedServer;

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
      const data = tempDir("xc-data-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const lake = await instance.connect();
      await lake.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await lake.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      await lake.run("CREATE SCHEMA credible.extracts");
      lake.closeSync();
      instance.closeSync();
      const pkg = tempDir("xc-pkg-");
      cleanups.push(pkg.cleanup);
      fs.writeFileSync(path.join(pkg.dir, "m.malloy"), MODEL);
      fs.writeFileSync(
         path.join(pkg.dir, "publisher.json"),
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
                  packages: [{ name: PKG, location: pkg.dir }],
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

   it("fails the package load with Malloy's cross-connection refusal", async () => {
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      const error = (status.loadErrors ?? []).find((e) => e.package === PKG);
      expect(error?.message).toContain(REFUSAL);
   });

   it("answers no query on the package, stored or live", async () => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}/models/m.malloy/query`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
               query: "run: kept -> { aggregate: k is count() }",
            }),
         },
      );
      expect(res.status).not.toBe(200);
      expect(JSON.stringify(await res.json())).toContain(REFUSAL);
   });
});
