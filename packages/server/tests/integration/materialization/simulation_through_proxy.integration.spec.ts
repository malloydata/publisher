// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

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
import fs from "fs";
import path from "path";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor } from "./polling";

/**
 * Simulated materialization of a `storage=` source whose connection is a
 * `publisher` proxy, the way an author whose connections all proxy to a host reaches it.
 * Two real servers: a host serving a Postgres connection, and an authoring
 * server under simulation whose only connection is a proxy to it. The source
 * is planned as the host plans it (as a Postgres source), simulated with the
 * host's stats, and served from its simulated table, so every check after
 * the connection's runs on it.
 *
 * A second source names a destination the authoring server does not declare
 * (the host's own): it is still simulated, and says why it cannot serve here.
 *
 * A third names a destination declared as a `publisher` proxy to the host's
 * lake: it routes as the host's would, compiled
 * against the host's DuckLake dialect, with live rows. A fourth, on this
 * server's own connection, names that proxy too: no host builds it, so it
 * answers live.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
setDefaultTimeout(300_000);

const MODEL = `##! experimental.persistence
source: orders is warehouse.table('public.orders')

#@ persist storage="lake"
source: by_region is orders -> { group_by: region; aggregate: total is amount.sum() }

#@ persist storage="host_lake"
source: by_id is orders -> { group_by: id; aggregate: total is amount.sum() }

#@ persist storage="host_proxy_lake"
source: by_amount is orders -> { group_by: region; aggregate: n is count() }

#@ persist storage="host_proxy_lake"
source: local_only is direct.table('public.orders') -> { group_by: id }
`;

interface Fact {
   fact: string;
   value: string;
   basis: string;
   method?: string;
}
interface Item {
   name: string;
   mode?: string;
   state: string;
   reason?: string;
   facts?: Fact[];
}

describe.skipIf(!url)("simulation through a publisher proxy", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `simproxy_wh_${token}`;
   const catalog = `simproxy_lake_${token}`;
   let admin: PostgresConnection;
   let host: SpawnedServer;
   let local: SpawnedServer;
   const dirs: { cleanup(): void }[] = [];

   const shop = () => `${local.baseUrl}/api/v0/environments/dev/packages/shop`;

   async function items(): Promise<Item[]> {
      const status = (await (await fetch(`${shop()}/status`)).json()) as {
         materializationSummary?: { mode?: string; items: Item[] };
      };
      return status.materializationSummary?.items ?? [];
   }

   beforeAll(async () => {
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      await admin.runSQL(`CREATE DATABASE ${warehouse}`);
      await admin.runSQL(`CREATE DATABASE ${catalog}`);
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const wh = new PostgresConnection({
         name: "wh",
         connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouse}`,
      });
      try {
         await wh.runSQL(
            "CREATE TABLE public.orders (id int, region text, amount numeric)",
         );
         await wh.runSQL(
            "INSERT INTO public.orders VALUES (1, 'east', 10.5), (2, 'west', 3.5), (3, 'east', 7)",
         );
      } finally {
         await wh.close();
      }

      // The destination's catalog must exist: simulation attaches it
      // read-only and never creates one.
      const lake = tempDir("simproxy-lake-");
      dirs.push(lake);
      const duck = await (await DuckDBInstance.create(":memory:")).connect();
      for (const sql of [
         "INSTALL ducklake",
         "INSTALL postgres",
         "LOAD ducklake",
         "LOAD postgres",
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalog} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${lake.dir}/')`,
         "DETACH lake",
      ]) {
         await duck.run(sql);
      }
      duck.closeSync();

      // The host serves the warehouse. An environment loads only with a
      // package, so it gets a trivial one.
      const hostPkg = tempDir("simproxy-host-");
      dirs.push(hostPkg);
      fs.writeFileSync(
         path.join(hostPkg.dir, "publisher.json"),
         JSON.stringify({ name: "hp", version: "1.0.0" }),
      );
      fs.writeFileSync(
         path.join(hostPkg.dir, "m.malloy"),
         'source: one is duckdb.sql("SELECT 1 AS x")\n',
      );
      host = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "p",
                  packages: [{ name: "hp", location: hostPkg.dir }],
                  connections: [
                     {
                        name: "warehouse",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: warehouse },
                     },
                  ],
               },
            ],
         },
      });
      await host.waitUntilServing();

      const shopDir = tempDir("simproxy-shop-");
      dirs.push(shopDir);
      fs.writeFileSync(
         path.join(shopDir.dir, "publisher.json"),
         JSON.stringify({ name: "shop" }),
      );
      fs.writeFileSync(path.join(shopDir.dir, "model.malloy"), MODEL);
      local = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "dev",
                  packages: [{ name: "shop", location: shopDir.dir }],
                  connections: [
                     {
                        // This server's own connection, not a proxy.
                        name: "direct",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: warehouse },
                     },
                     {
                        name: "warehouse",
                        type: "publisher",
                        publisherConnection: {
                           connectionUri: `${host.baseUrl}/api/v0/projects/p/connections/warehouse`,
                        },
                     },
                  ],
                  storageDestinations: [
                     {
                        // Never resolved: simulation compiles against the
                        // DuckLake dialect without looking the proxy up.
                        name: "host_proxy_lake",
                        type: "publisher",
                        publisherConnection: {
                           connectionUri: `${host.baseUrl}/api/v0/projects/p/connections/lake`,
                        },
                     },
                     {
                        name: "lake",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog: {
                              postgresConnection: {
                                 ...pg,
                                 databaseName: catalog,
                              },
                           },
                           storage: { bucketUrl: lake.dir },
                        },
                     },
                  ],
               },
            ],
         },
         env: {
            PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true",
            PUBLISHER_MATERIALIZE_SIMULATE: "true",
            PUBLISHER_WATCH_ENVIRONMENTS: "dev",
         },
      });
      await local.waitUntilServing();
      await pollFor(
         items,
         (all) => all.length === 4 && all.every((i) => i.mode === "simulated"),
         "the package was not simulated",
         60_000,
      );
   });

   afterAll(async () => {
      await local?.stop();
      await host?.stop();
      for (const db of [warehouse, catalog]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close().catch(() => undefined);
      for (const dir of dirs) dir.cleanup();
   });

   it("plans the proxy source as the host's Postgres source, and simulates it with the host's stats", async () => {
      const item = (await items()).find((i) => i.name === "by_region")!;
      expect(item.state).toBe("built");
      expect(item.reason).not.toBe("storage_source_unsupported");
      const rowCount = item.facts?.find((f) => f.fact === "rowCount");
      expect(rowCount).toMatchObject({ value: "3", method: "host" });
   });

   it("answers a query from the simulated table, measured on live rows", async () => {
      const res = await fetch(`${shop()}/models/model.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            query: "run: by_region -> { select: * }",
            compactJson: true,
         }),
      });
      const body = (await res.json()) as {
         path?: { servedBy?: Record<string, unknown> };
      };
      expect(body.path?.servedBy).toMatchObject({
         kind: "materialized",
         tier: "storage",
         mode: "simulated",
         measuredOn: "live",
      });
   });

   /** How a query was served; it must answer 200 with at least one row. */
   async function servedBy(query: string) {
      const res = await fetch(`${shop()}/models/model.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query, compactJson: true }),
      });
      const body = (await res.json()) as {
         result?: string;
         path?: { servedBy?: Record<string, unknown> };
      };
      expect([res.status, body]).toMatchObject([200, {}]);
      expect(JSON.parse(body.result ?? "[]").length).toBeGreaterThan(0);
      return body.path?.servedBy;
   }

   it("routes a source stored in a proxy destination as the host would, with live rows", async () => {
      const item = (await items()).find((i) => i.name === "by_amount")!;
      expect(item.state).toBe("built");
      const destination = item.facts?.find((f) => f.fact === "destination");
      expect(destination?.basis).toBe("not_knowable_locally");
      expect(destination?.value).toContain(
         "its queries route to this table, and their rows are read live",
      );
      expect(await servedBy("run: by_amount -> { select: * }")).toMatchObject({
         kind: "materialized",
         tier: "storage",
         mode: "simulated",
         measuredOn: "live",
      });
   });

   it("answers live a source on this server's own connection stored in a proxy destination", async () => {
      const item = (await items()).find((i) => i.name === "local_only")!;
      const destination = item.facts?.find((f) => f.fact === "destination");
      expect(destination?.basis).toBe("exact");
      expect(destination?.value).toContain("no host builds it either");
      expect(
         (await servedBy("run: local_only -> { select: * }"))?.kind,
      ).not.toBe("materialized");
   });

   it("simulates a source on a destination this server does not declare, and says it cannot serve here", async () => {
      const item = (await items()).find((i) => i.name === "by_id")!;
      expect(item.state).toBe("built");
      const destination = item.facts?.find((f) => f.fact === "destination");
      expect(destination?.basis).toBe("not_knowable_locally");
      expect(destination?.value).toContain(
         'storage destination "host_lake" is not declared on this server',
      );
      expect(destination?.value).toContain("it is the host's");
   });
});
