// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An `#(index)` dimension over an extract's reader, on a real server: the
 * build plan's `indexes` lists the extract's address for it (docs/
 * materialization.md, "Re-embedding dimensional indexes after a run"), so a
 * host re-embeds the index when a run builds a new generation. Both reader
 * forms (a reader of the target's table, `credible.table('orders')`, and an
 * extension of a query-shaped target, `orders_q extend`), in a package that
 * declares extracts only and in one that declares a `#(materialize)` source
 * too.
 *
 * Standalone, a run that binds a new generation refreshes the values index
 * with no reload: a value search finds the new generation's values, and a
 * source that reads no bound table keeps the read it stored (a row added to
 * its table since is not found).
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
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

/** The two reader forms, and a source that reads no stored table. */
const READERS = `#(extract) into="credible.orders" freshness.window="1h"
source: orders_q is pg.table('public.orders') -> { select: id, region } extend {
  measure: n is count()
}

source: orders_live is orders_q extend {
  #(index)
  dimension: live_region is region
}

source: orders_direct is credible.table('orders') extend {
  #(index)
  dimension: direct_region is region
}

source: cities is pg.table('public.cities') extend {
  #(index)
  dimension: city_name is name
}
`;

/** The same, beside a stored source with an index of its own. */
const WITH_STORED = `##! experimental.persistence
${READERS}
#(materialize)
source: stored is pg.table('public.orders') extend {
  #(index)
  dimension: stored_region is region
}
`;

const PKGS: Record<string, string> = {
   xonly: READERS,
   xmat: WITH_STORED,
};

type Plan = {
   sources: Record<string, { sourceEntityId: string; extract?: unknown }>;
   indexes?: {
      sourceName: string;
      fieldName: string;
      readsSourceEntityIds: string[] | null;
   }[];
};

describe.skipIf(!url)("an index over an extract's reader", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_index_catalog_${token}`;
   const originDb = `extract_index_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   const dirs: Record<string, string> = {};
   let server: SpawnedServer;

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function plan(pkg: string): Promise<Plan> {
      const res = await fetch(`${api(pkg)}/build-plan`);
      expect(res.status).toBe(200);
      return (await res.json()) as Plan;
   }

   function reads(p: Plan, sourceName: string, fieldName: string) {
      const found = (p.indexes ?? []).find(
         (e) => e.sourceName === sourceName && e.fieldName === fieldName,
      );
      if (!found) {
         throw new Error(
            `no index entry for ${sourceName}.${fieldName}: ${JSON.stringify(p.indexes)}`,
         );
      }
      return found.readsSourceEntityIds;
   }

   function idOf(p: Plan, name: string): string {
      const found = Object.entries(p.sources).find(([sourceID]) =>
         sourceID.startsWith(`${name}@`),
      );
      if (!found) throw new Error(`${name} is not planned`);
      return found[1].sourceEntityId;
   }

   /** Run a standalone materialization of `pkg` to its end. */
   async function run(
      pkg: string,
   ): Promise<{ status: string; error?: string }> {
      const created = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: "{}",
      });
      const body = (await created.json()) as Record<string, unknown>;
      expect([created.status, body.message ?? null]).toEqual([201, null]);
      let settled: { status: string; error?: string } = { status: "" };
      await pollUntil(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${String(body.id)}`)
         ).json()) as typeof settled;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(settled.status);
      }, 240_000);
      return settled;
   }

   /** The `sources` a get_context value search for `value` answers with, as text. */
   async function valueSearch(pkg: string, value: string): Promise<string> {
      const client = new Client({ name: "index-reach-spec", version: "1.0.0" });
      await client.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server.mcpPort}/mcp`),
         ),
      );
      try {
         const result = (await client.callTool({
            name: "get_context",
            arguments: {
               search_targets: [
                  { target_type: "dimensional_value", search_text: value },
               ],
               scopes: [{ environment: ENV, package: pkg }],
            },
         })) as { content?: { resource?: { text?: string } }[] };
         const body = JSON.parse(
            result.content?.[0]?.resource?.text ?? "{}",
         ) as { sources?: unknown[] };
         return JSON.stringify(body.sources ?? []);
      } finally {
         await client.close();
      }
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      pg = {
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
         "CREATE TABLE public.orders (id bigint primary key, region text)",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 'Eastmark'), (2, 'Westmark')",
      );
      await origin.runSQL(
         "CREATE TABLE public.cities (id bigint primary key, name text)",
      );
      await origin.runSQL("INSERT INTO public.cities VALUES (1, 'Denver')");
      const data = tempDir("extract-index-data-");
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
      for (const [name, text] of Object.entries(PKGS)) {
         const dir = tempDir(`extract-index-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "0.0.1" }),
         );
         dirs[name] = dir.dir;
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: Object.entries(dirs).map(([name, location]) => ({
                     name,
                     location,
                  })),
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
      for (const cleanup of cleanups) cleanup();
   });

   for (const pkg of Object.keys(PKGS)) {
      it(`${pkg}: each reader form lists the extract's address, and a source that reads none lists []`, async () => {
         const p = await plan(pkg);
         const address = idOf(p, "orders_q");
         expect(p.sources[`orders_q@${pkg}.malloy`]?.extract).toBeDefined();
         expect(address).toMatch(/^orders__x[0-9a-f]{16}$/);
         expect(reads(p, "orders_live", "live_region")).toEqual([address]);
         expect(reads(p, "orders_direct", "direct_region")).toEqual([address]);
         expect(reads(p, "cities", "city_name")).toEqual([]);
      });
   }

   it("xonly: the load worker's reach is used as computed, never walked again on the main thread", () => {
      // The worker counts the package's extracts as the main thread does,
      // so its stored-nothing verdict agrees and its reach is taken.
      const line = server
         .output()
         .split("\n")
         .find(
            (l) =>
               l.includes("Package index reaches recorded") &&
               l.includes('"packageName":"xonly"'),
         );
      expect(line).toBeDefined();
      expect(line).toContain('"indexedSources":3');
      expect(line).toContain('"walkedOnMainThread":0');
   });

   it("xmat: the stored source's index lists its own table, never the extract", async () => {
      const p = await plan("xmat");
      expect(reads(p, "stored", "stored_region")).toEqual([idOf(p, "stored")]);
   });

   it("standalone: a run that binds a new generation refreshes the values its readers index, and no other source's", async () => {
      const first = await run("xonly");
      expect([first.status, first.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      // The first generation's values, and the unrelated source's.
      expect(
         await pollUntil(
            async () =>
               (await valueSearch("xonly", "Eastmark")).includes("live_region"),
            120_000,
            500,
         ),
      ).toBe(true);
      expect(await valueSearch("xonly", "Denver")).toContain("city_name");
      // New data for both: only the extract's reaches the index through a
      // run, and the unrelated source's stored read is not read again.
      await origin.runSQL("INSERT INTO public.orders VALUES (3, 'Northvale')");
      await origin.runSQL("INSERT INTO public.cities VALUES (2, 'Boulder')");
      const second = await run("xonly");
      expect([second.status, second.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(
         await pollUntil(
            async () => {
               const found = await valueSearch("xonly", "Northvale");
               return (
                  found.includes("live_region") &&
                  found.includes("direct_region")
               );
            },
            120_000,
            500,
         ),
      ).toBe(true);
      expect(await valueSearch("xonly", "Boulder")).not.toContain("city_name");
      expect(await valueSearch("xonly", "Denver")).toContain("city_name");
   });
});
