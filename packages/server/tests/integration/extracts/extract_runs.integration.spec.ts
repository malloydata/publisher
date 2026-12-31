// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract built and served end to end, on a real server: the build plan
 * plans it, a host's run builds the generation its instruction names (a 400
 * for one the contract does not admit), the run's manifest entry binds it,
 * its readers answer from it, `/status` reports it, an incremental
 * generation extends it, and a standalone run builds and serves its own
 * generations.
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

/**
 * A 409's reason as 0.24.x named it, from the body: an extract's refusal
 * answers SOURCE_REFUSED since 0.25.0, told apart by its finding
 * (`load-table-unbuilt`, `load-table-expired`, or the extract's own code),
 * and carries no `detail` since 0.26.0.
 */
function extractReasonOf(body: unknown): unknown {
   const b = body as {
      reason?: unknown;
      finding?: { code?: string };
      extract?: unknown;
   };
   expect(b ?? {}).not.toHaveProperty("detail");
   if (b?.reason !== "SOURCE_REFUSED") return b?.reason;
   const code = b.finding?.code;
   if (code === "load-table-expired") return "EXTRACT_EXPIRED";
   if (!b.extract) return b.reason;
   return code === "load-table-unbuilt"
      ? "EXTRACT_AWAITING_BUILD"
      : "EXTRACT_REFUSED";
}

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

/** Wait until `predicate` holds, or fail with `message`. */
async function until(
   predicate: () => Promise<boolean>,
   timeoutMs: number,
   message: string,
): Promise<void> {
   if (!(await pollUntil(predicate, timeoutMs))) throw new Error(message);
}

const HOSTED = `#(extract) into="credible.orders" freshness.window="1h" refresh="incremental" watermark="updated_at" merge_key="id"
query: orders_extract is pg.table('public.orders') -> { select: id, updated_at, amount }

source: orders is credible.table('orders') extend {
  measure: n is count()
  measure: total is amount.sum()
}
`;

const STANDALONE = `#(extract) into="credible.events" freshness.window="1h" refresh="incremental" watermark="updated_at"
query: events_extract is pg.table('public.orders') -> { select: id, updated_at }

source: events is credible.table('events') extend { measure: n is count() }
`;

/** An incremental extract over a window that holds no rows. */
const EMPTY = `#(extract) into="credible.quiet" freshness.window="1h" refresh="incremental" watermark="updated_at"
query: quiet_extract is pg.table('public.quiet') -> { select: id, updated_at }

source: quiet is credible.table('quiet') extend { measure: n is count() }
`;

const EMPTY_DUCK = `#(extract) into="credible.quiet_duck" freshness.window="1h" refresh="incremental" watermark="updated_at"
query: quiet_duck_extract is duckdb.sql("""SELECT 1::BIGINT AS id, TIMESTAMP '2026-01-01' AS updated_at WHERE false""") -> {
  select: id, updated_at
}

#(extract) into="credible.quiet_duck_full" freshness.window="1h"
query: quiet_duck_full_extract is duckdb.table('data/orders.csv') -> { where: id > 100; select: id, updated_at; limit: 500 }

source: quiet_duck is credible.table('quiet_duck') extend { measure: n is count() }
source: quiet_duck_full is credible.table('quiet_duck_full') extend { measure: n is count() }
`;

const CODED = `#(extract) into="credible.codes" freshness.window="1h" refresh="incremental" watermark="code"
query: codes_extract is pg.table('public.codes') -> {
  select: id
    #(column) compare="exact"
    code
}

source: codes is credible.table('codes') extend { measure: n is count() }
`;

const ARRAYS = `#(extract) into="credible.arrs" freshness.window="1h"
query: arrs_extract is pg.table('public.arrs') -> { select: id, amounts }

source: arrs is credible.table('arrs') extend { measure: n is count() }
`;

const DUCKCHAIN = `#(extract) into="credible.duck_orders" freshness.window="1h"
query: duck_orders_extract is duckdb.table('data/orders.csv') -> {
  select: id, updated_at, amount
}

#(extract) into="credible.duck_totals" freshness.window="1h"
query: duck_totals_extract is credible.table('duck_orders') -> {
  group_by: id
  aggregate: total is amount.sum()
}

#(extract) into="credible.duck_named" freshness.window="1h"
query: duck_named_extract is duck_orders_extract -> { select: id }

source: totals is credible.table('duck_totals') extend { measure: n is count() }
source: named is credible.table('duck_named') extend { measure: n is count() }

source: orders_src is duckdb.table('data/orders.csv') extend {
  #(extract) into="credible.duck_view"
  view: by_id is { group_by: id; aggregate: total is amount.sum() }
}

#(extract) into="credible.duck_view_down" freshness.window="1h"
query: duck_view_down_extract is orders_src -> by_id -> { select: id, total }

source: view_down is credible.table('duck_view_down') extend { measure: n is count() }
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: {
      entries?: Record<string, Record<string, unknown>>;
      failures?: Record<string, { reason?: string }>;
   };
}

type Entry = Record<string, unknown> & {
   physicalTableName: string;
   generation: number;
   extract: { snapshot?: number; address: string };
};

describe.skipIf(!url)("extract runs, end to end", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_runs_catalog_${token}`;
   const originDb = `extract_runs_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   const dirs: Record<string, string> = {};
   let server: SpawnedServer;

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function create(
      pkg: string,
      body: unknown,
   ): Promise<{ status: number; body: Record<string, unknown> }> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      return {
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   }

   async function run(pkg: string, body: unknown = {}): Promise<Run> {
      const created = await create(pkg, body);
      expect([created.status, created.body.message ?? null]).toEqual([
         201,
         null,
      ]);
      const id = String(created.body.id);
      let settled: Run | undefined;
      await until(
         async () => {
            settled = (await (
               await fetch(`${api(pkg)}/materializations/${id}`)
            ).json()) as Run;
            return [
               "MANIFEST_FILE_READY",
               "FAILED",
               "CANCELLED",
               "MANIFEST_FAILED",
            ].includes(settled.status);
         },
         240_000,
         "the run did not settle",
      );
      return settled!;
   }

   async function plan(pkg: string) {
      return (await (await fetch(`${api(pkg)}/build-plan`)).json()) as {
         sources: Record<string, Record<string, unknown>>;
      };
   }

   async function statusOf(pkg: string) {
      const body = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as {
         environments?: {
            name: string;
            packages?: { name: string; extracts?: Record<string, unknown>[] }[];
         }[];
      };
      return body.environments
         ?.find((e) => e.name === ENV)
         ?.packages?.find((p) => p.name === pkg)?.extracts;
   }

   async function query(pkg: string, model: string, malloy: string) {
      const res = await fetch(`${api(pkg)}/models/${model}/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      });
      const body = (await res.json()) as Record<string, unknown>;
      return {
         status: res.status,
         body,
         rows:
            res.status === 200
               ? (JSON.parse(String(body.result)) as Record<string, unknown>[])
               : [],
      };
   }

   /** Bind `entries`, as a host does, through the package's manifestLocation. */
   async function bind(pkg: string, entries: Entry[]): Promise<void> {
      const file = path.join(dirs[pkg], `manifest-${Date.now()}.json`);
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: Object.fromEntries(
               entries.map((e) => [String(e.sourceEntityId), e]),
            ),
         }),
      );
      const res = await fetch(api(pkg), {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: pkg, manifestLocation: file }),
      });
      expect(res.status).toBe(200);
      const state = (await (await fetch(`${api(pkg)}/status`)).json()) as {
         manifestBindingStatus?: string;
      };
      expect(state.manifestBindingStatus).toBe("bound");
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
         "CREATE TABLE public.orders (id bigint primary key, updated_at timestamp, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, '2026-01-01', 1.10), (2, '2026-01-02', 2.20)",
      );
      await origin.runSQL(
         "CREATE TABLE public.quiet (id bigint primary key, updated_at timestamp)",
      );
      await origin.runSQL(
         "CREATE TABLE public.codes (id bigint primary key, code text)",
      );
      await origin.runSQL("INSERT INTO public.codes VALUES (1, 'a'), (2, 'B')");
      await origin.runSQL(
         "CREATE TABLE public.arrs (id bigint primary key, amounts numeric(12,2)[])",
      );
      await origin.runSQL(
         "INSERT INTO public.arrs VALUES (1, ARRAY[1.10]), (2, ARRAY[2.20, 'NaN'::numeric])",
      );
      const data = tempDir("extract-runs-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      // Named as a managed database's: a keyword DuckLake quotes when a
      // snapshot names a table in it.
      await w.run("CREATE SCHEMA credible.materialized");
      w.closeSync();
      instance.closeSync();
      for (const [name, text] of [
         ["hosted", HOSTED],
         ["standalone", STANDALONE],
         ["empty", EMPTY],
         ["emptyduck", EMPTY_DUCK],
         ["coded", CODED],
         ["arrays", ARRAYS],
         ["duckchain", DUCKCHAIN],
      ] as const) {
         const dir = tempDir(`extract-runs-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         if (name === "emptyduck") {
            fs.mkdirSync(path.join(dir.dir, "data"));
            fs.writeFileSync(
               path.join(dir.dir, "data", "orders.csv"),
               "id,updated_at\n1,2026-01-01 00:00:00\n",
            );
         }
         if (name === "duckchain") {
            fs.mkdirSync(path.join(dir.dir, "data"));
            fs.writeFileSync(
               path.join(dir.dir, "data", "orders.csv"),
               "id,updated_at,amount\n1,2026-01-01 00:00:00,1.5\n2,2026-01-02 00:00:00,2.25\n2,2026-01-03 00:00:00,0.25\n",
            );
         }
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
                           destinationSchema: "materialized",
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

   let address: string;
   let g1: Entry;

   it("plans the extract, carrying extract, and reports it not built on /status", async () => {
      const entry = (await plan("hosted")).sources[
         "orders_extract@hosted.malloy"
      ];
      expect(entry).toMatchObject({
         name: "orders_extract",
         origin: "query",
         connectionName: "pg",
         refresh: "incremental",
         freshness: { window: "1h" },
         extract: {
            target: "credible.orders",
            queryName: "orders_extract",
            modelPath: "hosted.malloy",
         },
      });
      address = String(entry.sourceEntityId);
      expect(address).toMatch(/^orders__x[0-9a-f]{16}$/);
      expect((entry.extract as { address: string }).address).toBe(address);
      await until(
         async () => (await statusOf("hosted")) !== undefined,
         30_000,
         "no extracts on /status",
      );
      expect(await statusOf("hosted")).toEqual([
         {
            target: "credible.orders",
            queryName: "orders_extract",
            modelPath: "hosted.malloy",
            address,
            state: "awaiting_build",
         },
      ]);
   });

   it('loads a string watermark declared compare="exact" on a UTF8 Postgres origin', async () => {
      const entry = (await plan("coded")).sources["codes_extract@coded.malloy"];
      expect(entry).toBeDefined();
      expect(entry).toMatchObject({ refresh: "incremental" });
      await until(
         async () => (await statusOf("coded")) !== undefined,
         30_000,
         "no extracts on /status",
      );
      const [status] = (await statusOf("coded")) as { state: string }[];
      // Not refused: the server's encoding was read as UTF8.
      expect(status.state).toBe("awaiting_build");
   });

   it("refuses an instruction the contract does not admit with a 400, building nothing", async () => {
      const refused = await create("hosted", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "bad",
                  physicalTableName: `${address}__g2`,
                  destination: "credible",
                  generation: 1,
                  extract: {},
               },
            ],
         },
      });
      expect(refused.status).toBe(400);
      expect(String(refused.body.message)).toContain(
         `generation 1 is written to ${address}__g1`,
      );
   });

   it("builds the generation a host names, binds it from the run's entry, and answers from it", async () => {
      const built = await run("hosted", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g1",
                  physicalTableName: `${address}__g1`,
                  destination: "credible",
                  generation: 1,
                  extract: {},
               },
            ],
         },
      });
      expect([built.status, built.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      g1 = built.manifest!.entries![address] as Entry;
      expect(g1).toMatchObject({
         physicalTableName: `${address}__g1`,
         destination: "credible",
         generation: 1,
         extract: { target: "credible.orders", address },
      });
      expect(typeof g1.dataAsOf).toBe("string");
      // Not bound yet: its readers answer EXTRACT_AWAITING_BUILD.
      const before = await query(
         "hosted",
         "hosted.malloy",
         "run: orders -> { aggregate: n }",
      );
      expect([before.status, extractReasonOf(before.body)]).toEqual([
         409,
         "EXTRACT_AWAITING_BUILD",
      ]);
      await bind("hosted", [g1]);
      const after = await query(
         "hosted",
         "hosted.malloy",
         "run: orders -> { aggregate: n, total }",
      );
      // The table holds the query's columns, as Malloy compiles a
      // persisted query, never a dialect's final stage (Postgres's one JSON
      // `row` column).
      {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         try {
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            await w.run(
               `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
            );
            const columns = (await (
               await w.run(`DESCRIBE credible.materialized.${address}__g1`)
            ).getRowObjectsJson()) as { column_name: string }[];
            expect(columns.map((c) => c.column_name)).toEqual([
               "id",
               "updated_at",
               "amount",
            ]);
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      }
      expect([after.status, after.body.message ?? null]).toEqual([200, null]);
      expect(after.rows).toEqual([{ n: 2, total: 3.3 }]);
      await until(
         async () => (await statusOf("hosted"))?.[0]?.state === "bound",
         30_000,
         "/status never said bound",
      );
      expect((await statusOf("hosted"))?.[0]).toMatchObject({
         state: "bound",
         generation: 1,
         manifestGeneration: 1,
         physicalTableName: `${address}__g1`,
         destination: "credible",
         dataAsOf: g1.dataAsOf,
      });
   });

   it("extends it with an incremental generation, bound at its snapshot", async () => {
      await origin.runSQL(
         "UPDATE public.orders SET amount = 5.00, updated_at = '2026-01-05' WHERE id = 2",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (3, '2026-01-06', 3.00)",
      );
      const built = await run("hosted", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g2",
                  physicalTableName: `${address}__g1`,
                  destination: "credible",
                  generation: 2,
                  extract: {
                     mode: "incremental",
                     base: { generation: 1, entry: g1 },
                  },
               },
            ],
         },
      });
      expect([built.status, built.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const g2 = built.manifest!.entries![address] as Entry;
      expect(g2).toMatchObject({
         physicalTableName: `${address}__g1`,
         generation: 2,
         extract: { base: { generation: 1 } },
      });
      expect(typeof g2.extract.snapshot).toBe("number");
      await bind("hosted", [g2]);
      const answered = await query(
         "hosted",
         "hosted.malloy",
         "run: orders -> { aggregate: n, total }",
      );
      expect(answered.rows).toEqual([{ n: 3, total: 9.1 }]);
      // Never live: the result says an extract answered.
      expect(answered.body.servedFrom).toBe("extract");
      // The path report names the generation that answered, at its snapshot.
      expect(
         (answered.body.path as { servedBy?: unknown } | undefined)?.servedBy,
      ).toMatchObject({
         kind: "extract",
         extracts: [
            {
               target: "credible.orders",
               physicalTableName: `${address}__g1`,
               generation: 2,
               snapshot: g2.extract.snapshot,
               dataAsOf: g2.dataAsOf,
            },
         ],
      });
      await until(
         async () => (await statusOf("hosted"))?.[0]?.generation === 2,
         30_000,
         "/status never moved to 2",
      );
      expect((await statusOf("hosted"))?.[0]).toMatchObject({
         state: "bound",
         generation: 2,
         snapshot: g2.extract.snapshot,
         physicalTableName: `${address}__g1`,
      });
      // Rolling back to generation 1 answers its rows, not the table's head.
      await bind("hosted", [g1]);
      expect(
         (
            await query(
               "hosted",
               "hosted.malloy",
               "run: orders -> { aggregate: n, total }",
            )
         ).rows,
      ).toEqual([{ n: 2, total: 3.3 }]);
      // And a build from it now fails, since it is not the table's head.
      const stale = await run("hosted", {
         buildInstructions: {
            sources: [
               {
                  sourceEntityId: address,
                  materializedTableId: "g3",
                  physicalTableName: `${address}__g1`,
                  destination: "credible",
                  generation: 3,
                  extract: {
                     mode: "incremental",
                     base: { generation: 1, entry: g1 },
                  },
               },
            ],
         },
      });
      // Reported in the manifest's failures, with no entry of generation 3:
      // the host reseeds with a full generation.
      expect(stale.manifest?.failures?.[address]?.reason).toContain(
         "extends the table's head",
      );
      expect(
         Object.values(stale.manifest?.entries ?? {}).some(
            (e) =>
               (e as Entry).extract?.address === address &&
               (e as Entry).generation === 3,
         ),
      ).toBe(false);
      // And the rolled-back generation still answers.
      expect(
         (
            await query(
               "hosted",
               "hosted.malloy",
               "run: orders -> { aggregate: n }",
            )
         ).rows,
      ).toEqual([{ n: 2 }]);
   });

   it("loads a numeric array, and fails its build on a NaN, so none reaches a copy unchecked", async () => {
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      expect(
         (status.loadErrors ?? []).filter((e) => e.package === "arrays"),
      ).toEqual([]);
      const built = await run("arrays");
      expect(built.status).toBe("FAILED");
      expect(built.error ?? "").toContain(
         "arrs_extract.amounts holds NaN on pg, a numeric",
      );
      const read = await query(
         "arrays",
         "arrays.malloy",
         "run: arrs -> { aggregate: n }",
      );
      expect(read.status).toBe(409);
   });

   it("builds and serves a standalone package's own generations, the second extending the first", async () => {
      const first = await run("standalone");
      expect([first.status, first.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const [entry] = Object.values(first.manifest!.entries!) as Entry[];
      expect(entry.generation).toBe(1);
      const count = async () =>
         (
            await query(
               "standalone",
               "standalone.malloy",
               "run: events -> { aggregate: n }",
            )
         ).rows;
      await until(
         async () => (await count())[0]?.n === 3,
         30_000,
         "the standalone run's generation never served",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (4, '2026-01-07', 4.00)",
      );
      const second = await run("standalone");
      expect([second.status, second.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      const [next] = Object.values(second.manifest!.entries!) as Entry[];
      expect(next).toMatchObject({
         physicalTableName: entry.physicalTableName,
         generation: 2,
         extract: { base: { generation: 1 } },
      });
      await until(
         async () => (await count())[0]?.n === 4,
         30_000,
         "the standalone run's incremental generation never served",
      );
   });
   for (const [pkg, model, sources] of [
      ["empty", "empty.malloy", ["quiet"]],
      ["emptyduck", "emptyduck.malloy", ["quiet_duck", "quiet_duck_full"]],
   ] as const) {
      it(`F-57: ${pkg}: an extract over a window with no rows, in a schema named materialized, confirms each generation and answers 0 rows, never 409`, async () => {
         const generations: number[][] = [];
         for (let i = 0; i < 2; i++) {
            const settled = await run(pkg);
            expect({
               status: settled.status,
               error: settled.error ?? null,
               failures: settled.manifest?.failures ?? {},
            }).toEqual({
               status: "MANIFEST_FILE_READY",
               error: null,
               failures: {},
            });
            const entries = Object.values(
               settled.manifest!.entries!,
            ) as Entry[];
            expect(entries.length).toBe(sources.length);
            // Each generation committed and confirmed at its snapshot.
            for (const e of entries) {
               expect(e.rowCount).toBe(0);
               expect(typeof e.extract.snapshot).toBe("number");
            }
            generations.push(entries.map((e) => e.generation).sort());
            for (const source of sources) {
               const answer = await query(
                  pkg,
                  model,
                  `run: ${source} -> { aggregate: n }`,
               );
               expect([answer.status, answer.rows]).toEqual([200, [{ n: 0 }]]);
            }
         }
         // A rerun builds the next generation once, never skipping one.
         expect(generations).toEqual([
            sources.map(() => 1),
            sources.map(() => 2),
         ]);
      });
   }

   it("builds a DuckDB origin's extract from a package file, and extracts chained on its copy through .table() and by name, each serving", async () => {
      const done = await run("duckchain");
      expect([
         done.status,
         done.error ?? null,
         done.manifest?.failures ?? {},
      ]).toEqual(["MANIFEST_FILE_READY", null, {}]);
      const entries = Object.values(done.manifest!.entries!) as (Entry & {
         dataAsOf: string;
         extract: { target: string; upstreams?: unknown[] };
      })[];
      const byTarget = Object.fromEntries(
         entries.map((e) => [e.extract.target, e]),
      );
      const up = byTarget["credible.duck_orders"];
      expect(up.generation).toBe(1);
      expect(up.extract.upstreams).toBeUndefined();
      // Each chained extract, through .table() or through the upstream's
      // target by name, records the upstream generation it read, and its
      // data is as old as that generation's: it is built from the copy,
      // never from the origin.
      for (const target of ["credible.duck_totals", "credible.duck_named"]) {
         expect(byTarget[target].extract.upstreams).toEqual([
            { kind: "extract", target: "credible.duck_orders", generation: 1 },
         ]);
         expect(byTarget[target].dataAsOf).toBe(up.dataAsOf);
         expect(byTarget[target].connectionName).toBe("credible");
      }
      // A view target called by name in its own file: the package loads as
      // served, and the extract chains to the view's copy.
      const view = byTarget["credible.duck_view"];
      expect(byTarget["credible.duck_view_down"].extract.upstreams).toEqual([
         {
            kind: "extract",
            target: "credible.duck_view",
            generation: view.generation,
         },
      ]);
      expect(byTarget["credible.duck_view_down"].dataAsOf).toBe(view.dataAsOf);
      await until(
         async () =>
            (
               await query(
                  "duckchain",
                  "duckchain.malloy",
                  "run: totals -> { group_by: id, total; order_by: id }",
               )
            ).rows.length === 2,
         30_000,
         "the chained extract never served",
      );
      expect(
         (
            await query(
               "duckchain",
               "duckchain.malloy",
               "run: totals -> { group_by: id, total; order_by: id }",
            )
         ).rows,
      ).toEqual([
         { id: 1, total: 1.5 },
         { id: 2, total: 2.5 },
      ]);
      expect(
         (
            await query(
               "duckchain",
               "duckchain.malloy",
               "run: named -> { aggregate: n }",
            )
         ).rows,
      ).toEqual([{ n: 3 }]);
      expect(
         (
            await query(
               "duckchain",
               "duckchain.malloy",
               "run: view_down -> { aggregate: n }",
            )
         ).rows,
      ).toEqual([{ n: 2 }]);
   });
});
