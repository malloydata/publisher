// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extracts, phase 4: every serving surface answers an extract's readers
 * from its copy, or refuses, and never from its origin or from the managed
 * database's own table of the target's name. Each surface runs with a
 * decoy row in `credible.main.<target>` for every target and an
 * origin-only row added after the build (`ORIGIN_LATE`): neither ever
 * reaches an answer.
 *
 * - the query route (a named query's call, a view's call, a query-shaped
 *   source, a reader built on a target, a reader of the `.table()` form, REST
 *   `queryName`), MCP `execute_query`, a report's tile and a notebook's cell,
 *   `compile_model`, MCP `get_context`, and the build plan's `neverLive`;
 * - the package-scoped raw-SQL routes (400 `EXTRACT_SQL_REFUSED`) and the
 *   introspection routes and MCP schema search (a target left out of a
 *   listing, its reads 400 `EXTRACT_TARGET_REFUSED`), against the
 *   environment's routes, which read the database as it is;
 * - the runs rules: a refinement's `where:` on a plain projection answers
 *   from the copy, on anything else 400 `EXTRACT_REFINEMENT_REFUSED`; a
 *   `timezone:` query over a stored truncation 400
 *   `EXTRACT_TIMEZONE_REFUSED` with `extract.field`; the
 *   `extract-refinement-filters-output` load warning.
 *
 * A real server process over a DuckLake catalog in Postgres (the managed
 * database `credible`, also its storage destination) and a Postgres origin.
 * A standalone run builds every extract's first generation.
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
const PKG = "surf";

/** Every kind of target, and readers of each. */
const SURF = `#(extract) into="credible.s_orders"
query: s_orders is pg.table('public.orders') -> {
  select: id, account_id
    #(column) compare="exact"
    name
  select: amount
}

source: s_reader is s_orders extend {
  measure: revenue is amount.sum()
  measure: c is count()
}

source: s_base is pg.table('public.orders') extend {
  measure: total is amount.sum()
  #(extract) into="credible.s_by_acct"
  view: s_by_acct is { group_by: account_id; aggregate: total, n is count() }
}

#(extract) into="credible.s_daily"
query: s_daily is pg.table('public.orders') -> {
  group_by: account_id, d is created_at.day
  aggregate: n is count()
  limit: 100
}

source: s_daily_reader is s_daily extend { dimension: d2 is d }

#(extract) into="credible.s_src"
source: s_src is pg.table('public.orders') -> {
  select: id, account_id
    #(column) compare="exact"
    name
  select: amount
} extend {
  measure: total is amount.sum()
  view: by_name is { group_by: name; aggregate: total }
}

source: s_table is credible.table('s_orders') extend { measure: c is count() }
`;

const REPORT = `##| artifact { layout=grid title="Surfaces"
  tiles=[ "s_reader -> { group_by: name; aggregate: c }" ]
}
|##
import "surf.malloy"
`;

const NOTEBOOK = `>>>markdown
# Surfaces
>>>malloy
import "surf.malloy"
>>>malloy
run: s_src -> { group_by: name; aggregate: total }
`;

/** Each target's decoy, in the managed database's own `main`. */
const DECOYS = [
   "CREATE OR REPLACE TABLE credible.main.s_orders AS SELECT 666::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY'::VARCHAR AS name, 999.99::DECIMAL(12,2) AS amount",
   "CREATE OR REPLACE TABLE credible.main.s_by_acct AS SELECT 1::BIGINT AS account_id, 999.99::DECIMAL(12,2) AS total, 666::BIGINT AS n, 'DECOY'::VARCHAR AS name",
   "CREATE OR REPLACE TABLE credible.main.s_daily AS SELECT 1::BIGINT AS account_id, TIMESTAMP '1999-01-01' AS d, 666::BIGINT AS n, 'DECOY'::VARCHAR AS name",
   "CREATE OR REPLACE TABLE credible.main.s_src AS SELECT 666::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY'::VARCHAR AS name, 999.99::DECIMAL(12,2) AS amount",
];

type Answer = { status: number; body: Record<string, unknown> };

describe.skipIf(!url)("extracts, phase 4: every surface fails closed", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_surf_catalog_${token}`;
   const originDb = `extract_surf_origin_${token}`;
   let admin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   let packageDir: string;
   let server: SpawnedServer | undefined;

   const base = () => `${server!.baseUrl}/api/v0/environments/${ENV}`;

   async function asHost(
      statements: readonly string[],
   ): Promise<Record<string, unknown>[]> {
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      try {
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
         );
         let rows: Record<string, unknown>[] = [];
         for (const sql of statements) {
            rows = (await (await w.run(sql)).getRowObjectsJson()) as Record<
               string,
               unknown
            >[];
         }
         return rows;
      } finally {
         w.closeSync();
         instance.closeSync();
      }
   }

   async function origin<T>(
      fn: (c: PostgresConnection) => Promise<T>,
   ): Promise<T> {
      const c = new PostgresConnection({
         name: `origin-${Math.random().toString(36).slice(2, 6)}`,
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      try {
         return await fn(c);
      } finally {
         await c.close();
      }
   }

   function config() {
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      return {
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: [{ name: PKG, location: packageDir }],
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
      };
   }

   /** POST `route` under package `pkg`, or the environment when `pkg` is null. */
   async function post(
      route: string,
      body: unknown,
      pkg: string | null = PKG,
   ): Promise<Answer> {
      const res = await fetch(
         `${base()}${pkg ? `/packages/${pkg}` : ""}${route}`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         },
      );
      return { status: res.status, body: await res.json() };
   }

   /** GET `route` under package `pkg`, or the environment when `pkg` is null. */
   async function get(route: string, pkg: string | null = PKG) {
      const res = await fetch(
         `${base()}${pkg ? `/packages/${pkg}` : ""}${route}`,
      );
      return { status: res.status, body: await res.json() } as Answer;
   }

   const query = (model: string, body: Record<string, unknown>) =>
      post(`/models/${model}/query`, { compactJson: true, ...body });
   const run = (model: string, malloy: string) =>
      query(model, { query: malloy });

   const rows = (answer: Answer) =>
      JSON.parse(String(answer.body.result)) as Record<string, unknown>[];

   /** `answer` came from an extract's copy: 200, servedBy extract, neither the decoy nor the late origin row. */
   function expectFromCopy(answer: Answer) {
      expect([answer.status, answer.body.message ?? null]).toEqual([200, null]);
      const text = JSON.stringify(answer.body);
      expect(text).not.toContain("DECOY");
      expect(text).not.toContain("ORIGIN_LATE");
      expect(text).not.toContain("999.99");
      expect(
         (answer.body.path as { servedBy?: { kind?: string } } | undefined)
            ?.servedBy?.kind,
      ).toBe("extract");
   }

   /** A refusal with `reason`, never a row. */
   function expectRefused(answer: Answer, status: number, reason: string) {
      expect([answer.status, answer.body.reason]).toEqual([status, reason]);
      const text = JSON.stringify(answer.body);
      expect(text).not.toContain("DECOY");
      expect(text).not.toContain("ORIGIN_LATE");
   }

   async function mcp<T>(fn: (client: Client) => Promise<T>): Promise<T> {
      const client = new Client({
         name: "extracts-surfaces",
         version: "1.0.0",
      });
      await client.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server!.mcpPort}/mcp`),
         ),
      );
      try {
         return await fn(client);
      } finally {
         await client.close();
      }
   }

   const toolText = (result: unknown) =>
      JSON.stringify((result as { content?: unknown }).content ?? result);

   /** The address the server bound `target` to (its log line), qualified. */
   function boundTable(target: string): string {
      for (const line of server!.output().split("\n")) {
         if (!line.includes("Extract target bound")) continue;
         if (!line.includes(`"packageName":"${PKG}"`)) continue;
         if (!line.includes(`"target":"${target}"`)) continue;
         const table = /"table":"([^"]+)"/.exec(line)?.[1];
         if (table) return table;
      }
      throw new Error(`no binding of ${target} in the server log`);
   }

   /**
    * Generation 1 of `target`, written by hand as its build writes one, in a
    * commit tagged with its address and generation; its manifest entry.
    * (Phase 3 does not yet plan a view or a query-shaped source target.)
    */
   async function buildByHand(
      target: string,
      columns: string,
      values: string,
   ): Promise<Record<string, unknown>> {
      const qualified = boundTable(target);
      const address = qualified.split(".")[2];
      const table = `${qualified}__g1`;
      const tag = JSON.stringify({
         publisherExtract: { address, generation: 1 },
      });
      const done = await asHost([
         "BEGIN TRANSACTION",
         `CALL credible.set_commit_message('malloy-publisher', 'extract', extra_info => '${tag}')`,
         `CREATE TABLE ${table} (${columns})`,
         `INSERT INTO ${table} VALUES ${values}`,
         "COMMIT",
         "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('credible')",
      ]);
      return {
         sourceEntityId: address,
         physicalTableName: `${address}__g1`,
         storageDestinationName: "credible",
         dataAsOf: new Date().toISOString(),
         extract: {
            target,
            address,
            generation: 1,
            snapshot: Number(done[0].s),
         },
      };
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
      await origin(async (c) => {
         await c.runSQL(
            "CREATE TABLE public.orders (id bigint primary key, account_id bigint, name text, amount numeric(12,2), created_at timestamptz)",
         );
         await c.runSQL(
            "INSERT INTO public.orders VALUES (1, 1, 'Acme', 100.25, '2024-01-01 03:00:00+00'), (2, 1, 'Acme', 50.10, '2024-01-02 23:30:00+00'), (3, 2, 'Globex', 10.00, '2024-01-03 12:00:00+00')",
         );
      });
      const data = tempDir("extract-surf-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      await asHost([
         "CREATE SCHEMA credible.extracts",
         "CREATE TABLE credible.main.customers AS SELECT * FROM (VALUES (1, 'Acme Corp'), (2, 'Globex Inc')) t(id, customer_name)",
         ...DECOYS,
      ]);
      const dir = tempDir("extract-surf-pkg-");
      cleanups.push(dir.cleanup);
      packageDir = dir.dir;
      fs.writeFileSync(
         path.join(packageDir, "publisher.json"),
         JSON.stringify({ name: PKG, version: "0.0.1" }),
      );
      fs.writeFileSync(path.join(packageDir, "surf.malloy"), SURF);
      fs.writeFileSync(path.join(packageDir, "report.malloy"), REPORT);
      fs.writeFileSync(path.join(packageDir, "nb.malloynb"), NOTEBOOK);

      server = await spawnServer({
         config: config(),
         env: { PUBLISHER_WATCH: ENV },
      });
      await server.waitUntilServing(150_000);

      // A standalone run builds every extract's first generation and binds it.
      const started = await post("/materializations", {});
      expect(started.status).toBeLessThan(300);
      let status = "";
      await pollUntil(async () => {
         const settled = await get(
            `/materializations/${String(started.body.id)}`,
         );
         status = String(settled.body.status ?? "");
         return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(status);
      }, 180_000);
      expect(status).toBe("MANIFEST_FILE_READY");
      const ran = await get(`/materializations/${String(started.body.id)}`);
      const entries = {
         ...((ran.body.manifest as { entries?: Record<string, unknown> })
            ?.entries ?? {}),
      };
      expect(Object.keys(entries).length).toBe(2);
      // The view and the query-shaped source, by hand; bound with the run's
      // own entries, as a host binds a manifest.
      for (const entry of [
         await buildByHand(
            "credible.s_by_acct",
            "account_id BIGINT, total DECIMAL(38,2), n BIGINT",
            "(1, 150.35, 2), (2, 10.00, 1)",
         ),
         await buildByHand(
            "credible.s_src",
            "id BIGINT, account_id BIGINT, name VARCHAR, amount DECIMAL(12,2)",
            "(1, 1, 'Acme', 100.25), (2, 1, 'Acme', 50.10), (3, 2, 'Globex', 10.00)",
         ),
      ]) {
         entries[String(entry.sourceEntityId)] = entry;
      }
      const file = path.join(packageDir, "manifest.json");
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries,
         }),
      );
      const bound = await fetch(`${base()}/packages/${PKG}`, {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: PKG, manifestLocation: file }),
      });
      expect([
         bound.status,
         ((await bound.json()) as { manifestBindingStatus?: string })
            .manifestBindingStatus,
      ]).toEqual([200, "bound"]);

      // The origin gains a row the build never read.
      await origin((c) =>
         c.runSQL(
            "INSERT INTO public.orders VALUES (99, 1, 'ORIGIN_LATE', 1.00, '2024-01-04 00:00:00+00')",
         ),
      );
   });

   afterAll(async () => {
      await server?.stop();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close().catch(() => undefined);
      while (cleanups.length > 0) cleanups.pop()!();
   });

   describe("the query surfaces answer only from the copy", () => {
      it("the query route: every kind of target, its readers, and REST queryName", async () => {
         for (const malloy of [
            "run: s_orders",
            "run: s_orders -> { group_by: name; aggregate: n is count() }",
            "run: s_reader -> { group_by: name; aggregate: revenue }",
            "run: s_base -> s_by_acct",
            "run: s_src -> { group_by: name; aggregate: total }",
            "run: s_src -> by_name",
            "run: s_table -> { group_by: name; aggregate: c }",
            "run: s_daily",
         ]) {
            const answer = await run("surf.malloy", malloy);
            expect(malloy).toBe(malloy);
            expectFromCopy(answer);
         }
         const named = await query("surf.malloy", { queryName: "s_orders" });
         expectFromCopy(named);
         expect(rows(named).map((r) => r.name)).toContain("Acme");
         expectFromCopy(
            await query("surf.malloy", {
               sourceName: "s_base",
               queryName: "s_by_acct",
            }),
         );
      });

      it("MCP execute_query", async () => {
         for (const [malloy, expected] of [
            ["run: s_reader -> { group_by: name; aggregate: revenue }", "Acme"],
            ["run: s_base -> s_by_acct", "150.35"],
         ] as const) {
            const result = await mcp((client) =>
               client.callTool({
                  name: "execute_query",
                  arguments: {
                     environmentName: ENV,
                     packageName: PKG,
                     modelPath: "surf.malloy",
                     query: malloy,
                  },
               }),
            );
            expect(result.isError ?? false).toBe(false);
            const text = toolText(result);
            expect(text).toContain(expected);
            expect(text).not.toContain("DECOY");
            expect(text).not.toContain("ORIGIN_LATE");
         }
      });

      it("a report's tile and a notebook's cell", async () => {
         expectFromCopy(
            await run(
               "report.malloy",
               "run: s_reader -> { group_by: name; aggregate: c }",
            ),
         );
         expectFromCopy(
            await run(
               "nb.malloynb",
               "run: s_src -> { group_by: name; aggregate: total }",
            ),
         );
      });

      it("compile_model's SQL reads neither the origin nor the decoy", async () => {
         for (const source of [
            "run: s_reader -> { aggregate: revenue }",
            "run: s_base -> s_by_acct",
            "run: s_src -> { aggregate: total }",
         ]) {
            const compiled = await post("/models/surf.malloy/compile", {
               source,
               includeSql: true,
            });
            expect(compiled.status).toBe(200);
            const sql = String(compiled.body.sql ?? "");
            expect(sql).not.toBe("");
            expect(sql).not.toContain("public");
            expect(sql.toLowerCase()).not.toMatch(/main\W+s_/);
         }
      });

      it("MCP get_context indexes and returns no decoy or late value", async () => {
         const result = await mcp((client) =>
            client.callTool({
               name: "get_context",
               arguments: {
                  scopes: [{ environment: ENV, package: PKG }],
                  search_targets: [
                     { target_type: "dimensional_value", search_text: "DECOY" },
                     {
                        target_type: "dimensional_value",
                        search_text: "ORIGIN_LATE",
                     },
                  ],
               },
            }),
         );
         // The search echoes its own text back; no source or value matched it.
         const payload = JSON.parse(
            String(
               (
                  (result as { content: { resource?: { text?: string } }[] })
                     .content[0].resource ?? {}
               ).text,
            ),
         ) as { sources?: unknown[]; unresolved_targets?: unknown[] };
         expect(payload.sources).toEqual([]);
         expect(payload.unresolved_targets?.length).toBe(2);
      });

      it("the build plan marks every extract's entry neverLive, and nothing else", async () => {
         const plan = await get("/build-plan");
         expect(plan.status).toBe(200);
         const sources = (plan.body.sources ?? {}) as Record<
            string,
            { neverLive?: boolean; extract?: unknown }
         >;
         const extracts = Object.values(sources).filter((s) => s.extract);
         // Phase 3 plans named query targets; each is never live.
         expect(extracts.length).toBe(2);
         for (const s of Object.values(sources)) {
            expect(s.neverLive === true).toBe(s.extract !== undefined);
         }
      });
   });

   describe("the connection routes never read a target's own table at package scope", () => {
      it("refuses raw SQL on the managed connection, whatever it names", async () => {
         for (const route of [
            "/sqlQuery",
            "/sqlSource",
            "/sqlTemporaryTable",
         ]) {
            for (const sqlStatement of [
               "SELECT * FROM s_orders",
               "SELECT * FROM credible.main.customers",
               "SELECT 1",
            ]) {
               const refused = await post(`/connections/credible${route}`, {
                  sqlStatement,
               });
               expectRefused(refused, 400, "EXTRACT_SQL_REFUSED");
               expect(String(refused.body.message)).toStartWith(
                  `extract-raw-sql: raw SQL on credible is refused in package ${PKG}, which declares extracts into it (credible.s_by_acct, credible.s_daily, credible.s_orders, credible.s_src)`,
               );
            }
         }
      });

      it("the environment's routes read the database as it is", async () => {
         const env = await post(
            "/connections/credible/sqlQuery",
            { sqlStatement: "SELECT name FROM credible.main.s_orders" },
            null,
         );
         expect(env.status).toBe(200);
         expect(JSON.stringify(env.body)).toContain("DECOY");
      });

      it("leaves a target out of a listing, and refuses a read of it in every spelling", async () => {
         const listed = await get("/connections/credible/schemas/main/tables");
         expect(listed.status).toBe(200);
         const names = (listed.body as unknown as { resource?: string }[]).map(
            (t) => String(t.resource ?? ""),
         );
         expect(names.some((n) => /customers/.test(n))).toBe(true);
         expect(
            names.some((n) => /s_orders|s_src|s_daily|s_by_acct/.test(n)),
         ).toBe(false);
         const envListed = await get(
            "/connections/credible/schemas/main/tables",
            null,
         );
         expect(JSON.stringify(envListed.body)).toContain("s_orders");
         for (const [schema, table] of [
            ["main", "s_orders"],
            ["main", "S_ORDERS"],
            ["main", '"s_orders"'],
            ["main", "credible.main.s_orders"],
            ["s_orders", "s_orders"],
         ]) {
            for (const suffix of ["", "?include=collations", "/stats"]) {
               const read = await get(
                  `/connections/credible/schemas/${encodeURIComponent(schema)}/tables/${encodeURIComponent(table)}${suffix}`,
               );
               expect([
                  schema,
                  table,
                  suffix,
                  read.status,
                  read.body.reason,
               ]).toEqual([
                  schema,
                  table,
                  suffix,
                  400,
                  "EXTRACT_TARGET_REFUSED",
               ]);
               expect(JSON.stringify(read.body)).not.toContain("DECOY");
            }
         }
         const customers = await get(
            "/connections/credible/schemas/main/tables/customers",
         );
         expect(customers.status).toBe(200);
      });

      it("MCP search_database_schema leaves the target out and refuses to describe it", async () => {
         const listed = await mcp((client) =>
            client.callTool({
               name: "search_database_schema",
               arguments: {
                  environmentName: ENV,
                  connectionName: "credible",
                  packageName: PKG,
                  schemaName: "main",
               },
            }),
         );
         const text = toolText(listed);
         expect(text).toContain("customers");
         expect(text).not.toContain("s_orders");
         expect(text).not.toContain("Ignored packageName");
         const described = await mcp((client) =>
            client.callTool({
               name: "search_database_schema",
               arguments: {
                  environmentName: ENV,
                  connectionName: "credible",
                  packageName: PKG,
                  schemaName: "main",
                  tableName: "s_orders",
               },
            }),
         );
         expect(toolText(described)).not.toContain("DECOY");
         expect(toolText(described)).not.toContain("999.99");
      });
   });

   describe("the runs rules", () => {
      it("a refinement's where: on a plain projection answers from the copy", async () => {
         const q = await run(
            "surf.malloy",
            "run: s_orders + { where: account_id = 1 }",
         );
         expectFromCopy(q);
         expect(rows(q).length).toBe(2);
         const v = await run(
            "surf.malloy",
            "run: s_base -> s_by_acct + { where: account_id = 1 }",
         );
         expectFromCopy(v);
         expect(rows(v)).toEqual([{ account_id: 1, total: 150.35, n: 2 }]);
         // A later stage always compiles, and filters the copy's rows.
         expectFromCopy(
            await run(
               "surf.malloy",
               "run: s_base -> s_by_acct -> { where: total > 1; select: * }",
            ),
         );
      });

      it("a refinement's where: on a measure output, or an output the target defines, is EXTRACT_REFINEMENT_REFUSED", async () => {
         const view = await run(
            "surf.malloy",
            "run: s_base -> s_by_acct + { where: total > 1 }",
         );
         expectRefused(view, 400, "EXTRACT_REFINEMENT_REFUSED");
         expect(view.body.extract).toEqual({
            target: "credible.s_by_acct",
            sourceName: "s_base",
            viewName: "s_by_acct",
            modelPath: "surf.malloy",
         });
         expect(String(view.body.message)).toStartWith(
            "EXTRACT_REFINEMENT_REFUSED: the extract into credible.s_by_acct (view s_base.s_by_acct in surf.malloy) cannot answer: a refinement of it cannot be answered from its stored copy (its where: names total,",
         );
         for (const malloy of [
            "run: s_daily + { where: n > 0 }",
            "run: s_daily + { where: d > @2024-01-01 }",
         ]) {
            const refused = await run("surf.malloy", malloy);
            expectRefused(refused, 400, "EXTRACT_REFINEMENT_REFUSED");
            expect(refused.body.extract).toEqual({
               target: "credible.s_daily",
               queryName: "s_daily",
               modelPath: "surf.malloy",
            });
         }
         const viaMcp = await mcp((client) =>
            client.callTool({
               name: "execute_query",
               arguments: {
                  environmentName: ENV,
                  packageName: PKG,
                  modelPath: "surf.malloy",
                  query: "run: s_daily + { where: n > 0 }",
               },
            }),
         );
         expect(viaMcp.isError).toBe(true);
         expect(toolText(viaMcp)).toContain("EXTRACT_REFINEMENT_REFUSED");
         const compiled = await post("/models/surf.malloy/compile", {
            source: "run: s_daily + { where: n > 0 }",
         });
         expectRefused(compiled, 400, "EXTRACT_REFINEMENT_REFUSED");
      });

      it("a timezone: query over a stored truncation is EXTRACT_TIMEZONE_REFUSED, naming the field", async () => {
         for (const malloy of [
            "run: s_daily_reader -> { timezone: 'America/New_York'; group_by: d2 }",
            "run: s_daily + { timezone: 'America/New_York' }",
         ]) {
            const refused = await run("surf.malloy", malloy);
            expectRefused(refused, 400, "EXTRACT_TIMEZONE_REFUSED");
            expect(refused.body.extract).toEqual({
               target: "credible.s_daily",
               queryName: "s_daily",
               modelPath: "surf.malloy",
               field: "d",
            });
            expect(String(refused.body.message)).toBe(
               "EXTRACT_TIMEZONE_REFUSED: the extract into credible.s_daily (query s_daily in surf.malloy) cannot answer: a timezone: query reads a stored truncation its copy holds in the build's zone (d). Its readers are answered only from its own table, never from its origin or from another table of credible.",
            );
         }
         // One that reads no truncation answers from the copy.
         expectFromCopy(
            await run(
               "surf.malloy",
               "run: s_daily_reader -> { timezone: 'America/New_York'; group_by: account_id; aggregate: k is n.sum() }",
            ),
         );
      });

      it("names each target whose refinement filters the stored output, at load", async () => {
         const pkg = await get("");
         const warnings = (
            (pkg.body.warnings ?? []) as { code?: string; message?: string }[]
         ).filter((w) => w.code === "extract-refinement-filters-output");
         expect(warnings.map((w) => w.message)).toEqual([
            "surf.malloy:21: [extract-refinement-filters-output] query s_daily uses limit: a refinement of it filters the stored output, not pg.table('public.orders')'s rows, so it can answer differently from live.",
         ]);
      });
   });
});
