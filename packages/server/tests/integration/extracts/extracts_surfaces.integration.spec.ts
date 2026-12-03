// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extracts, phase 4: an extract's readers fail closed on every surface, with
 * its table dropped and a decoy `main.<target>` present in the managed
 * database from before the server starts. Each surface either fails
 * `EXTRACT_NOT_BUILT` or refuses; none reads the decoy. The surfaces
 * extracts_binding.integration.spec.ts covers (the REST query route, a data
 * app's named view, a grid report, MCP `execute_query`, `get_context`,
 * `compile_model`) are not repeated; this spec adds the rest:
 *
 * - the raw-SQL and introspection routes, package scoped, and the MCP schema
 *   search over them;
 * - a notebook (`.malloynb`) and a linear report;
 * - a query rooted at the extract query itself, by every query surface
 *   (`EXTRACT_QUERY_NOT_RUNNABLE`, 400), never run against the origin;
 * - a stored source over a reader, by every route (`extract-reader-stored`,
 *   a declaration finding), a rollup's, a v1 `#@ persist` source's and
 *   `#@ preaggregate`'s among them, and one reached through an import; and a
 *   persisted view or query that never reads a reader, which loads;
 * - the scheduler, running a package whose file holds a reader beside a
 *   `storage=` source of its own origin (served from the served copy, which
 *   never reads the decoy) and a `storage=` source over the bound
 *   connection (never built).
 *
 * A real server process over a DuckLake catalog in Postgres (the managed
 * database and a storage destination of one name, `credible`) and a
 * Postgres origin. Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres
 * server the test may create and drop databases on.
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

setDefaultTimeout(240_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

const EXTRACT = `#(extract) into="credible.orders" bytewise=["name"] freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id, account_id, name, amount }
`;

/** Readers, a notebook and a linear report over them. */
const SALES = `${EXTRACT}
source: orders is credible.table('orders') extend {
  measure: order_count is count()
  view: by_name is { group_by: name; aggregate: order_count }
}

source: customers is credible.table('customers') extend {
  measure: customer_count is count()
}
`;

const NOTEBOOK = `>>>markdown
# Orders
>>>malloy
import "sales.malloy"
>>>malloy
run: orders -> { aggregate: order_count }
`;

const LINEAR = `##| artifact { layout=linear title="Orders story"
  tiles=[ "orders -> by_name" ]
}
|##
import "sales.malloy"
`;

/** A selective import's rename of the extract query: still not runnable. */
const RENAMED = `import { oe is orders_extract, customers } from "sales.malloy"
`;

/**
 * The scheduler's package: a reader beside a stored source of its own
 * origin (the served copy holds both), and a stored source over the bound
 * connection that is not a reader.
 */
const MIXED = `${EXTRACT}
source: orders is credible.table('orders') extend {
  measure: order_count is count()
}

#(materialize) storage="credible"
source: pg_orders is pg.table('public.orders') extend {
  measure: n is count()
}

#(materialize) storage="credible"
source: cust_stored is credible.table('customers') extend {
  measure: k is count()
}
`;

/** Every route that would store a reader: each fails the load. */
const STORED = `${EXTRACT}
source: orders is credible.table('orders') extend {
  measure: n is count()
  #(rollup) grain=["name"]
  measure: total is amount.sum()
  #@ persist
  view: by_name is { group_by: name; aggregate: n }
}

#(materialize)
source: daily is orders -> { group_by: name; aggregate: n }

#(materialize) storage="credible"
source: daily_lake is orders -> { group_by: name; aggregate: n }

source: cust is credible.table('customers') extend {
  join_many: o is orders on o.account_id = id
}
#(materialize)
source: cust_orders is cust extend { measure: c is o.count() }

source: cust_rolled is credible.table('customers') extend {
  join_many: o is orders on o.account_id = id
  #(rollup) grain=["customer_name"]
  measure: k is count()
}
`;

/** v1 routes: a `#@ persist` source and a `#@ preaggregate` over a reader. */
const STORED_V1 = `##! experimental { persistence composite_sources }
${EXTRACT}
source: orders is credible.table('orders') extend {
  measure: n is count()
  #@ preaggregate grain="name"
  measure: total is amount.sum()
}

#@ persist name="v1_daily"
source: v1_daily is orders -> { group_by: name; aggregate: n }
`;

/** A reader declared in one file and stored in another that imports it. */
const IMPORTED_READER = `${EXTRACT}
source: orders is credible.table('orders') extend { measure: n is count() }
`;
const IMPORTING = `import "readers.malloy"

#(materialize)
source: imported_daily is orders -> { group_by: name; aggregate: n }
`;

/**
 * A source joining a reader, with a persisted view and a persisted named
 * query that never read it, and a view whose own extend joins a reader it
 * never uses: none stores the extract's rows, so the package loads.
 */
const VIEWS_OK = `${EXTRACT}
source: orders is credible.table('orders') extend { measure: n is count() }

source: cust is credible.table('customers') extend {
  join_many: o is orders on o.account_id = id
  measure: k is count()
  #@ persist
  view: by_cust is { group_by: customer_name; aggregate: k }
  #@ persist
  view: by_cust_unjoined is {
    extend: { join_one: x is orders on x.id = id }
    group_by: customer_name
    aggregate: k
  }
}

#@ persist
query: q_three is cust -> { group_by: customer_name; aggregate: k }
`;

/** No extract: reads the managed database's own `main.orders`, the decoy. */
const PLAIN = `source: orders is credible.table('orders') extend {
  measure: order_count is count()
}
`;

type Answer = { status: number; body: Record<string, unknown> };

describe.skipIf(!url)("extracts: readers fail closed on every surface", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extracts_s_catalog_${token}`;
   const originDb = `extracts_s_origin_${token}`;
   let admin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   const dirs: Record<string, string> = {};
   let server: SpawnedServer | undefined;

   /** The host's own writer on the catalog. */
   async function asHost(statements: readonly string[]): Promise<void> {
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

   function config(packages: string[]) {
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      return {
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: packages.map((name) => ({
                  name,
                  location: dirs[name],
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
      };
   }

   const api = (sub: string) =>
      `${server!.baseUrl}/api/v0/environments/${ENV}/${sub}`;

   async function post(sub: string, body: unknown): Promise<Answer> {
      const res = await fetch(api(sub), {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      const text = await res.text();
      let parsed: Record<string, unknown>;
      try {
         parsed = JSON.parse(text) as Record<string, unknown>;
      } catch {
         parsed = { text };
      }
      return { status: res.status, body: parsed };
   }

   async function get(sub: string): Promise<Answer> {
      const res = await fetch(api(sub));
      const text = await res.text();
      let parsed: Record<string, unknown>;
      try {
         parsed = JSON.parse(text) as Record<string, unknown>;
      } catch {
         parsed = { text };
      }
      return { status: res.status, body: parsed };
   }

   const run = (pkg: string, model: string, malloy: string) =>
      post(`packages/${pkg}/models/${model}/query`, {
         query: malloy,
         compactJson: true,
      });

   const rows = (answer: Answer) =>
      JSON.parse(String(answer.body.result)) as Record<string, unknown>[];

   /** EXTRACT_NOT_BUILT, 409, never a row of the decoy. */
   function expectNotBuilt(answer: Answer) {
      expect([answer.status, answer.body.reason]).toEqual([
         409,
         "EXTRACT_NOT_BUILT",
      ]);
      expect(JSON.stringify(answer.body)).not.toContain("DECOY");
   }

   /** A refusal (4xx), never a row of the decoy. */
   function expectRefused(answer: Answer, code: string) {
      expect([answer.status, answer.body.reason]).toEqual([
         400,
         code === "extract-raw-sql"
            ? "EXTRACT_SQL_REFUSED"
            : "EXTRACT_TARGET_REFUSED",
      ]);
      expect(JSON.stringify(answer.body)).toContain(code);
      expect(JSON.stringify(answer.body)).not.toContain("DECOY");
   }

   async function mcp<T>(fn: (client: Client) => Promise<T>): Promise<T> {
      const client = new Client({ name: "extracts-p4", version: "1.0.0" });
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
      // A binary collation, so a stored source of its strings may serve.
      await admin.runSQL(
         `CREATE DATABASE ${originDb} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
      );
      const origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, account_id bigint, name text, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 1, 'Acme', 100.25), (2, 1, 'Acme', 50.10), (3, 2, 'Globex', 10.00)",
      );
      await origin.close();
      const data = tempDir("extracts-s-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      // The decoy exists before the server starts; no extract table does.
      await asHost([
         "CREATE SCHEMA credible.extracts",
         "CREATE TABLE credible.main.customers AS SELECT * FROM (VALUES (1, 'Acme Corp'), (2, 'Globex Inc')) t(id, customer_name)",
         "CREATE TABLE credible.main.orders AS SELECT 666::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY'::VARCHAR AS name, 999999.99::DECIMAL(12,2) AS amount",
      ]);
      const packages: Record<
         string,
         { files: Record<string, string>; manifest?: Record<string, unknown> }
      > = {
         sales: {
            files: {
               "sales.malloy": SALES,
               "nb.malloynb": NOTEBOOK,
               "story.malloy": LINEAR,
               "renamed.malloy": RENAMED,
            },
         },
         mixed: {
            files: { "mixed.malloy": MIXED },
            manifest: {
               scope: "version",
               materialization: { schedule: "* * * * *" },
            },
         },
         stored: { files: { "stored.malloy": STORED } },
         stored_v1: { files: { "stored_v1.malloy": STORED_V1 } },
         stored_import: {
            files: {
               "readers.malloy": IMPORTED_READER,
               "importing.malloy": IMPORTING,
            },
         },
         views_ok: { files: { "views_ok.malloy": VIEWS_OK } },
         plain: { files: { "plain.malloy": PLAIN } },
      };
      for (const [name, { files, manifest }] of Object.entries(packages)) {
         const dir = tempDir(`extracts-s-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "1.0.0", ...manifest }),
         );
         for (const [file, text] of Object.entries(files)) {
            fs.writeFileSync(path.join(dir.dir, file), text);
         }
         dirs[name] = dir.dir;
      }
      server = await spawnServer({
         config: config([
            "sales",
            "mixed",
            "stored",
            "stored_v1",
            "stored_import",
            "views_ok",
            "plain",
         ]),
         env: {
            PUBLISHER_MATERIALIZATION_SCHEDULER_ENABLED: "true",
            PUBLISHER_MATERIALIZATION_SCHEDULER_INTERVAL_MS: "1000",
         },
      });
      await server.waitUntilServing(150_000);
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

   it("the control: a package with no extract reads the decoy", async () => {
      const plain = await run(
         "plain",
         "plain.malloy",
         "run: orders -> { group_by: name }",
      );
      expect(rows(plain)).toEqual([{ name: "DECOY" }]);
   });

   describe("the raw-SQL and introspection routes", () => {
      it("refuse raw SQL at package scope on a connection the package binds extracts into, whatever it names", async () => {
         for (const sql of [
            "SELECT name FROM orders",
            "SELECT name FROM main.orders",
            "SELECT name FROM credible.main.orders",
            "SELECT customer_name FROM credible.main.customers",
         ]) {
            for (const route of [
               "sqlQuery",
               "sqlSource",
               "sqlTemporaryTable",
            ]) {
               expectRefused(
                  await post(`packages/sales/connections/credible/${route}`, {
                     sqlStatement: sql,
                  }),
                  "extract-raw-sql",
               );
            }
         }
      });

      it("leave every other connection, and every other package, as they were", async () => {
         const origin = await post(`packages/sales/connections/pg/sqlQuery`, {
            sqlStatement: "SELECT count(*) AS n FROM public.orders",
         });
         expect(origin.status).toBe(200);
         // The environment's route reads the managed database as it is,
         // under no package's name; so does a package with no extract.
         for (const route of [
            "connections/credible/sqlQuery",
            "packages/plain/connections/credible/sqlQuery",
         ]) {
            const answer = await post(route, {
               sqlStatement: "SELECT name FROM orders",
            });
            expect([route, answer.status]).toEqual([route, 200]);
         }
      });

      it("leave a declared target out of a table listing, and refuse a read of its columns or stats", async () => {
         const listed = await get(
            "packages/sales/connections/credible/schemas/main/tables",
         );
         expect(listed.status).toBe(200);
         const names = JSON.stringify(listed.body);
         expect(names).toContain("customers");
         expect(names).not.toMatch(/"(credible\.)?(main\.)?orders"/);
         expect(names).not.toContain("DECOY");
         for (const sub of [
            "packages/sales/connections/credible/schemas/main/tables/orders",
            "packages/sales/connections/credible/schemas/main/tables/orders?include=collations",
            "packages/sales/connections/credible/schemas/main/tables/orders/stats",
         ]) {
            expectRefused(await get(sub), "extract-target-introspection");
         }
         const customers = await get(
            "packages/sales/connections/credible/schemas/main/tables/customers",
         );
         expect(customers.status).toBe(200);
         // The environment's listing still names the database's own table.
         const env = await get("connections/credible/schemas/main/tables");
         expect(JSON.stringify(env.body)).toContain("orders");
      });

      it("hold the MCP schema search, which reads them, to the same policy", async () => {
         const result = (await mcp((client) =>
            client.callTool({
               name: "search_database_schema",
               arguments: {
                  environmentName: ENV,
                  packageName: "sales",
                  connectionName: "credible",
                  schemaName: "main",
               },
            }),
         )) as { content?: unknown };
         const text = JSON.stringify(result.content);
         expect(text).toContain("customers");
         expect(text).not.toMatch(/\\"(name|tableName)\\":\\"orders\\"/);
         expect(text).not.toContain("DECOY");
      });
   });

   it("a notebook's cell and a linear report's tile fail EXTRACT_NOT_BUILT", async () => {
      expectNotBuilt(
         await run(
            "sales",
            "nb.malloynb",
            "run: orders -> { aggregate: order_count }",
         ),
      );
      expectNotBuilt(
         await run("sales", "story.malloy", "run: orders -> by_name"),
      );
   });

   async function loadErrorOf(pkg: string): Promise<string> {
      const status = (await (
         await fetch(`${server!.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      return (
         (status.loadErrors ?? []).find((e) => e.package === pkg)?.message ?? ""
      );
   }

   /** Every `<file>:<line>: [extract-reader-stored] <name> stores …` line, by name. */
   function readerStoredLines(message: string): Map<string, string> {
      const out = new Map<string, string>();
      for (const line of message.split("\n")) {
         const m =
            /^([^:\s]+\.malloy):(\d+): \[extract-reader-stored\] (\S+) stores a table over (\S+), which reads the extract into credible\.orders: an extract's refresh would not rebuild it\. Read \4 live, or store over the extract query's own source$/.exec(
               line,
            );
         if (m) out.set(m[3], `${m[1]}:${m[2]}`);
      }
      return out;
   }

   it("a stored source over a reader fails the load, in the contract's words, by every route", async () => {
      const message = await loadErrorOf("stored");
      expect(message).toStartWith(
         "The package's #(extract) declarations cannot be bound:\n",
      );
      const lines = readerStoredLines(message);
      // By author name, never a plan's generated one.
      expect([...lines.keys()].sort()).toEqual([
         "by_name",
         "cust_orders",
         "cust_rolled",
         "daily",
         "daily_lake",
         "orders",
      ]);
      expect(lines.get("daily")).toBe("stored.malloy:13");
      expect(message).not.toContain("__rollup__");
      expect(message).not.toContain("__view");
      expect(message).not.toContain("upstream_unread");
   });

   it("a v1 #@ persist source and a #@ preaggregate over a reader fail the load too", async () => {
      const lines = readerStoredLines(await loadErrorOf("stored_v1"));
      expect([...lines.keys()].sort()).toEqual(["orders", "v1_daily"]);
   });

   it("a reader reached through an import is stored by no other file", async () => {
      const lines = readerStoredLines(await loadErrorOf("stored_import"));
      expect([...lines.entries()]).toEqual([
         ["imported_daily", "importing.malloy:4"],
      ]);
   });

   it("a persisted view or query that never reads a reader loads, a view whose own join to one goes unused included", async () => {
      expect(await loadErrorOf("views_ok")).toBe("");
      const plan = await get("packages/views_ok/build-plan");
      expect(plan.status).toBe(200);
   });

   describe("a query rooted at the extract query is refused 400 EXTRACT_QUERY_NOT_RUNNABLE on every surface", () => {
      function expectNotRunnable(answer: Answer) {
         expect([answer.status, answer.body.reason]).toEqual([
            400,
            "EXTRACT_QUERY_NOT_RUNNABLE",
         ]);
         expect(answer.body.extract).toEqual({
            target: "credible.orders",
            queryName: "orders_extract",
            modelPath: "sales.malloy",
         });
         // Never the origin's rows (Acme, Globex) nor the decoy's.
         for (const text of ["Acme", "Globex", "DECOY"]) {
            expect(JSON.stringify(answer.body)).not.toContain(text);
         }
      }

      it("REST queryName, as a data app names it, and ad-hoc run: in every form", async () => {
         expectNotRunnable(
            await post("packages/sales/models/sales.malloy/query", {
               queryName: "orders_extract",
               compactJson: true,
            }),
         );
         for (const malloy of [
            "run: orders_extract",
            "run: orders_extract -> { aggregate: c is count() }",
            "run: orders_extract + { limit: 1 }",
            // A line comment ends only at a line feed or the end of the
            // text: before a bare carriage return what follows is code.
            "run: orders -> { aggregate: order_count } --x\r run: orders_extract",
            "run: orders -> { aggregate: order_count } //x\r run: orders_extract",
            // The review's two queries, exactly.
            "source: s is orders extend { dimension: d is 1 --1\r } run: orders_extract",
            "source: s is orders extend { dimension: d is 1 //1\r } run: orders_extract",
            // Malloy runs the last run:, so a first one hides nothing.
            "run: orders -> { aggregate: order_count }\nrun: orders_extract",
         ]) {
            expectNotRunnable(await run("sales", "sales.malloy", malloy));
         }
         // A name in a string or a comment is no reference: these reach the
         // reader, whose extract is not built.
         for (const malloy of [
            "run: orders -> { aggregate: order_count; where: name = 'orders_extract' }",
            "// orders_extract\nrun: orders -> { aggregate: order_count }",
         ]) {
            expectNotBuilt(await run("sales", "sales.malloy", malloy));
         }
         // A selective import's rename of it.
         expectNotRunnable(
            await run("sales", "renamed.malloy", "run: oe -> { select: id }"),
         );
      });

      it("a report's tile and a notebook's cell", async () => {
         expectNotRunnable(
            await run("sales", "story.malloy", "run: orders_extract"),
         );
         expectNotRunnable(
            await run("sales", "nb.malloynb", "run: orders_extract"),
         );
      });

      it("MCP execute_query, as a resource error", async () => {
         const result = (await mcp((client) =>
            client.callTool({
               name: "execute_query",
               arguments: {
                  environmentName: ENV,
                  packageName: "sales",
                  modelPath: "sales.malloy",
                  queryName: "orders_extract",
               },
            }),
         )) as { isError?: boolean; content?: unknown };
         expect(result.isError).toBe(true);
         const text = JSON.stringify(result.content);
         expect(text).toContain("EXTRACT_QUERY_NOT_RUNNABLE");
         expect(text).not.toContain("Acme");
         expect(text).not.toContain("internal");
      });

      it("never by the scheduler: no plan entry stores the extract query", async () => {
         const plan = await get("packages/mixed/build-plan");
         expect(JSON.stringify(plan.body)).not.toContain(
            '"name":"orders_extract"',
         );
      });
   });

   describe("the scheduler, over a file whose served copy holds a reader", () => {
      let runs: { status?: string; error?: string }[] = [];

      beforeAll(async () => {
         // The every-minute schedule fires on the next minute.
         const settled = await pollUntil(
            async () => {
               const listed = await get("packages/mixed/materializations");
               runs = (
                  Array.isArray(listed.body)
                     ? listed.body
                     : ((listed.body.materializations as unknown[]) ?? [])
               ) as { status?: string; error?: string }[];
               const failed = runs.find((r) =>
                  ["FAILED", "CANCELLED"].includes(String(r.status)),
               );
               if (failed) {
                  throw new Error(
                     `the scheduled run ended ${failed.status}: ${failed.error}`,
                  );
               }
               return runs.some((r) => r.status === "MANIFEST_FILE_READY");
            },
            150_000,
            1_000,
         );
         expect(settled).toBe(true);
      });

      it("builds the origin's stored source and serves it from the served copy, never reading the decoy", async () => {
         expect(JSON.stringify(runs)).not.toContain("DECOY");
         const served = await run(
            "mixed",
            "mixed.malloy",
            "run: pg_orders -> { aggregate: n }",
         );
         expect([served.status, rows(served)]).toEqual([200, [{ n: 3 }]]);
         // From its stored table, through the served copy of the file the
         // reader is in.
         expect(
            (served.body.path as { servedBy?: { kind?: string } } | undefined)
               ?.servedBy?.kind,
         ).toBe("materialized");
         // The reader beside it, in the same file, is answered only from its
         // extract, which is not built.
         expectNotBuilt(
            await run(
               "mixed",
               "mixed.malloy",
               "run: orders -> { aggregate: order_count }",
            ),
         );
      });

      it("never builds a storage= source over the bound connection; it answers through the binding", async () => {
         const plan = await get("packages/mixed/build-plan");
         const planned = Object.values(
            (plan.body.sources as Record<string, { name?: string }>) ?? {},
         ).map((s) => s.name);
         expect(planned).not.toContain("cust_stored");
         const answer = await run(
            "mixed",
            "mixed.malloy",
            "run: cust_stored -> { aggregate: k }",
         );
         expect([answer.status, rows(answer)]).toEqual([200, [{ k: 2 }]]);
      });
   });
});
