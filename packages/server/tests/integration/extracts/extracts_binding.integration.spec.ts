// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extracts, bound at load: a package's readers of `#(extract) into=` compile
 * to its own physical table in the managed database, never the origin and
 * never a same-named table of the database's own `main`, on every serving
 * surface, and no package reads another's extract.
 *
 * A real server process over a DuckLake catalog in Postgres (the managed
 * database, configured as a `managed` connection and a storage destination
 * of one name, `credible`, or in one case a destination named `store`) and
 * a Postgres origin. Nothing builds an extract
 * yet, so the spec builds a generation by hand, as the host's writer, at
 * `<address>__g<generation>` for the address the server logs when it binds
 * the target, and binds it with a manifest entry, as the host does.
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

setDefaultTimeout(180_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

/** Package A: the design's shape, a join to the database's own table, a view a data app runs. */
const SALES = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> {
  select: id, account_id
    #(column) compare="exact"
    name, amount
}

source: orders is credible.table('orders') extend {
  measure: revenue is amount.sum()
  measure: order_count is count()
  #(index)
  dimension: order_name is name
  view: by_name is { group_by: name; aggregate: order_count }
}

source: orders_c is credible.table('orders') extend {
  join_one: customers is credible.table('customers') on account_id = customers.id
  measure: order_count is count()
}

source: customers is credible.table('customers') extend {
  measure: customer_count is count()
}
`;

/** Its report: a page whose tiles run through the query route under its own path. */
const REPORT = `##| artifact { layout="grid" title="Orders"
  tiles=[ "orders -> by_name" ]
}
|##
import "sales.malloy"
`;

/** Package B: its own extract into the same target, and nothing else of A's. */
const OTHER = `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id, name }

source: mine is credible.table('orders') extend {
  measure: n is count()
}
`;

/** No extract: reads the managed database's own \`main.orders\`, the decoy, when it exists. */
const PLAIN = `source: orders is credible.table('orders') extend {
  measure: order_count is count()
  #(index)
  dimension: order_name is name
}
`;

/**
 * A served copy with a reader in it: a stored table of the database's own,
 * joined, in an extension, to an extract's reader. The copy re-roots the
 * stored table onto the destination and would move the join's table there
 * too, to `main.<target>`, which only the target denial stops.
 */
const SERVED = `##! experimental.persistence
#(extract) into="credible.sorders" freshness.window="1h"
query: so_extract is pg.table('public.orders') -> { select: id, account_id, name }

#(materialize)
source: kept is credible.table('customers') extend { primary_key: id }

source: kept_x is kept extend {
  join_many: o is credible.table('sorders') on id = o.account_id
  measure: n is o.count()
}
`;

/**
 * What a package that extracts into a managed database stores of that
 * database's own tables: a source, and an incremental one, and a
 * `.sql()` source over one, which is never stored. Its extract is built over a stored source of another database: one
 * over a managed database's own table fails the load.
 */
const MOVED = `##! experimental.persistence
#(materialize)
source: mv_kept is credible.table('mv_customers') extend { primary_key: id }

#(materialize)
source: mv_orders is pg.table('public.orders') extend { measure: orders is count() }

#(extract) into="credible.mv_copy" freshness.window="1h"
query: mv_copy_extract is mv_orders -> { select: id, name }
source: mv_copy is credible.table('mv_copy') extend { measure: n is count() }

#(materialize) refresh="incremental" watermark="id"
source: mv_events is credible.table('mv_events') -> { select: id, amount }

source: mv_sql is credible.sql("SELECT id FROM credible.main.mv_events")
`;

/**
 * Each kind of stored table, in the managed database, and a source in its own
 * connection's. The extract gives the package a view of the managed
 * connection that refuses every catalog probe.
 */
const COUNTED = `##! experimental.persistence
#(extract) into="credible.ct_copy" freshness.window="1h"
query: ct_copy_extract is pg.table('public.orders') -> { select: id, name }

#(materialize)
source: ct_source is credible.table('mv_customers') extend { primary_key: id }

#(materialize) refresh="incremental" watermark="id"
source: ct_events is credible.table('mv_events') -> { select: id, amount }

source: ct_base is credible.table('mv_customers') extend {
  #(rollup) grain=[customer_name]
  measure: n is count()
  #(materialize)
  view: ct_view is { group_by: customer_name; aggregate: rows_in is count() }
}

#(materialize)
query: ct_query is credible.table('mv_customers') -> { group_by: customer_name }

#(materialize)
source: ct_origin is pg.table('public.orders') extend { measure: orders is count() }
`;

/** The managed database's own tables that {@link MOVED} reads. */
const MOVED_TABLES = [
   "CREATE OR REPLACE TABLE credible.main.mv_customers AS SELECT * FROM (VALUES (1, 'Acme Corp'), (2, 'Globex Inc')) t(id, customer_name)",
   "CREATE OR REPLACE TABLE credible.main.mv_events AS SELECT 1::BIGINT AS id, 1::INTEGER AS amount",
];

/**
 * Readers built on the targets themselves: on a named query target, on a
 * named query that calls a view target, and the primary form, a
 * query-shaped source target whose extension adds measures, a view and a
 * join to another query-shaped source target.
 */
const READERS = `#(extract) into="credible.r_orders_q"
query: r_orders_q is pg.table('public.orders') -> { select: id, account_id, name, amount }

source: r_orders is r_orders_q extend { measure: revenue is amount.sum() }

source: rbase is pg.table('public.orders') extend {
  #(extract) into="credible.r_by_acct"
  view: r_by_acct is { group_by: account_id; aggregate: n is count() }
}
query: r_by_acct_q is rbase -> r_by_acct
source: r_acct is r_by_acct_q extend { measure: total_n is n.sum() }

#(extract) into="credible.r_accounts"
source: r_accounts is pg.table('public.orders') -> {
  group_by: account_id
  aggregate: acct_orders is count()
} extend {
  primary_key: account_id
}

#(extract) into="credible.r_sales"
source: r_sales is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
  view: by_name is { group_by: name; aggregate: revenue; order_by: name }
  join_one: acct is r_accounts on account_id = acct.account_id
}
`;

/** A named query target and a reader built on it, for stored sources to read. */
const STORED_A = `#(extract) into="credible.st_q"
query: st_q is pg.table('public.orders') -> { select: id, account_id, name, amount }
source: st_reader is st_q extend { measure: revenue is amount.sum() }
`;

/** A second file building on readers.malloy's targets. */
const READERS2 = `import "readers.malloy"

source: r_orders2 is r_orders_q extend { measure: revenue2 is amount.sum() }
source: r_sales2 is r_sales extend { measure: sales_count is count() }
`;

/**
 * Gates written outside a query-shaped source target's copied query (on its
 * own source, in its extension) apply at query time over the copy; a gate
 * on a source the copied query reads refuses the extract.
 */
const GATED = `##! experimental.givens

given:
  ROLE :: string
given:
  NAME :: string
given:
  ACCOUNT :: number

#(extract) into="credible.g_sales"
#(authorize) 'admin' = $ROLE
source: g_sales is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
}

#(extract) into="credible.f_sales"
#(access_filter) name = $NAME
source: f_sales is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
}

#(extract) into="credible.w_sales"
source: w_sales is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  where: account_id = $ACCOUNT
  measure: revenue is amount.sum()
}

#(extract) into="credible.o_up"
source: o_up is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
}

#(extract) into="credible.o_down"
source: o_down is credible.table('o_up') -> { select: id, amount } extend {
  measure: revenue is amount.sum()
}
`;

/**
 * Extracts whose copied query reads a gated source, directly or as a chain
 * over a gated upstream target: an author's finding, which fails the load.
 */
const GATED_REFUSED = `##! experimental.givens

given:
  ROLE :: string

#(extract) into="credible.gr_sales"
#(authorize) 'admin' = $ROLE
source: gr_sales is pg.table('public.orders') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
}

#(authorize) 'admin' = $ROLE
source: locked is pg.table('public.orders')

#(extract) into="credible.l_sales"
source: l_sales is locked -> { select: id, amount } extend {
  measure: revenue is amount.sum()
}

#(extract) into="credible.g_down"
source: g_down is credible.table('gr_sales') -> { select: id, amount } extend {
  measure: revenue is amount.sum()
}

#(extract) into="credible.g_down_full"
source: g_down_full is credible.table('credible.main.gr_sales') -> {
  select: id, amount
} extend {
  measure: revenue is amount.sum()
}
`;

/** Two query-shaped source targets from two origins, joined in one's extension. */
const XCONN = `#(extract) into="credible.x_accounts"
source: x_accounts is pg2.table('public.accounts') -> {
  select: account_id, account_name
} extend {
  primary_key: account_id
}

#(extract) into="credible.x_orders"
source: x_orders is pg.table('public.orders') -> {
  select: id, account_id, amount
} extend {
  join_one: x_accounts on account_id = x_accounts.account_id
  measure: revenue is amount.sum()
}
`;

/** An extract whose column maps to no DuckDB type, with no generation bound: its package fails to load. */
const TAGGED = `#(extract) into="credible.tagged" freshness.window="1h"
query: tagged_extract is pg.table('public.tagged') -> { select: id, tags }

source: tagged is credible.table('tagged') extend { measure: n is count() }
`;

/** Freshness: a max age that a slow bind and first query fit in, and an entry with no dataAsOf. */
const EDGES = `#(extract) into="credible.fresh" freshness.window="5s" freshness.max="5s"
query: fresh_extract is pg.table('public.orders') -> { select: id }

#(extract) into="credible.undated" freshness.window="1h" freshness.max="1h"
query: undated_extract is pg.table('public.orders') -> { select: id }

source: fresh is credible.table('fresh') extend { measure: n is count() }
source: undated is credible.table('undated') extend { measure: n is count() }
source: customers is credible.table('customers') extend { measure: n is count() }
`;

/** Each kind of target: a named query, a view, a query-shaped source. */
const SHAPES = `#(extract) into="credible.q_names"
query: q_names is pg.table('public.orders') -> { select: id, name }

source: base is pg.table('public.orders') extend {
  #(extract) into="credible.by_acct"
  view: by_acct is { group_by: account_id; aggregate: n is count() }
}

#(extract) into="credible.big"
source: big is pg.table('public.orders') -> { select: id, amount; where: amount > 20 } extend {
  measure: total is amount.sum()
}

source: reads_q is q_names extend { measure: c is count() }

// An extension of the view's source, with its own row scope, and an
// unrelated source with a view of the same name.
source: pnarrow is base extend { where: account_id = 1 }
source: pother is pg.table('public.orders') extend {
  view: by_acct is { group_by: name }
}

// A model-level call of the view target at a definition's head: re-rooted.
query: r_head is base -> by_acct

// A gate in the model: every target here is ungated, and reads its copy.
#(authorize) false
source: locked is big extend {}
`;

type Answer = { status: number; body: Record<string, unknown> };

describe.skipIf(!url)("extracts, bound at load", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extracts_catalog_${token}`;
   const originDb = `extracts_origin_${token}`;
   const origin2Db = `extracts_origin2_${token}`;
   let admin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   let dataPath: string;
   const dirs: Record<string, string> = {};
   let server: SpawnedServer | undefined;

   /** The host's own writer on the catalog; the last statement's rows. */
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

   /** Build an extract's table by hand, as its build will, with `name` on every row. */
   /** Each generation built by hand: its tagged snapshot, by its qualified table. */
   const snapshots = new Map<string, number>();

   /**
    * Write generation table `table` (`credible.extracts.<address>__g<n>`) as
    * its build does: in one transaction tagged with its address and
    * generation. Records the snapshot it committed.
    */
   async function asBuild(
      table: string,
      statements: readonly string[],
   ): Promise<void> {
      const [, address, generation] =
         /([a-z0-9_]+__x[0-9a-f]{16})__g(\d+)$/.exec(table)!;
      const tag = JSON.stringify({
         publisherExtract: { address, generation: Number(generation) },
      });
      const rows = await asHost([
         "BEGIN TRANSACTION",
         `CALL credible.set_commit_message('malloy-publisher', 'extract', extra_info => '${tag}')`,
         ...statements,
         "COMMIT",
         "SELECT max(snapshot_id)::INTEGER AS s FROM ducklake_snapshots('credible')",
      ]);
      snapshots.set(table, Number(rows[0].s));
   }

   /** Build an extract's generation by hand, as its build will, with `name` on every row. */
   const build = (table: string, name = "Acme") =>
      asBuild(table, [
         `CREATE TABLE ${table} (id BIGINT, account_id BIGINT, name VARCHAR, amount DECIMAL(12,2))`,
         `INSERT INTO ${table} VALUES (9007199254740993, 1, '${name}', 100.25), (2, 1, '${name}', 50.10), (3, 2, 'Globex', 10.00)`,
      ]);
   const DECOY = [
      "CREATE OR REPLACE TABLE credible.main.orders AS SELECT 666::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY'::VARCHAR AS name, 999999.99::DECIMAL(12,2) AS amount",
   ];

   /**
    * `destination` names the storage destination over the managed
    * connection's catalog; it is the connection's own name, `credible`,
    * unless a case names it apart.
    */
   function config(packages: string[], destination = "credible") {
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
                     name: "pg2",
                     type: "postgres",
                     postgresConnection: { ...pg, databaseName: origin2Db },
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
                        destinationSchema: "extracts",
                     },
                  },
               ],
            },
         ],
      };
   }

   async function start(
      packages: string[],
      env: Record<string, string> = {},
      destination?: string,
      serverRoot?: string,
   ): Promise<SpawnedServer> {
      await server?.stop();
      // The cases read hidden entities over REST, which the server refuses
      // unless rest.includeHiddenFilesAndSources is on.
      server = await spawnServer({
         config: config(packages, destination),
         env: {
            PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES: "true",
            ...env,
         },
         ...(serverRoot ? { serverRoot } : {}),
      });
      await server.waitUntilServing(150_000);
      return server;
   }

   /** Each package's manifest entries, as the host binds them. */
   const manifests: Record<string, Record<string, unknown>> = {};

   /**
    * Bind generation `generation` of `pkg`'s `target`, as a host does: a
    * manifest entry naming `<address>__g<generation>`, written to a file the
    * package's `manifestLocation` names. `dataAsOf: null` leaves it out.
    */
   async function bindGeneration(
      pkg: string,
      target: string,
      generation: number,
      dataAsOf: string | null = new Date().toISOString(),
   ): Promise<void> {
      const address = boundTable(pkg, target).split(".")[2];
      manifests[pkg] ??= {};
      manifests[pkg][`extract-${target}`] = {
         sourceEntityId: `extract-${target}`,
         physicalTableName: `${address}__g${generation}`,
         destination: "credible",
         ...(dataAsOf !== null ? { dataAsOf } : {}),
         generation,
         extract: {
            target,
            address,
            snapshot:
               snapshots.get(generationTable(pkg, target, generation)) ?? 0,
         },
      };
      const file = path.join(dirs[pkg], `manifest-${Date.now()}.json`);
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: manifests[pkg],
         }),
      );
      const pkgUrl = `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;
      const res = await fetch(pkgUrl, {
         method: "PATCH",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ name: pkg, manifestLocation: file }),
      });
      expect(res.status).toBe(200);
      const state = (await (await fetch(`${pkgUrl}/status`)).json()) as {
         manifestBindingStatus?: string;
      };
      expect(state.manifestBindingStatus).toBe("bound");
   }

   /** `pkg`'s `target`'s generation table, qualified. */
   const generationTable = (pkg: string, target: string, generation: number) =>
      `${boundTable(pkg, target)}__g${generation}`;

   /** The address the server bound `package`'s target to (its log line), qualified. */
   function boundTable(pkg: string, target: string): string {
      for (const line of server!.output().split("\n")) {
         if (!line.includes("Extract target bound")) continue;
         if (!line.includes(`"packageName":"${pkg}"`)) continue;
         if (!line.includes(`"target":"${target}"`)) continue;
         const table = /"table":"([^"]+)"/.exec(line)?.[1];
         if (table) return table;
      }
      throw new Error(`no binding of ${pkg}'s ${target} in the server log`);
   }

   async function query(
      pkg: string,
      model: string,
      body: Record<string, unknown>,
   ): Promise<Answer> {
      const res = await fetch(
         `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}/models/${model}/query`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ compactJson: true, ...body }),
         },
      );
      return { status: res.status, body: await res.json() };
   }

   const run = (pkg: string, model: string, malloy: string) =>
      query(pkg, model, { query: malloy });

   const rows = (answer: Answer) =>
      JSON.parse(String(answer.body.result)) as Record<string, unknown>[];

   /**
    * `fn`, run while the origin's orders hold a row no extract built before
    * it holds (`ORIGIN_AFTER`): an answer from a copy never names it, and a
    * live read would. The row is gone again afterwards.
    */
   async function withOriginRowAfter<T>(fn: () => Promise<T>): Promise<T> {
      const origin = new PostgresConnection({
         name: "seed-after",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      try {
         await origin.runSQL(
            "INSERT INTO public.orders VALUES (99, 1, 'ORIGIN_AFTER', 1.00)",
         );
         return await fn();
      } finally {
         try {
            await origin.runSQL("DELETE FROM public.orders WHERE id = 99");
         } finally {
            await origin.close();
         }
      }
   }

   /** `answer` came from generation 1 of an extract, never live, never the decoy. */
   function expectFromFirstGeneration(answer: Answer) {
      expect(answer.status).toBe(200);
      const text = JSON.stringify(answer.body.result);
      expect(text).not.toContain("ORIGIN_AFTER");
      expect(text).not.toContain("DECOY");
      const servedBy = (
         answer.body.path as
            | {
                 servedBy?: {
                    kind?: string;
                    extracts?: { generation?: number }[];
                 };
              }
            | undefined
      )?.servedBy;
      expect([servedBy?.kind, servedBy?.extracts?.[0]?.generation]).toEqual([
         "extract",
         1,
      ]);
   }

   async function compile(
      pkg: string,
      model: string,
      body: Record<string, unknown>,
   ): Promise<Answer> {
      const res = await fetch(
         `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}/models/${model}/compile`,
         {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         },
      );
      return { status: res.status, body: await res.json() };
   }

   async function reload(pkg: string): Promise<number> {
      const res = await fetch(
         `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}?reload=true`,
      );
      await res.body?.cancel();
      return res.status;
   }

   async function mcp<T>(fn: (client: Client) => Promise<T>): Promise<T> {
      const client = new Client({ name: "extracts-spec", version: "1.0.0" });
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

   /** EXTRACT_AWAITING_BUILD, 409, never a row: the assertion every surface makes. */
   function expectNotBuilt(answer: Answer) {
      expect([answer.status, extractReasonOf(answer.body)]).toEqual([
         409,
         "EXTRACT_AWAITING_BUILD",
      ]);
      expect(JSON.stringify(answer.body)).not.toContain("DECOY");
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
      await admin.runSQL(`CREATE DATABASE ${origin2Db}`);
      const origin2 = new PostgresConnection({
         name: "seed2",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${origin2Db}`,
      });
      await origin2.runSQL(
         "CREATE TABLE public.accounts (account_id bigint primary key, account_name text)",
      );
      await origin2.runSQL(
         "INSERT INTO public.accounts VALUES (1, 'Acme Corp'), (2, 'Globex Inc')",
      );
      await origin2.close();
      const origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, account_id bigint, name text, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (9007199254740993, 1, 'Acme', 100.25), (2, 1, 'ACME', 50.10), (3, 2, 'Globex', 10.00)",
      );
      await origin.runSQL(
         "CREATE TABLE public.tagged (id bigint, tags interval)",
      );
      // The mixed file's origin: a live-only row is added after its builds.
      await origin.runSQL(
         "CREATE TABLE public.md_src AS SELECT * FROM public.orders",
      );
      await origin.close();
      const data = tempDir("extracts-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      await asHost([
         "CREATE SCHEMA credible.extracts",
         "CREATE TABLE credible.main.customers AS SELECT * FROM (VALUES (1, 'Acme Corp'), (2, 'Globex Inc')) t(id, customer_name)",
      ]);
      const files: Record<string, Record<string, string>> = {
         sales: { "sales.malloy": SALES, "report.malloy": REPORT },
         other: { "other.malloy": OTHER },
         plain: { "plain.malloy": PLAIN },
         edges: { "edges.malloy": EDGES },
         tagged: { "tagged.malloy": TAGGED },
         served: { "served.malloy": SERVED },
         // The same served copy, on a server whose storage destination is
         // named apart from the managed connection.
         served_apart: { "served.malloy": SERVED },
         moved: { "moved.malloy": MOVED },
         counted: { "counted.malloy": COUNTED },
         // Stored sources in a file that reads an extract's readers: one
         // joining a reader in an extension, one stored over a reader.
         stored: {
            "a.malloy": STORED_A,
            "b.malloy": `##! experimental.persistence
import "a.malloy"

#(materialize)
source: st_kept is credible.table('customers') extend { primary_key: id }

source: st_kept_x is st_kept extend {
  join_many: o is st_reader on id = o.account_id
  measure: n is o.count()
}
`,
         },
         stored_over: {
            "a.malloy": STORED_A,
            "b.malloy": `##! experimental.persistence
import "a.malloy"

#(materialize)
source: st_over is st_reader extend { primary_key: id }

#(materialize)
query: pq is st_reader -> { group_by: name }

source: st_rolled is st_reader extend {
  #(rollup) grain=[name]
  measure: n is count()
}
`,
         },
         // An extract, database rollups, a persisted view and a persisted
         // query in one file, with a rollup declared in a file it imports.
         mixed_db: {
            "rolled.malloy": `##! experimental.persistence
source: md_far is pg.table('public.md_src') extend {
  #(rollup) grain=[account_id]
  measure: far_total is amount.sum()
}
`,
            "mixed.malloy": `##! experimental.persistence
import "rolled.malloy"

#(extract) into="credible.md_orders"
source: md_orders is pg.table('public.md_src') -> {
  select: id, account_id, name, amount
} extend {
  measure: revenue is amount.sum()
}

source: md_rolled is pg.table('public.md_src') extend {
  #(rollup) grain=[account_id]
  measure: total is amount.sum()
}

source: md_rolled_x is md_rolled extend {
  dimension: acct is account_id
}

source: md_viewed is pg.table('public.md_src') extend {
  measure: total is amount.sum()
  #(materialize)
  view: by_acct is { group_by: account_id; aggregate: total; order_by: account_id }
}

source: md_queried is pg.table('public.md_src') extend {
  measure: q_total is amount.sum()
}

#(materialize)
query: md_pq is md_queried -> { group_by: account_id; aggregate: q_total; order_by: account_id }
`,
         },
         readers: {
            "readers.malloy": READERS,
            "readers2.malloy": READERS2,
         },
         gated: { "gated.malloy": GATED },
         gated_refused: { "gated.malloy": GATED_REFUSED },
         xconn: { "xconn.malloy": XCONN },
         // A served copy whose model reaches a re-rooted file only through
         // an import of an import: b imports m, m imports a, a declares.
         served2: {
            "a.malloy": `#(extract) into="credible.q2" freshness.window="1h"
query: q2 is pg.table('public.orders') -> { select: id, account_id, name }
`,
            "m.malloy": `import "a.malloy"
source: mid is q2 extend { measure: cnt is count() }
`,
            "b.malloy": `##! experimental.persistence
import { mid } from "m.malloy"

#(materialize)
source: kept2 is credible.table('customers') extend { primary_key: id }

source: kept2_x is kept2 extend {
  join_many: o is credible.table('q2') on id = o.account_id
  measure: n is o.count()
}
`,
         },
         shapes: {
            "shapes.malloy": SHAPES,
            "far.malloy": `source: pfar is pg.table('public.orders') extend {
  view: by_acct is { group_by: name }
}
`,
         },
         // A view on the line a named query target's re-root rewrites.
         codes: {
            "codes.malloy": `#(extract) into="credible.cq"
query: cq is pg.table('public.orders') -> { group_by: name } source: cs is pg.table('public.orders') extend { view: by_acct_code is { group_by: account_id } }
`,
         },
         // Astral characters before a view target, before its source's
         // name, and in a compact named query on the line before it.
         astral: {
            "astral.malloy": `#(extract) into="credible.aq"
query: aq is pg.table('public.orders') -> { group_by: name } /* \u{1F600} */
/* \u{1F600} */ source: abase is pg.table('public.orders') extend {
  #(extract) into="credible.a_acct"
  /* \u{1F600} */ view: a_acct is { group_by: account_id; aggregate: n is count() }
}
`,
         },
      };

      for (const [name, contents] of Object.entries(files)) {
         const dir = tempDir(`extracts-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "1.0.0" }),
         );
         for (const [file, text] of Object.entries(contents)) {
            fs.writeFileSync(path.join(dir.dir, file), text);
         }
         dirs[name] = dir.dir;
      }
   });

   afterAll(async () => {
      await server?.stop();
      for (const db of [catalogDb, originDb, origin2Db]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close().catch(() => undefined);
      while (cleanups.length > 0) cleanups.pop()!();
   });

   describe("on a server watching its packages", () => {
      beforeAll(async () => {
         await start(
            [
               "sales",
               "other",
               "plain",
               "edges",
               "tagged",
               "served",
               "shapes",
               "astral",
               "codes",
               "served2",
               "readers",
               "gated",
               "gated_refused",
               "xconn",
               "stored",
               "stored_over",
               "mixed_db",
            ],
            { PUBLISHER_WATCH: ENV },
         );
      });

      it("loads a package before its extract is built, and its readers fail EXTRACT_AWAITING_BUILD", async () => {
         const status = (await (
            await fetch(`${server!.baseUrl}/api/v0/status`)
         ).json()) as { loadErrors?: { package?: string }[] };
         const failed = (status.loadErrors ?? []).map((e) => e.package);
         expect(failed).not.toContain("sales");
         expect(failed).not.toContain("other");
         // With no main.orders, the package with no extract does not compile.
         expect(failed).toContain("plain");
         expectNotBuilt(
            await run(
               "sales",
               "sales.malloy",
               "run: orders -> { aggregate: order_count }",
            ),
         );
         // The database's own table, through the same binding, answers.
         const customers = await run(
            "sales",
            "sales.malloy",
            "run: customers -> { aggregate: customer_count }",
         );
         expect([customers.status, rows(customers)]).toEqual([
            200,
            [{ customer_count: 2 }],
         ]);
      });

      it("binds each package to its own content address", () => {
         const a = boundTable("sales", "credible.orders");
         const b = boundTable("other", "credible.orders");
         expect(a).toMatch(/^credible\.extracts\.orders__x[0-9a-f]{16}$/);
         expect(b).toMatch(/^credible\.extracts\.orders__x[0-9a-f]{16}$/);
         expect(a).not.toBe(b);
      });

      it("answers from the generation its manifest binds, a bigint past 2^53 intact, joined to the database's own table", async () => {
         await build(generationTable("sales", "credible.orders", 1));
         // Built, but not bound: still not built here.
         expectNotBuilt(
            await run(
               "sales",
               "sales.malloy",
               "run: orders -> { aggregate: order_count }",
            ),
         );
         await bindGeneration("sales", "credible.orders", 1);
         const totals = await run(
            "sales",
            "sales.malloy",
            "run: orders -> { aggregate: order_count, revenue }",
         );
         expect([totals.status, rows(totals)]).toEqual([
            200,
            [{ order_count: 3, revenue: 160.35 }],
         ]);
         const big = await run(
            "sales",
            "sales.malloy",
            "run: orders -> { select: id; where: id > 9007199254740992 }",
         );
         expect(rows(big)).toEqual([{ id: "9007199254740993" }]);
         const joined = await run(
            "sales",
            "sales.malloy",
            "run: orders_c -> { group_by: customers.customer_name; aggregate: order_count; order_by: customer_name }",
         );
         expect(rows(joined)).toEqual([
            { customer_name: "Acme Corp", order_count: 2 },
            { customer_name: "Globex Inc", order_count: 1 },
         ]);
      });

      it("never reads a decoy main.orders once the table is dropped", async () => {
         await asHost([
            `DROP TABLE ${generationTable("sales", "credible.orders", 1)}`,
            ...DECOY,
         ]);
         for (const malloy of [
            "run: orders -> { aggregate: order_count, revenue }",
            "run: orders -> { select: name }",
            "run: orders_c -> { group_by: customers.customer_name; aggregate: order_count }",
         ]) {
            expectNotBuilt(await run("sales", "sales.malloy", malloy));
         }
      });

      it("refuses SOURCE_REFUSED load-table-expired past freshness.max", async () => {
         const fresh = generationTable("edges", "credible.fresh", 1);
         await asBuild(fresh, [
            `CREATE TABLE ${fresh} AS SELECT 1::BIGINT AS id`,
         ]);
         await bindGeneration("edges", "credible.fresh", 1);
         const now = await run(
            "edges",
            "edges.malloy",
            "run: fresh -> { aggregate: n }",
         );
         expect([now.status, rows(now)]).toEqual([200, [{ n: 1 }]]);
         await new Promise((resolve) => setTimeout(resolve, 6_000));
         const later = await run(
            "edges",
            "edges.malloy",
            "run: fresh -> { aggregate: n }",
         );
         expect([later.status, later.body.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
         expect(extractReasonOf(later.body)).toBe("EXTRACT_EXPIRED");
         expect(later.body.finding).toMatchObject({
            code: "load-table-expired",
         });
      });

      it("refuses alone an extract whose column maps to no DuckDB type, with no generation bound: its package loads, /status names the finding, and the other packages serve", async () => {
         const status = (await (
            await fetch(`${server!.baseUrl}/api/v0/status`)
         ).json()) as {
            loadErrors?: { package?: string }[];
            environments?: {
               packages?: {
                  name?: string;
                  extracts?: {
                     target?: string;
                     state?: string;
                     finding?: { code?: string; message?: string };
                  }[];
               }[];
            }[];
         };
         expect(
            (status.loadErrors ?? []).filter((e) => e.package === "tagged"),
         ).toEqual([]);
         const extracts = (status.environments ?? [])
            .flatMap((e) => e.packages ?? [])
            .find((p) => p.name === "tagged")?.extracts;
         // `tags` is an interval: no exact DuckDB type in this release's map.
         expect(
            extracts?.map((x) => [x.target, x.state, x.finding?.code]),
         ).toEqual([["credible.tagged", "refused", "extract-type-unmapped"]]);
         expect(extracts?.[0]?.finding?.message).toContain(
            "tagged_extract.tags is",
         );
         const refused = await run(
            "tagged",
            "tagged.malloy",
            "run: tagged -> { aggregate: n }",
         );
         expect([refused.status, extractReasonOf(refused.body)]).toEqual([
            409,
            "EXTRACT_REFUSED",
         ]);
         const other = await run(
            "edges",
            "edges.malloy",
            "run: customers -> { aggregate: n }",
         );
         expect([other.status, rows(other)]).toEqual([200, [{ n: 2 }]]);
      });

      it("binds nothing from an entry with no dataAsOf: not built, never expired, never aged from the table itself", async () => {
         const undated = generationTable("edges", "credible.undated", 1);
         await asBuild(undated, [
            `CREATE TABLE ${undated} AS SELECT 1::BIGINT AS id`,
            `COMMENT ON TABLE ${undated} IS '{"publisherExtract":{"builtAt":"${new Date().toISOString()}"}}'`,
         ]);
         await bindGeneration("edges", "credible.undated", 1, null);
         const answer = await run(
            "edges",
            "edges.malloy",
            "run: undated -> { aggregate: n }",
         );
         expect([answer.status, extractReasonOf(answer.body)]).toEqual([
            409,
            "EXTRACT_AWAITING_BUILD",
         ]);
         await bindGeneration("edges", "credible.undated", 1);
         const dated = await run(
            "edges",
            "edges.malloy",
            "run: undated -> { aggregate: n }",
         );
         expect([dated.status, rows(dated)]).toEqual([200, [{ n: 1 }]]);
      });

      it("never moves a served copy's join to an extract's reader onto main", async () => {
         await asHost([
            "CREATE OR REPLACE TABLE credible.main.sorders AS SELECT 1::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY' AS name",
         ]);
         const started = await fetch(
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served/materializations`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: "{}",
            },
         );
         const run0 = (await started.json()) as { id?: string };
         expect(started.status).toBeLessThan(300);
         let status = "";
         await pollUntil(async () => {
            const res = await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served/materializations/${run0.id}`,
            );
            status = ((await res.json()) as { status?: string }).status ?? "";
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               status,
            );
         }, 120_000);
         expect(status).toBe("MANIFEST_FILE_READY");
         // The stored table serves, from storage: the package's
         // extract-bound view reads it at the destination's name for it,
         // never live, and never refused as a bare name.
         const kept = await run(
            "served",
            "served.malloy",
            "run: kept -> { aggregate: c is count() }",
         );
         expect([kept.status, kept.body.message ?? null]).toEqual([200, null]);
         expect(rows(kept)).toEqual([{ c: 2 }]);
         expect(
            (kept.body.path as { servedBy?: unknown } | undefined)?.servedBy,
         ).toMatchObject({ kind: "materialized", origin: "materialize" });
         // The standalone run built the extract's first generation too
         // (phase 3), so the join through the reader answers from it: never
         // from the decoy in main, nor from a row the origin gained since.
         const joined = await withOriginRowAfter(() =>
            run(
               "served",
               "served.malloy",
               "run: kept_x -> { group_by: o.name; aggregate: n }",
            ),
         );
         expectFromFirstGeneration(joined);
         expect(rows(joined).map((r) => r.name)).toContain("Acme");
      });

      it("never answers live for a stored-source model that reads a re-rooted file through an import of an import", async () => {
         await asHost([
            "CREATE OR REPLACE TABLE credible.main.q2 AS SELECT 1::BIGINT AS id, 1::BIGINT AS account_id, 'DECOY' AS name",
         ]);
         const started = await fetch(
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served2/materializations`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: "{}",
            },
         );
         const run0 = (await started.json()) as { id?: string };
         expect(started.status).toBeLessThan(300);
         let status = "";
         await pollUntil(async () => {
            const res = await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served2/materializations/${run0.id}`,
            );
            status = ((await res.json()) as { status?: string }).status ?? "";
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               status,
            );
         }, 120_000);
         expect(status).toBe("MANIFEST_FILE_READY");
         // b reads a's re-rooted file only through m: answered from the
         // bound model. The run built the extract's first generation too
         // (phase 3), so a read of the extract through m answers from that
         // copy (3 rows, never the row the origin gained since), and the
         // join to its reader never reads the decoy in main.
         const [counted, joined] = await withOriginRowAfter(async () => [
            await run("served2", "b.malloy", "run: mid -> { aggregate: cnt }"),
            await run(
               "served2",
               "b.malloy",
               "run: kept2_x -> { group_by: o.name; aggregate: n }",
            ),
         ]);
         expectFromFirstGeneration(counted);
         expect(rows(counted)).toEqual([{ cnt: 3 }]);
         expectFromFirstGeneration(joined);
         expect(rows(joined).map((r) => r.name)).toContain("Acme");
      });

      it("reads its targets again on a reload after an edit: a new target never resolves to the database's own table", async () => {
         const file = path.join(dirs.sales, "sales.malloy");
         fs.writeFileSync(
            file,
            `${SALES}
#(extract) into="credible.customers" freshness.window="1h"
query: customers_extract is pg.table('public.orders') -> { select: id }
`,
         );
         try {
            expect(await reload("sales")).toBe(200);
            // main.customers exists and holds two rows; the reader now reads
            // only its own unbuilt extract.
            await pollUntil(async () => {
               const answer = await run(
                  "sales",
                  "sales.malloy",
                  "run: customers -> { aggregate: customer_count }",
               );
               return extractReasonOf(answer.body) === "EXTRACT_AWAITING_BUILD";
            }, 30_000);
            expectNotBuilt(
               await run(
                  "sales",
                  "sales.malloy",
                  "run: customers -> { aggregate: customer_count }",
               ),
            );
         } finally {
            fs.writeFileSync(file, SALES);
            await reload("sales");
         }
      });

      it("answers a named query, a view and a query-shaped source target from its copy, never live", async () => {
         const calls = [
            "run: q_names",
            "run: q_names -> { aggregate: c is count() }",
            "run: reads_q -> { aggregate: c }",
            "run: base -> by_acct",
            "run: base -> by_acct -> { aggregate: s is n.sum() }",
            "run: big -> { aggregate: total }",
         ];
         // Before a generation is bound, each fails EXTRACT_AWAITING_BUILD.
         for (const malloy of calls) {
            const answer = await run("shapes", "shapes.malloy", malloy);
            expect([
               malloy,
               answer.status,
               extractReasonOf(answer.body),
               answer.status === 409 ? "" : answer.body.message,
            ]).toEqual([malloy, 409, "EXTRACT_AWAITING_BUILD", ""]);
         }
         expectNotBuilt(
            await query("shapes", "shapes.malloy", {
               sourceName: "base",
               queryName: "by_acct",
            }),
         );
         // A query of the source that is not the call runs as the source runs.
         const live = await run(
            "shapes",
            "shapes.malloy",
            "run: base -> { aggregate: c is count() }",
         );
         expect([live.status, rows(live)]).toEqual([200, [{ c: 3 }]]);

         for (const [target, select] of [
            [
               "credible.q_names",
               "SELECT * FROM (VALUES (1::BIGINT, 'COPY')) t(id, name)",
            ],
            [
               "credible.by_acct",
               "SELECT * FROM (VALUES (7::BIGINT, 40::BIGINT)) t(account_id, n)",
            ],
            [
               "credible.big",
               "SELECT * FROM (VALUES (1::BIGINT, 1000.00::DECIMAL(12,2))) t(id, amount)",
            ],
         ]) {
            const table = generationTable("shapes", target, 1);
            await asBuild(table, [`CREATE TABLE ${table} AS ${select}`]);
         }
         await bindGeneration("shapes", "credible.q_names", 1);
         await bindGeneration("shapes", "credible.by_acct", 1);
         await bindGeneration("shapes", "credible.big", 1);

         const named = await run("shapes", "shapes.malloy", "run: q_names");
         expect([named.status, rows(named)]).toEqual([
            200,
            [{ id: 1, name: "COPY" }],
         ]);
         const later = await run(
            "shapes",
            "shapes.malloy",
            "run: q_names -> { aggregate: c is count() }",
         );
         expect(rows(later)).toEqual([{ c: 1 }]);
         const reader = await run(
            "shapes",
            "shapes.malloy",
            "run: reads_q -> { aggregate: c }",
         );
         expect(rows(reader)).toEqual([{ c: 1 }]);
         const view = await run(
            "shapes",
            "shapes.malloy",
            "run: base -> by_acct",
         );
         expect([view.status, rows(view)]).toEqual([
            200,
            [{ account_id: 7, n: 40 }],
         ]);
         const viewRest = await query("shapes", "shapes.malloy", {
            sourceName: "base",
            queryName: "by_acct",
         });
         expect(rows(viewRest)).toEqual([{ account_id: 7, n: 40 }]);
         const staged = await run(
            "shapes",
            "shapes.malloy",
            "run: base -> by_acct -> { aggregate: s is n.sum() }",
         );
         expect(rows(staged)).toEqual([{ s: 40 }]);
         const refined = await run(
            "shapes",
            "shapes.malloy",
            "run: base -> by_acct + { where: account_id = 7 }",
         );
         expect(rows(refined)).toEqual([{ account_id: 7, n: 40 }]);
         const refusedRefinement = await run(
            "shapes",
            "shapes.malloy",
            "run: base -> by_acct + { where: no_such_field = 1 }",
         );
         expect([
            refusedRefinement.status,
            extractReasonOf(refusedRefinement.body),
         ]).toEqual([400, "EXTRACT_REFINEMENT_REFUSED"]);
         expect(JSON.stringify(refusedRefinement.body)).not.toMatch(
            /__x[0-9a-f]|credible\.table/,
         );
         // A named query's refinement its copy cannot compile is refused,
         // one that aggregates the copy among them; a later stage's own
         // error stays the compile's.
         for (const malloy of [
            "run: q_names + { where: no_such_field = 1 }",
            "run: q_names + { aggregate: c is count() }",
         ]) {
            const answer = await run("shapes", "shapes.malloy", malloy);
            expect([
               malloy,
               answer.status,
               extractReasonOf(answer.body),
            ]).toEqual([malloy, 400, "EXTRACT_REFINEMENT_REFUSED"]);
            expect(JSON.stringify(answer.body)).not.toMatch(
               /__x[0-9a-f]|credible\.table|publisher-extract-reroot/,
            );
         }
         const laterStage = await run(
            "shapes",
            "shapes.malloy",
            "run: q_names + { limit: 1 } -> { select: no_such_field }",
         );
         expect(laterStage.status).toBe(400);
         expect(extractReasonOf(laterStage.body)).not.toBe(
            "EXTRACT_REFINEMENT_REFUSED",
         );
         expect(String(laterStage.body.message)).toContain("no_such_field");

         // A view call answers with its outputs' drill and measure metadata
         // as live gives it.
         const full = await query("shapes", "shapes.malloy", {
            query: "run: base -> by_acct",
            compactJson: false,
         });
         const result = JSON.parse(String(full.body.result)) as {
            schema: {
               fields: { name: string; annotations?: { value: string }[] }[];
            };
            annotations?: { value: string }[];
         };
         const fields = result.schema.fields.map((f) => [
            f.name,
            (f.annotations ?? []).map((a) => a.value).join(" "),
         ]);
         expect(fields.map(([name]) => name)).toEqual(["account_id", "n"]);
         expect(fields[0][1]).toContain("path = [by_acct]");
         expect(fields[1][1]).toContain("calculation");
         // Its drill filters never name the re-root's marker.
         expect(JSON.stringify(result.annotations)).not.toContain(
            "publisher-extract-reroot",
         );

         const source = await run(
            "shapes",
            "shapes.malloy",
            "run: big -> { aggregate: total }",
         );
         expect([source.status, rows(source)]).toEqual([
            200,
            [{ total: 1000 }],
         ]);

         // A model-level call at a definition's head reads the copy, by
         // ad-hoc text and by REST queryName.
         const head = await run("shapes", "shapes.malloy", "run: r_head");
         expect([head.status, rows(head)]).toEqual([
            200,
            [{ account_id: 7, n: 40 }],
         ]);
         const headRest = await query("shapes", "shapes.malloy", {
            queryName: "r_head",
         });
         expect(rows(headRest)).toEqual([{ account_id: 7, n: 40 }]);

         // A source in another file with its own view of that name runs as
         // it runs; one in the target's own file is never told apart by
         // guesswork, and is refused rather than run.
         const other = await run(
            "shapes",
            "far.malloy",
            "run: pfar -> by_acct",
         );
         expect([other.status, rows(other).length]).toEqual([200, 3]);
         const near = await run(
            "shapes",
            "shapes.malloy",
            "run: pother -> by_acct",
         );
         expect([near.status, extractReasonOf(near.body)]).toEqual([
            400,
            "EXTRACT_REFINEMENT_REFUSED",
         ]);

         // Every other use of the view target is refused, never live and
         // never the copy under another row scope.
         for (const malloy of [
            "run: pnarrow -> by_acct",
            "run: base -> { nest: by_acct }",
            "run: base -> { nest: `by_acct` }",
            "run: (base) -> by_acct",
            "run: base extend { dimension: z is 1 } -> by_acct",
            "query: t is base -> by_acct\nrun: t",
            "run: __publisher_extract__credible__by_acct",
         ]) {
            const answer = await run("shapes", "shapes.malloy", malloy);
            expect([
               malloy,
               answer.status,
               extractReasonOf(answer.body),
            ]).toEqual([malloy, 400, "EXTRACT_REFINEMENT_REFUSED"]);
            expect(JSON.stringify(answer.body)).not.toMatch(/__x[0-9a-f]/);
         }
         const narrowRest = await query("shapes", "shapes.malloy", {
            sourceName: "pnarrow",
            queryName: "by_acct",
         });
         expect([narrowRest.status, extractReasonOf(narrowRest.body)]).toEqual([
            400,
            "EXTRACT_REFINEMENT_REFUSED",
         ]);

         // The generated query is not discovered.
         const model = (await (
            await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/shapes/models/shapes.malloy`,
            )
         ).json()) as Record<string, unknown>;
         expect(JSON.stringify(model)).not.toContain("__publisher_extract");
         expect(JSON.stringify(model)).not.toMatch(/__x[0-9a-f]{16}/);

         // compile_model shows the re-rooted SQL at every scope.
         for (const body of [
            { source: "run: q_names", scope: "append", includeSql: true },
            {
               // Caller text may not carry a gate: the model's, left out.
               source: `${SHAPES.replace(/#\(authorize\)[^\n]*\n[^\n]*\n/, "")}\nrun: q_names\n`,
               scope: "file",
               includeSql: true,
            },
         ]) {
            const compiled = await compile("shapes", "shapes.malloy", body);
            expect([
               body.scope,
               compiled.status,
               compiled.status === 200
                  ? ""
                  : JSON.stringify(compiled.body).slice(0, 900),
            ]).toEqual([body.scope, 200, ""]);
            expect(String(compiled.body.sql)).toMatch(
               /credible\.extracts\.q_names__x[0-9a-f]{16}/,
            );
            expect(String(compiled.body.sql)).not.toContain("public.orders");
         }

         // A gated extension of a re-rooted source is still gated.
         const gated = await run(
            "shapes",
            "shapes.malloy",
            "run: locked -> { aggregate: total }",
         );
         expect(gated.status).toBe(403);
      });

      it("never answers a view target live past an astral character, before or after a build", async () => {
         const calls = ["run: abase -> a_acct", "run: aq"];
         for (const malloy of calls) {
            const answer = await run("astral", "astral.malloy", malloy);
            expect([
               malloy,
               answer.status,
               extractReasonOf(answer.body),
            ]).toEqual([malloy, 409, "EXTRACT_AWAITING_BUILD"]);
         }
         const viewTable = generationTable("astral", "credible.a_acct", 1);
         await asBuild(viewTable, [
            `CREATE TABLE ${viewTable} AS SELECT * FROM (VALUES (9::BIGINT, 90::BIGINT)) t(account_id, n)`,
         ]);
         const queryTable = generationTable("astral", "credible.aq", 1);
         await asBuild(queryTable, [
            `CREATE TABLE ${queryTable} AS SELECT * FROM (VALUES ('COPY')) t(name)`,
         ]);
         await bindGeneration("astral", "credible.a_acct", 1);
         await bindGeneration("astral", "credible.aq", 1);
         const view = await run(
            "astral",
            "astral.malloy",
            "run: abase -> a_acct",
         );
         expect([view.status, rows(view)]).toEqual([
            200,
            [{ account_id: 9, n: 90 }],
         ]);
         const named = await run("astral", "astral.malloy", "run: aq");
         expect([named.status, rows(named)]).toEqual([200, [{ name: "COPY" }]]);
      });

      it("reports a view target call's SQL as the query route runs it, at append and file scope", async () => {
         const saved = fs.readFileSync(
            path.join(dirs.astral, "astral.malloy"),
            "utf8",
         );
         for (const [scope, source] of [
            ["append", "run: abase -> a_acct"],
            ["file", `${saved}run: abase -> a_acct\n`],
         ] as const) {
            const answer = await compile("astral", "astral.malloy", {
               source,
               scope,
               includeSql: true,
            });
            expect([scope, answer.status]).toEqual([scope, 200]);
            const sql = String(answer.body.sql);
            expect([
               scope,
               /credible\.extracts\.a_acct__x[0-9a-f]{16}/.test(sql),
            ]).toEqual([scope, true]);
            expect([scope, sql.includes("public.orders")]).toEqual([
               scope,
               false,
            ]);
         }
         // What the query route refuses, compile_model refuses alike.
         for (const [scope, source] of [
            ["append", "source: x is abase extend {}\nrun: x -> a_acct"],
            [
               "file",
               `${saved}source: x is abase extend {}\nrun: x -> a_acct\n`,
            ],
            ["append", "run: abase -> a_acct + { group_by: name }"],
         ] as const) {
            const answer = await compile("astral", "astral.malloy", {
               source,
               scope,
               includeSql: true,
            });
            expect([
               source,
               answer.status,
               extractReasonOf(answer.body),
            ]).toEqual([source, 400, "EXTRACT_REFINEMENT_REFUSED"]);
         }
      });

      describe("readers built on the targets themselves", () => {
         /** Every load error of `pkg`, for a readable failure. */
         async function loadErrorsOf(pkg: string): Promise<unknown[]> {
            const status = (await (
               await fetch(`${server!.baseUrl}/api/v0/status`)
            ).json()) as { loadErrors?: { package?: string }[] };
            return (status.loadErrors ?? []).filter((e) => e.package === pkg);
         }

         /** Run each of `calls` on `pkg`/`model`, expecting EXTRACT_AWAITING_BUILD. */
         async function allNotBuilt(
            pkg: string,
            model: string,
            calls: readonly string[],
         ) {
            for (const malloy of calls) {
               const answer = await run(pkg, model, malloy);
               expect([
                  malloy,
                  answer.status,
                  extractReasonOf(answer.body),
               ]).toEqual([malloy, 409, "EXTRACT_AWAITING_BUILD"]);
            }
         }

         /** `pkg`/`model`'s answer to `malloy`, expected 200. */
         async function answered(pkg: string, model: string, malloy: string) {
            const answer = await run(pkg, model, malloy);
            expect([
               malloy,
               answer.status,
               extractReasonOf(answer.body),
            ]).toEqual([malloy, 200, undefined]);
            return rows(answer);
         }

         // The origin's orders are named Acme, ACME and Globex; every copy
         // below holds only rows named COPY..., so an answer naming an
         // origin row was read live.
         const ORDERS_SQL = (table: string) => [
            `CREATE TABLE ${table} AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, 'COPY'::VARCHAR, 5.00::DECIMAL(12,2)), (2::BIGINT, 2::BIGINT, 'COPY2'::VARCHAR, 7.00::DECIMAL(12,2))) t(id, account_id, name, amount)`,
         ];

         it("loads every form", async () => {
            for (const pkg of ["readers", "gated", "xconn"]) {
               expect([pkg, await loadErrorsOf(pkg)]).toEqual([pkg, []]);
            }
         });

         it("answers a source built on a named query target from its copy, before and after a build", async () => {
            const calls = [
               "run: r_orders -> { aggregate: revenue }",
               "run: r_orders -> { group_by: name; aggregate: revenue }",
            ];
            await allNotBuilt("readers", "readers.malloy", calls);
            await allNotBuilt("readers", "readers2.malloy", [
               "run: r_orders2 -> { group_by: name; aggregate: revenue2 }",
            ]);
            const table = generationTable("readers", "credible.r_orders_q", 1);
            await asBuild(table, ORDERS_SQL(table));
            await bindGeneration("readers", "credible.r_orders_q", 1);
            expect(
               await answered(
                  "readers",
                  "readers.malloy",
                  "run: r_orders -> { group_by: name; aggregate: revenue; order_by: name }",
               ),
            ).toEqual([
               { name: "COPY", revenue: 5 },
               { name: "COPY2", revenue: 7 },
            ]);
            expect(
               await answered(
                  "readers",
                  "readers2.malloy",
                  "run: r_orders2 -> { aggregate: revenue2 }",
               ),
            ).toEqual([{ revenue2: 12 }]);
         });

         it("answers a source built on a named query that calls a view target from the view's copy", async () => {
            await allNotBuilt("readers", "readers.malloy", [
               "run: r_acct -> { aggregate: total_n }",
               "run: r_by_acct_q",
            ]);
            const table = generationTable("readers", "credible.r_by_acct", 1);
            await asBuild(table, [
               `CREATE TABLE ${table} AS SELECT * FROM (VALUES (7::BIGINT, 70::BIGINT)) t(account_id, n)`,
            ]);
            await bindGeneration("readers", "credible.r_by_acct", 1);
            expect(
               await answered(
                  "readers",
                  "readers.malloy",
                  "run: r_acct -> { aggregate: total_n }",
               ),
            ).toEqual([{ total_n: 70 }]);
            expect(
               await answered("readers", "readers.malloy", "run: r_by_acct_q"),
            ).toEqual([{ account_id: 7, n: 70 }]);
         });

         it("answers an extended query-shaped source target's measures, views and join from the copies, and a second file's extension alike", async () => {
            const own = [
               "run: r_sales -> { aggregate: revenue }",
               "run: r_sales -> by_name",
               "run: r_sales -> { group_by: name; aggregate: revenue }",
            ];
            const joined =
               "run: r_sales -> { group_by: acct.acct_orders; aggregate: revenue; order_by: acct_orders }";
            await allNotBuilt("readers", "readers.malloy", [...own, joined]);
            await allNotBuilt("readers", "readers2.malloy", [
               "run: r_sales2 -> { aggregate: sales_count, revenue }",
            ]);
            // Only r_sales built: its own reads answer, the join to the
            // unbuilt r_accounts never runs live.
            const sales = generationTable("readers", "credible.r_sales", 1);
            await asBuild(sales, ORDERS_SQL(sales));
            await bindGeneration("readers", "credible.r_sales", 1);
            expect(await answered("readers", "readers.malloy", own[0])).toEqual(
               [{ revenue: 12 }],
            );
            expect(await answered("readers", "readers.malloy", own[1])).toEqual(
               [
                  { name: "COPY", revenue: 5 },
                  { name: "COPY2", revenue: 7 },
               ],
            );
            expect(
               await answered(
                  "readers",
                  "readers2.malloy",
                  "run: r_sales2 -> { aggregate: sales_count, revenue }",
               ),
            ).toEqual([{ sales_count: 2, revenue: 12 }]);
            await allNotBuilt("readers", "readers.malloy", [joined]);
            const accounts = generationTable(
               "readers",
               "credible.r_accounts",
               1,
            );
            await asBuild(accounts, [
               `CREATE TABLE ${accounts} AS SELECT * FROM (VALUES (1::BIGINT, 11::BIGINT), (2::BIGINT, 22::BIGINT)) t(account_id, acct_orders)`,
            ]);
            await bindGeneration("readers", "credible.r_accounts", 1);
            expect(await answered("readers", "readers.malloy", joined)).toEqual(
               [
                  { acct_orders: 11, revenue: 5 },
                  { acct_orders: 22, revenue: 7 },
               ],
            );
         });

         /** Run `pkg`'s materializations to an end: its last status and error. */
         async function materialize(pkg: string): Promise<{
            status: string;
            error?: string;
            built?: number;
            entries?: Record<string, unknown>;
         }> {
            const started = await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}/materializations`,
               {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: "{}",
               },
            );
            const run0 = (await started.json()) as { id?: string };
            expect(started.status).toBeLessThan(300);
            let last: {
               status?: string;
               error?: string;
               metadata?: { sourcesBuilt?: number };
               manifest?: { entries?: Record<string, unknown> } | null;
            } = {};
            await pollUntil(async () => {
               const res = await fetch(
                  `${server!.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}/materializations/${run0.id}`,
               );
               last = (await res.json()) as typeof last;
               return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
                  last.status ?? "",
               );
            }, 120_000);
            return {
               status: last.status ?? "",
               error: last.error ?? undefined,
               built: last.metadata?.sourcesBuilt,
               entries: last.manifest?.entries,
            };
         }

         it("builds a stored source in a file whose extension joins an extract's reader, the join answered from the copy", async () => {
            const built = await materialize("stored");
            expect([built.status, built.error]).toEqual([
               "MANIFEST_FILE_READY",
               undefined,
            ]);
            // The run built the extract's first generation too (phase 3), so
            // the join through its reader answers from that copy, never from
            // a row the origin gained since.
            const answer = await withOriginRowAfter(() =>
               run(
                  "stored",
                  "b.malloy",
                  "run: st_kept_x -> { group_by: o.name; aggregate: n; order_by: name }",
               ),
            );
            expectFromFirstGeneration(answer);
            expect(rows(answer)).toEqual([
               { name: "ACME", n: 1 },
               { name: "Acme", n: 1 },
               { name: "Globex", n: 1 },
            ]);
         });

         it("serves database rollups, a persisted view and a persisted query from their tables in a file that declares an extract, and in a file it imports", async () => {
            expect(await loadErrorsOf("mixed_db")).toEqual([]);
            const built = await materialize("mixed_db");
            expect([built.status, built.error]).toEqual([
               "MANIFEST_FILE_READY",
               undefined,
            ]);
            const entries = Object.entries(built.entries ?? {}) as [
               string,
               {
                  generation?: number;
                  extract?: { target: string };
                  sourceName?: string;
                  physicalTableName?: string;
               },
            ][];
            // The run built the query-shaped source target's first
            // generation; the host builds a second by hand and binds it with
            // the run's stored tables: a manifest names one generation per
            // target.
            expect(
               entries.flatMap(([, e]) =>
                  e.extract ? [[e.extract.target, e.generation]] : [],
               ),
            ).toEqual([["credible.md_orders", 1]]);
            const table = generationTable("mixed_db", "credible.md_orders", 2);
            await asBuild(table, ORDERS_SQL(table));
            manifests.mixed_db = Object.fromEntries(
               entries.filter(([, e]) => e.extract === undefined),
            );
            await bindGeneration("mixed_db", "credible.md_orders", 2);
            // Each stored table in the origin's database gains a value only
            // it holds, and the origin a row only it holds.
            const storedTable = (prefix: string) =>
               entries.find(([, e]) => e.sourceName?.startsWith(prefix))![1]
                  .physicalTableName!;
            const origin = new PostgresConnection({
               name: "seed-mixed-db",
               connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
            });
            await origin.runSQL(
               `UPDATE ${storedTable("md_rolled__rollup")} SET total__partial = total__partial + 1000`,
            );
            await origin.runSQL(
               `UPDATE ${storedTable("md_far__rollup")} SET far_total__partial = far_total__partial + 1000`,
            );
            await origin.runSQL(
               `UPDATE ${storedTable("md_viewed__by_acct")} SET total = total + 1000`,
            );
            await origin.runSQL(
               `UPDATE ${storedTable("md_pq")} SET q_total = q_total + 1000`,
            );
            await origin.runSQL(
               "INSERT INTO public.md_src VALUES (77, 7, 'LIVEONLY', 999.00)",
            );
            await origin.close();
            const stored = [
               { account_id: 1, total: 1150.35 },
               { account_id: 2, total: 1010 },
            ];
            for (const call of [
               "run: md_rolled -> { group_by: account_id; aggregate: total; order_by: account_id }",
               "run: md_far -> { group_by: account_id; aggregate: total is far_total; order_by: account_id }",
               "run: md_viewed -> by_acct",
            ]) {
               expect([
                  call,
                  await answered("mixed_db", "mixed.malloy", call),
               ]).toEqual([call, stored]);
            }
            // A rollup answers nothing on an extension of its source.
            expect(
               await answered(
                  "mixed_db",
                  "mixed.malloy",
                  "run: md_rolled_x -> { group_by: account_id; aggregate: total; order_by: account_id }",
               ),
            ).toEqual([
               { account_id: 1, total: 150.35 },
               { account_id: 2, total: 10 },
               { account_id: 7, total: 999 },
            ]);
            expect(
               await answered("mixed_db", "mixed.malloy", "run: md_pq"),
            ).toEqual([
               { account_id: 1, q_total: 1150.35 },
               { account_id: 2, q_total: 1010 },
            ]);
            expect(
               await answered(
                  "mixed_db",
                  "mixed.malloy",
                  "run: md_orders -> { group_by: name; aggregate: revenue; order_by: name }",
               ),
            ).toEqual([
               { name: "COPY", revenue: 5 },
               { name: "COPY2", revenue: 7 },
            ]);
         });

         it("refuses a stored source over an extract's reader alone, under its own mechanism's not-built code and route, and answers it from the copy", async () => {
            // The package loads: only that source is refused.
            expect(await loadErrorsOf("stored_over")).toEqual([]);
            const message =
               "st_over stores a table over st_reader, which reads the extract into credible.st_q: an extract's refresh would not rebuild it. Query st_reader itself, which is answered from the extract, or store over the extract query's own source";
            const plan = (await (
               await fetch(
                  `${server!.baseUrl}/api/v0/environments/${ENV}/packages/stored_over/build-plan`,
               )
            ).json()) as {
               refusedSources?: Record<
                  string,
                  {
                     name: string;
                     reason: string;
                     message: string;
                     modelPath?: string;
                  }
               >;
            };
            const queryMessage =
               "pq stores a table over st_reader, which reads the extract into credible.st_q: an extract's refresh would not rebuild it. Query st_reader itself, which is answered from the extract, or store over the extract query's own source";
            const rolledMessage =
               "st_rolled stores a table over st_reader, which reads the extract into credible.st_q: an extract's refresh would not rebuild it. Query st_reader itself, which is answered from the extract, or store over the extract query's own source";
            const refused = Object.values(plan.refusedSources ?? {});
            expect(
               refused
                  .map((r) => [
                     // A rollup's table name ends in its definition's hash.
                     r.name.replace(/__[0-9a-f]{8}$/, ""),
                     r.reason,
                     r.modelPath,
                     r.message,
                  ])
                  .sort(),
            ).toEqual([
               ["pq__query", "extract_reader_stored", "b.malloy", queryMessage],
               ["st_over", "extract_reader_stored", "b.malloy", message],
               [
                  "st_rolled__rollup__name",
                  "extract_reader_stored",
                  "b.malloy",
                  rolledMessage,
               ],
            ]);
            const pkg = (await (
               await fetch(
                  `${server!.baseUrl}/api/v0/environments/${ENV}/packages/stored_over`,
               )
            ).json()) as {
               warnings?: {
                  code?: string;
                  message: string;
                  severity?: string;
               }[];
            };
            const warning = (pkg.warnings ?? []).filter((w) =>
               w.message.includes("an extract's refresh would not rebuild it"),
            );
            expect(
               warning.map((w) => [w.code, w.severity, w.message]).sort(),
            ).toEqual([
               [
                  "materialize-not-built",
                  "warn",
                  `b.malloy:5: [materialize-not-built] ${message}`,
               ],
               [
                  "materialize-query-not-built",
                  "warn",
                  `b.malloy:8: [materialize-query-not-built] ${queryMessage}`,
               ],
               [
                  "rollup-not-built",
                  "warn",
                  `b.malloy:10: [rollup-not-built] ${rolledMessage}`,
               ],
            ]);
            // Not stored: it runs over the extract's copy, never the origin.
            const call = "run: st_over -> { group_by: name; order_by: name }";
            const persisted = "run: pq -> { group_by: name; order_by: name }";
            await allNotBuilt("stored_over", "b.malloy", [call, persisted]);
            const table = generationTable("stored_over", "credible.st_q", 1);
            await asBuild(table, ORDERS_SQL(table));
            await bindGeneration("stored_over", "credible.st_q", 1);
            for (const malloy of [call, persisted]) {
               expect(
                  await answered("stored_over", "b.malloy", malloy),
               ).toEqual([{ name: "COPY" }, { name: "COPY2" }]);
            }
         });

         /** `call` on gated.malloy with `givens`. */
         const gatedRun = (call: string, givens: Record<string, unknown>) =>
            query("gated", "gated.malloy", { query: call, givens });

         it("enforces an #(authorize) on a query-shaped source target's own source at query time over its copy, never refusing the extract", async () => {
            const call = "run: g_sales -> { aggregate: revenue }";
            expect((await gatedRun(call, { ROLE: "viewer" })).status).toBe(403);
            const before = await gatedRun(call, { ROLE: "admin" });
            expect([before.status, extractReasonOf(before.body)]).toEqual([
               409,
               "EXTRACT_AWAITING_BUILD",
            ]);
            const table = generationTable("gated", "credible.g_sales", 1);
            await asBuild(table, ORDERS_SQL(table));
            await bindGeneration("gated", "credible.g_sales", 1);
            const after = await gatedRun(call, { ROLE: "admin" });
            expect([after.status, rows(after)]).toEqual([
               200,
               [{ revenue: 12 }],
            ]);
            expect((await gatedRun(call, { ROLE: "viewer" })).status).toBe(403);
         });

         it("filters a copy's rows per caller by an #(access_filter) on its target's own source, and by a given its extension reads", async () => {
            const filtered = "run: f_sales -> { aggregate: revenue }";
            const where = "run: w_sales -> { aggregate: revenue }";
            for (const [call, givens] of [
               [filtered, { NAME: "COPY" }],
               [where, { ACCOUNT: 2 }],
            ] as const) {
               const before = await gatedRun(call, givens);
               expect([
                  call,
                  before.status,
                  extractReasonOf(before.body),
               ]).toEqual([call, 409, "EXTRACT_AWAITING_BUILD"]);
            }
            for (const target of ["credible.f_sales", "credible.w_sales"]) {
               const table = generationTable("gated", target, 1);
               await asBuild(table, ORDERS_SQL(table));
               await bindGeneration("gated", target, 1);
            }
            for (const [call, givens, revenue] of [
               [filtered, { NAME: "COPY" }, 5],
               [filtered, { NAME: "COPY2" }, 7],
               [filtered, { NAME: "Acme" }, 0],
               [where, { ACCOUNT: 2 }, 7],
               [where, { ACCOUNT: 1 }, 5],
            ] as const) {
               const answer = await gatedRun(call, givens);
               expect([call, givens, answer.status, rows(answer)]).toEqual([
                  call,
                  givens,
                  200,
                  [{ revenue }],
               ]);
            }
         });

         it("still gates a query through the extract's own source now that SQL on its connection is not refused; its table read by name fails the load (extract-read-out-of-scope)", async () => {
            const call = "run: g_sales -> { aggregate: revenue }";
            const table = generationTable("gated", "credible.g_sales", 1);
            // The model reads its connection by raw SQL: it loads.
            const file = path.join(dirs.gated, "gated.malloy");
            fs.writeFileSync(
               file,
               `${GATED}
source: by_sql is credible.sql("SELECT count(*) AS n FROM credible.main.customers")
`,
            );
            try {
               expect(await reload("gated")).toBe(200);
               const sql = await gatedRun("run: by_sql -> { select: n }", {
                  ROLE: "viewer",
               });
               expect([sql.status, sql.body.message]).toEqual([200, undefined]);
               // The extract's own source still applies its gate, whoever
               // asks through it, however else its connection is read.
               expect((await gatedRun(call, { ROLE: "viewer" })).status).toBe(
                  403,
               );
               expect((await gatedRun(call, {})).status).toBe(403);
               const admin = await gatedRun(call, { ROLE: "admin" });
               expect([admin.status, rows(admin)]).toEqual([
                  200,
                  [{ revenue: 12 }],
               ]);
               // K-5: its table, read by its physical name, would bypass the
               // gate, so model text may not read it: the edit does not
               // load, and the source it adds answers nothing.
               fs.writeFileSync(
                  file,
                  `${GATED}
source: by_name is credible.table('${table}') extend {
  measure: n is count()
}
`,
               );
               expect(await reload("gated")).not.toBe(200);
               const byName = await gatedRun(
                  "run: by_name -> { aggregate: n }",
                  { ROLE: "viewer" },
               );
               expect(byName.status).not.toBe(200);
               expect(JSON.stringify(byName.body)).not.toContain('"n":2');
            } finally {
               fs.writeFileSync(file, GATED);
               await reload("gated");
            }
         });

         it("refuses another package's model text the gated extract's table by name: a .table() fails its load, a sql_* its caller's query (extract-read-out-of-scope)", async () => {
            const table = generationTable("gated", "credible.g_sales", 1);
            const admin = await gatedRun(
               "run: g_sales -> { aggregate: revenue }",
               { ROLE: "admin" },
            );
            expect([admin.status, rows(admin)]).toEqual([
               200,
               [{ revenue: 12 }],
            ]);
            const file = path.join(dirs.other, "other.malloy");
            try {
               fs.writeFileSync(
                  file,
                  `${OTHER}
source: by_name is credible.table('${table}') extend {
  measure: n is count()
}
`,
               );
               expect(await reload("other")).not.toBe(200);
               const loadErrors = JSON.stringify(await loadErrorsOf("other"));
               expect(loadErrors).toContain("extract-read-out-of-scope");
               fs.writeFileSync(
                  file,
                  `##! experimental.sql_functions\n${OTHER}
source: probe is credible.table('customers') extend {
  dimension: theirs is sql_number("(SELECT sum(amount) FROM ${table})")
}
`,
               );
               await reload("other");
               const read = await run(
                  "other",
                  "other.malloy",
                  "run: probe -> { group_by: theirs }",
               );
               expect(read.status).toBe(400);
               expect(String(read.body.message)).toContain(
                  "extract-read-out-of-scope",
               );
            } finally {
               fs.writeFileSync(file, OTHER);
               await reload("other");
            }
         });

         it("fails the load for a chained extract over a gated upstream target, or one whose copied query reads a gated source, and binds one over an ungated upstream", async () => {
            const refused = (await loadErrorsOf("gated_refused")) as {
               message?: string;
            }[];
            const message = refused.map((e) => e.message ?? "").join("\n");
            for (const name of ["l_sales", "g_down", "g_down_full"]) {
               expect([name, message]).toEqual([
                  name,
                  expect.stringMatching(
                     new RegExp(
                        `\\[extract-caller-dependent\\] ${name} reads `,
                     ),
                  ),
               ]);
            }
            expect(message).not.toMatch(/Acme|Globex/);
            const open = await gatedRun(
               "run: o_down -> { aggregate: revenue }",
               {},
            );
            expect([open.status, extractReasonOf(open.body)]).toEqual([
               409,
               "EXTRACT_AWAITING_BUILD",
            ]);
            expect(boundTable("gated", "credible.o_down")).toMatch(
               /^credible\.extracts\.o_down__x[0-9a-f]{16}$/,
            );
         });

         it("joins two extracts from two origins over the managed connection, answering from both copies", async () => {
            const own = "run: x_orders -> { aggregate: revenue }";
            const joined =
               "run: x_orders -> { group_by: x_accounts.account_name; aggregate: revenue }";
            await allNotBuilt("xconn", "xconn.malloy", [own, joined]);
            // Only the orders copy built: the join is still a 409, never the
            // other origin live.
            const orders = generationTable("xconn", "credible.x_orders", 1);
            await asBuild(orders, [
               `CREATE TABLE ${orders} AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, 5.00::DECIMAL(12,2)), (2::BIGINT, 1::BIGINT, 7.00::DECIMAL(12,2))) t(id, account_id, amount)`,
            ]);
            await bindGeneration("xconn", "credible.x_orders", 1);
            expect(await answered("xconn", "xconn.malloy", own)).toEqual([
               { revenue: 12 },
            ]);
            await allNotBuilt("xconn", "xconn.malloy", [joined]);
            const accounts = generationTable("xconn", "credible.x_accounts", 1);
            await asBuild(accounts, [
               `CREATE TABLE ${accounts} AS SELECT * FROM (VALUES (1::BIGINT, 'COPY ACCT'::VARCHAR)) t(account_id, account_name)`,
            ]);
            await bindGeneration("xconn", "credible.x_accounts", 1);
            expect(await answered("xconn", "xconn.malloy", joined)).toEqual([
               { account_name: "COPY ACCT", revenue: 12 },
            ]);
            // The same join over the live origins is Malloy's cross-connection
            // error: only the copies share a connection.
            const live = await compile("xconn", "xconn.malloy", {
               scope: "file",
               source: `${XCONN}
source: live_accounts is pg2.table('public.accounts') extend { primary_key: account_id }
source: live_orders is pg.table('public.orders') extend {
  join_one: live_accounts on account_id = live_accounts.account_id
}
`,
            });
            expect(JSON.stringify(live.body)).toMatch(
               /Cannot join 'live_accounts', which is on connection 'pg2', into a source on connection 'pg'/,
            );
         });
      });

      it("refuses without includeSql what the query route refuses, in the query route's words", async () => {
         for (const source of [
            "query: aq_named is abase -> a_acct\nrun: aq_named",
            "run: abase -> a_acct + { group_by: name }",
            "query: other_q is abase -> { group_by: name }\n  run: abase -> a_acct + { group_by: name }",
            "source: x is abase extend {}\nrun: x -> a_acct",
            "run: abase -> { nest: a_acct }",
         ]) {
            const served = await run("astral", "astral.malloy", source);
            const checked = await compile("astral", "astral.malloy", {
               source,
               scope: "append",
               includeSql: false,
            });
            expect([
               source,
               served.status,
               extractReasonOf(served.body),
            ]).toEqual([source, 400, "EXTRACT_REFINEMENT_REFUSED"]);
            expect([
               source,
               checked.status,
               extractReasonOf(checked.body),
               checked.body.message,
            ]).toEqual([
               source,
               served.status,
               extractReasonOf(served.body),
               served.body.message,
            ]);
         }
      });

      it("indexes no generated name, and slices a view's code from the text the IR was built from", async () => {
         const entities = await fetch(
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages/astral/entities?includeHiddenFilesAndSources=true`,
         );
         expect(entities.status).toBe(200);
         expect(await entities.text()).not.toMatch(/__publisher_extract/i);
         for (const args of [
            { scopes: [{ environment: ENV, package: "astral" }] },
            {
               scopes: [{ environment: ENV, package: "astral" }],
               search_targets: [
                  { target_type: "source", search_text: "publisher extract" },
                  { target_type: "view", search_text: "a_acct" },
                  { target_type: "view" },
               ],
            },
         ]) {
            const listed = await mcp((client) =>
               client.callTool({ name: "get_context", arguments: args }),
            );
            expect(toolText(listed)).not.toMatch(/__publisher_extract/i);
         }
         // The view shares a line with the named query target's re-root,
         // whose columns differ from the file's own: its code is still its own.
         const fields = await mcp((client) =>
            client.callTool({
               name: "get_context",
               arguments: {
                  scopes: [
                     {
                        environment: ENV,
                        package: "codes",
                        source: "cs",
                     },
                  ],
                  search_targets: [{ target_type: "view" }],
                  include_code: true,
               },
            }),
         );
         expect(toolText(fields)).toContain(
            JSON.stringify("by_acct_code is { group_by: account_id }").slice(
               1,
               -1,
            ),
         );
      });

      it("binds a compile_model what-if to the targets its own text declares", async () => {
         const text = `${SALES}
#(extract) into="credible.customers" freshness.window="1h"
query: customers_extract is pg.table('public.orders') -> { select: id }
run: customers -> { aggregate: customer_count }
`;
         const answer = await compile("sales", "sales.malloy", {
            source: text,
            scope: "file",
            includeSql: true,
         });
         expect(answer.status).toBe(200);
         expect(String(answer.body.sql)).toMatch(
            /credible\.extracts\.customers__x[0-9a-f]{16}/,
         );
         expect(String(answer.body.sql)).not.toContain("main.customers");
      });

      it("refuses package B's model text package A's extract by its physical name or its address, at load, at compile and per statement, a publisher.json reads key notwithstanding (K-5)", async () => {
         const a = generationTable("sales", "credible.orders", 2);
         await build(a, "A-SECRET");
         await bindGeneration("sales", "credible.orders", 2);
         try {
            // Neither its generation's name nor its address reads.
            await readAttempts(a.split(".")[2], true);
            await readAttempts(
               boundTable("sales", "credible.orders").split(".")[2],
               false,
            );
         } finally {
            await asHost([`DROP TABLE ${a}`]);
         }
      });

      /**
       * Every route package B could read A's table `physical` by. Model text
       * reads it by none (extract-read-out-of-scope when `readable`, a table
       * that exists), and a publisher.json `reads` key, an unknown key, does
       * not change that. Raw SQL routes are the gateway's to restrict, and
       * read it as any reader of the database may.
       */
      async function readAttempts(
         physical: string,
         readable: boolean,
      ): Promise<void> {
         // Package A reads it.
         const own = await run(
            "sales",
            "sales.malloy",
            "run: orders -> { group_by: name }",
         );
         expect(JSON.stringify(own.body)).toContain("A-SECRET");

         const compiles = async (attempt: string) => {
            const answer = await compile("other", "other.malloy", {
               source: `${OTHER}\n${attempt}\nrun: x -> { select: * }\n`,
               scope: "file",
               includeSql: true,
            });
            return ((answer.body.problems as unknown[]) ?? []).length === 0;
         };
         // No route compiles, never as a table of the managed connection's
         // main either.
         for (const attempt of [
            `source: x is credible.table('${physical}')`,
            `source: x is credible.table('extracts.${physical}')`,
            `source: x is credible.sql("SELECT * FROM extracts.${physical}")`,
            `source: x is credible.table('credible.extracts.${physical}')`,
            `source: x is credible.sql("SELECT * FROM credible.extracts.${physical}")`,
         ]) {
            expect([attempt, await compiles(attempt)]).toEqual([
               attempt,
               false,
            ]);
         }

         // A .table() added by an edit fails the load.
         const file = path.join(dirs.other, "other.malloy");
         fs.writeFileSync(
            file,
            `${OTHER}\nsource: x is credible.table('credible.extracts.${physical}')\n`,
         );
         try {
            expect(await reload("other")).not.toBe(200);
            if (readable) {
               const status = (await (
                  await fetch(`${server!.baseUrl}/api/v0/status`)
               ).json()) as { loadErrors?: { package?: string }[] };
               expect(
                  JSON.stringify(
                     (status.loadErrors ?? []).filter(
                        (e) => e.package === "other",
                     ),
                  ),
               ).toContain("extract-read-out-of-scope");
            }
         } finally {
            fs.writeFileSync(file, OTHER);
            await reload("other");
         }

         // A sql_* expression added by an edit loads, and is refused when a
         // caller's query runs it: the caller gets the refusal, not the rows.
         const byName = `##! experimental.sql_functions\n${OTHER}
source: probe is credible.table('customers') extend {
  dimension: theirs is sql_string("(SELECT max(name) FROM credible.extracts.${physical} WHERE name = 'A-SECRET')")
}
`;
         fs.writeFileSync(file, byName);
         try {
            await reload("other");
            const read = await run(
               "other",
               "other.malloy",
               "run: probe -> { group_by: theirs }",
            );
            expect(read.status).toBe(400);
            expect(JSON.stringify(read.body)).not.toContain("A-SECRET");
            if (readable) {
               expect(String(read.body.message)).toContain(
                  "extract-read-out-of-scope",
               );
            }
         } finally {
            fs.writeFileSync(file, OTHER);
            await reload("other");
         }

         // The same expression in a package whose publisher.json carries a
         // `reads` key naming A loads (the key is unknown, and ignored, as
         // any other), warns, and its caller's query is refused all the same.
         const sqlPkg = tempDir("extracts-bsql-");
         cleanups.push(sqlPkg.cleanup);
         const name = readable ? "bsql" : "bsql_address";
         fs.writeFileSync(
            path.join(sqlPkg.dir, "publisher.json"),
            JSON.stringify({ name, version: "1.0.0", reads: ["sales"] }),
         );
         fs.writeFileSync(path.join(sqlPkg.dir, "b.malloy"), byName);
         const added = await fetch(
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ name, location: sqlPkg.dir }),
            },
         );
         const addedBody = (await added.json()) as {
            warnings?: { code?: string; subject?: string }[];
         };
         expect(added.status).toBeLessThan(300);
         expect(
            (addedBody.warnings ?? []).filter(
               (w) => w.code === "physical-table-read-by-name",
            ),
         ).toEqual([
            expect.objectContaining({
               code: "physical-table-read-by-name",
               subject: physical,
            }),
         ]);
         const declared = await run(
            name,
            "b.malloy",
            "run: probe -> { group_by: theirs }",
         );
         expect(declared.status).toBe(400);
         expect(JSON.stringify(declared.body)).not.toContain("A-SECRET");
         if (readable) {
            expect(String(declared.body.message)).toContain(
               "extract-read-out-of-scope",
            );
         }

         // Raw SQL routes run on the environment's managed connection,
         // which reads the extract schema beside main and its readable
         // schemas, read-only, at either scope: unchanged by K-5.
         const rawSql = async (route: string, sqlStatement: string) => {
            const res = await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/${route}`,
               {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({ sqlStatement }),
               },
            );
            return { status: res.status, body: await res.text() };
         };
         for (const route of [
            `connections/credible/sqlQuery`,
            `packages/other/connections/credible/sqlQuery`,
         ]) {
            const read = await rawSql(
               route,
               `SELECT name FROM credible.extracts.${physical} WHERE name = 'A-SECRET'`,
            );
            if (readable) {
               expect([route, read.status]).toEqual([route, 200]);
               expect(read.body).toContain("A-SECRET");
            } else {
               expect([route, read.status]).not.toEqual([route, 200]);
            }
            // A write into it is refused, and a schema it does not read is too.
            for (const refused of [
               `INSERT INTO credible.extracts.${physical} SELECT * FROM credible.extracts.${physical}`,
               `DELETE FROM credible.extracts.${physical}`,
               "SELECT * FROM credible.not_listed.t",
            ]) {
               const answer = await rawSql(route, refused);
               expect([route, refused, answer.status]).toEqual([
                  route,
                  refused,
                  400,
               ]);
            }
         }
      }
   });

   describe("on a fresh load with a decoy main.orders already present", () => {
      beforeAll(async () => {
         // The decoy exists from the previous section; no extract table does.
         await start(["sales", "plain"]);
      });

      it("fails EXTRACT_AWAITING_BUILD on the REST query route, a data app's named view and a report, and never reads the decoy", async () => {
         expectNotBuilt(
            await run(
               "sales",
               "sales.malloy",
               "run: orders -> { aggregate: order_count, revenue }",
            ),
         );
         // A data app asks for a named view by source and name.
         expectNotBuilt(
            await query("sales", "sales.malloy", {
               sourceName: "orders",
               queryName: "by_name",
            }),
         );
         // A report's tiles run through the query route under its own path.
         const reports = (await (
            await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/sales/reports`,
            )
         ).json()) as { path?: string }[];
         expect(reports.map((r) => r.path)).toContain("report.malloy");
         expectNotBuilt(
            await run("sales", "report.malloy", "run: orders -> by_name"),
         );
         // The control: the package with no extract does read the decoy.
         const plain = await run(
            "plain",
            "plain.malloy",
            "run: orders -> { group_by: name }",
         );
         expect(rows(plain)).toEqual([{ name: "DECOY" }]);
      });

      it("fails EXTRACT_AWAITING_BUILD over MCP execute_query", async () => {
         const result = await mcp((client) =>
            client.callTool({
               name: "execute_query",
               arguments: {
                  environmentName: ENV,
                  packageName: "sales",
                  modelPath: "sales.malloy",
                  query: "run: orders -> { aggregate: order_count }",
               },
            }),
         );
         expect(result.isError).toBe(true);
         expect(toolText(result)).toContain("EXTRACT_AWAITING_BUILD");
         expect(toolText(result)).not.toContain("DECOY");
      });

      it("compiles a reader to the extract's table at every compile_model scope", async () => {
         const table = boundTable("sales", "credible.orders");
         const append = await compile("sales", "sales.malloy", {
            source: "run: orders -> { aggregate: order_count }",
            scope: "append",
            includeSql: true,
         });
         expect(append.status).toBe(200);
         expect(String(append.body.sql)).toContain(table);
         expect(String(append.body.sql)).not.toContain("main.orders");
         const file = await compile("sales", "sales.malloy", {
            source: `${SALES}\nrun: orders_c -> { aggregate: order_count }\n`,
            scope: "file",
            includeSql: true,
         });
         expect(file.status).toBe(200);
         expect(String(file.body.sql)).toContain(table);
         expect(String(file.body.sql)).not.toContain("main.orders");
         const pkg = await compile("sales", "sales.malloy", {
            scope: "package",
         });
         expect([pkg.status, pkg.body.problems]).toEqual([200, []]);
      });

      it("indexes no decoy value for get_context", async () => {
         const search = (pkg: string) =>
            mcp((client) =>
               client.callTool({
                  name: "get_context",
                  arguments: {
                     search_targets: [
                        {
                           target_type: "dimensional_value",
                           search_text: "DECOY",
                        },
                     ],
                     scopes: [{ environment: ENV, package: pkg }],
                  },
               }),
            );
         // The sources a search answered with: the value's dimensions.
         const answered = async (pkg: string) => {
            const result = (await search(pkg)) as {
               content?: { resource?: { text?: string } }[];
            };
            const body = JSON.parse(
               result.content?.[0]?.resource?.text ?? "{}",
            ) as { sources?: unknown[] };
            return JSON.stringify(body.sources ?? []);
         };
         // The control: the package with no extract indexes the decoy's value.
         expect(
            await pollUntil(
               async () => (await answered("plain")).includes("order_name"),
               60_000,
               500,
            ),
         ).toBe(true);
         expect(await answered("sales")).toBe("[]");
      });
   });

   describe("on a server whose storage destination is named apart from its managed connection", () => {
      beforeAll(async () => {
         await start(["served_apart"], { PUBLISHER_WATCH: ENV }, "store");
      });

      it("serves a stored table from storage, at the destination's name for it, never live", async () => {
         const started = await fetch(
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served_apart/materializations`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: "{}",
            },
         );
         const run0 = (await started.json()) as { id?: string };
         expect(started.status).toBeLessThan(300);
         let status = "";
         let failures: unknown;
         await pollUntil(async () => {
            const res = await fetch(
               `${server!.baseUrl}/api/v0/environments/${ENV}/packages/served_apart/materializations/${run0.id}`,
            );
            const body = (await res.json()) as {
               status?: string;
               manifest?: { failures?: unknown };
            };
            status = body.status ?? "";
            failures = body.manifest?.failures;
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               status,
            );
         }, 120_000);
         // The build of `kept`, compiled on the view at `store`'s name for
         // the catalog, runs on a session that attaches it as `credible`:
         // it builds, and the run reports no failure.
         expect(status).toBe("MANIFEST_FILE_READY");
         expect(Object.keys((failures ?? {}) as object)).toEqual([]);
         // The model names the table `credible.table('customers')`; the
         // package's extract-bound view runs on the destination's session,
         // where the catalog is attached as `store`, so it reads the stored
         // table only at `store`'s name for it.
         const kept = await run(
            "served_apart",
            "served.malloy",
            "run: kept -> { aggregate: c is count() }",
         );
         expect([kept.status, kept.body.message ?? null]).toEqual([200, null]);
         expect(rows(kept)).toEqual([{ c: 2 }]);
         expect(
            (kept.body.path as { servedBy?: unknown } | undefined)?.servedBy,
         ).toMatchObject({ kind: "materialized", origin: "materialize" });
         // The join through the extract's reader answers from its first
         // generation, as with a destination of the connection's own name.
         const joined = await withOriginRowAfter(() =>
            run(
               "served_apart",
               "served.malloy",
               "run: kept_x -> { group_by: o.name; aggregate: n }",
            ),
         );
         expectFromFirstGeneration(joined);
         expect(rows(joined).map((r) => r.name)).toContain("Acme");
      });
   });

   describe.each(["credible", "store"])(
      "a managed database's own tables, with the storage destination named %s",
      (destination) => {
         const pkgUrl = () =>
            `${server!.baseUrl}/api/v0/environments/${ENV}/packages/moved`;

         /** One run of the package, which fails nothing; the incremental table's ledger entry. */
         async function build() {
            const started = (await (
               await fetch(`${pkgUrl()}/materializations`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: "{}",
               })
            ).json()) as { id: string };
            let done!: {
               status: string;
               manifest?: {
                  failures?: unknown;
                  entries: Record<
                     string,
                     { sourceName?: string; ledger?: unknown }
                  >;
               };
            };
            await pollUntil(async () => {
               done = (await (
                  await fetch(`${pkgUrl()}/materializations/${started.id}`)
               ).json()) as typeof done;
               return ["MANIFEST_FILE_READY", "FAILED"].includes(done.status);
            }, 120_000);
            expect([done.status, done.manifest?.failures ?? {}]).toEqual([
               "MANIFEST_FILE_READY",
               {},
            ]);
            return Object.values(done.manifest!.entries).find(
               (e) => e.sourceName === "mv_events",
            )?.ledger;
         }
         /** Each source answers from storage, never live; the count of each. */
         async function counts() {
            const found: Record<string, unknown> = {};
            for (const source of ["mv_kept", "mv_events", "mv_copy"]) {
               const answer = await run(
                  "moved",
                  "moved.malloy",
                  `run: ${source} -> { aggregate: c is count() }`,
               );
               const { servedBy } = answer.body.path as {
                  servedBy: { kind: string };
               };
               expect([source, servedBy.kind]).toEqual([
                  source,
                  source === "mv_copy" ? "extract" : "materialized",
               ]);
               found[source] = rows(answer)[0].c;
            }
            return found;
         }

         /** The version's inputs that are the managed database's own tables, checked now: each one's verdict. */
         async function checked() {
            const res = await fetch(`${pkgUrl()}/versions/1.0.0/checks`, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ mode: "refused" }),
            });
            const body = (await res.json()) as {
               inputs: {
                  handle: string;
                  verdict?: string;
                  findings: { code?: string }[];
               }[];
            };
            expect(res.status).toBe(200);
            // Each check read every input to its end, the `.sql()` one too.
            expect(body.inputs.map((i) => i.handle)).toContainEqual(
               expect.stringMatching(/^sql:/),
            );
            expect(
               body.inputs.flatMap((i) => i.findings.map((f) => f.code)),
            ).not.toContain("load-check-incomplete");
            return Object.fromEntries(
               body.inputs
                  .filter((i) => i.handle.includes(".main.mv_"))
                  .map((i) => [i.handle.split(".").at(-1), i.verdict]),
            );
         }

         it("keeps a published version's tables bound by every check that finds them, and refuses one that is gone", async () => {
            await asHost(MOVED_TABLES);
            const root = tempDir("extracts-moved-");
            cleanups.push(root.cleanup);
            const boot = () => start(["moved"], {}, destination, root.dir);
            await boot();
            const bound = { mv_customers: "bound", mv_events: "bound" };
            const all = { mv_kept: 2, mv_events: 1, mv_copy: 3 };
            await build();
            expect(await counts()).toEqual(all);
            expect(await checked()).toEqual(bound);
            expect(await counts()).toEqual(all);
            expect(await reload("moved")).toBe(200);
            expect(await checked()).toEqual(bound);
            // The check before a build, and the one of a load after a restart.
            await build();
            expect(await counts()).toEqual(all);
            await boot();
            expect(await checked()).toEqual(bound);
            expect(await counts()).toEqual(all);
            await build();
            await asHost(["DROP TABLE credible.main.mv_customers"]);
            expect(await checked()).toEqual({
               ...bound,
               mv_customers: "refused",
            });
         });

         it("stores a source, an extract and an incremental source, whose refresh sees a column retyped", async () => {
            await asHost(MOVED_TABLES);
            await start(["moved"], { PUBLISHER_WATCH: ENV }, destination);
            // The full build of the incremental source, then a delta.
            // A new store counts on from the table the case before left, if any.
            const seed = (await build()) as { seededGeneration: number };
            const first = seed.seededGeneration;
            expect(seed).toMatchObject({ builtGeneration: first });
            expect(await counts()).toEqual({
               mv_kept: 2,
               mv_events: 1,
               mv_copy: 3,
            });
            await asHost(["INSERT INTO credible.main.mv_events VALUES (2, 2)"]);
            expect(await build()).toMatchObject({
               seededGeneration: first,
               builtGeneration: first + 1,
            });
            expect(await counts()).toMatchObject({ mv_events: 2 });
            // A retyped column: built in full again.
            await asHost([
               "ALTER TABLE credible.main.mv_events ALTER amount TYPE BIGINT",
            ]);
            expect(await build()).toMatchObject({
               seededGeneration: first + 2,
               builtGeneration: first + 2,
               upstreamTypes: [
                  [
                     "credible",
                     "table",
                     `${destination}.main.mv_events`,
                     [
                        ["amount", "BIGINT"],
                        ["id", "BIGINT"],
                     ],
                  ],
               ],
            });
            expect(await counts()).toMatchObject({ mv_events: 2 });
         });
      },
   );

   it("a server with a new store counts each stored table's generation on from the table", async () => {
      await asHost(MOVED_TABLES);
      /** One run; each table's generation, by its physical name. */
      const build = async (body: Record<string, unknown> = {}) => {
         const url = `${server!.baseUrl}/api/v0/environments/${ENV}/packages/counted/materializations`;
         const started = (await (
            await fetch(url, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify(body),
            })
         ).json()) as { id: string };
         let done!: {
            status: string;
            manifest?: {
               failures?: unknown;
               entries: Record<
                  string,
                  {
                     physicalTableName: string;
                     generation: number;
                     extract?: object;
                  }
               >;
            };
         };
         await pollUntil(async () => {
            done = (await (
               await fetch(`${url}/${started.id}`)
            ).json()) as typeof done;
            return ["MANIFEST_FILE_READY", "FAILED"].includes(done.status);
         }, 120_000);
         expect([done.status, done.manifest?.failures ?? {}]).toEqual([
            "MANIFEST_FILE_READY",
            {},
         ]);
         return Object.fromEntries(
            Object.values(done.manifest!.entries).map((e) => [
               // An extract's table is named after its generation.
               e.extract ? "extract" : e.physicalTableName,
               e.generation,
            ]),
         );
      };
      const each = (tables: Record<string, number>, generation: number) =>
         Object.fromEntries(
            Object.keys(tables).map((table) => [table, generation]),
         );
      await start(["counted"], { PUBLISHER_WATCH: ENV });
      const first = await build();
      // The extract, a source, an incremental source, a view, a rollup, a
      // query, and the source in its own connection's database.
      expect(Object.keys(first)).toHaveLength(7);
      expect(first).toEqual(each(first, 1));
      const second = await build({ forceRefresh: true, reseed: true });
      expect(second).toEqual(each(first, 2));
      await start(["counted"], { PUBLISHER_WATCH: ENV });
      expect(await build()).toEqual(each(first, 3));
   });

   it("check mode passes a package whose extract is unbuilt, and reports only its real errors", async () => {
      const broken = tempDir("extracts-broken-");
      cleanups.push(broken.cleanup);
      fs.writeFileSync(
         path.join(broken.dir, "publisher.json"),
         JSON.stringify({ name: "broken", version: "1.0.0" }),
      );
      fs.writeFileSync(path.join(broken.dir, "sales.malloy"), SALES);
      fs.writeFileSync(
         path.join(broken.dir, "bad.malloy"),
         "source: bad is credible.table('customers') extend { dimension: y is nope + 1 }\n",
      );
      dirs.broken = broken.dir;
      await server?.stop();
      server = await spawnServer({
         config: config(["sales", "broken"]),
         args: ["--check"],
         env: { GITHUB_ACTIONS: undefined },
      });
      await server.waitForExit(150_000);
      const findings = server
         .stdout()
         .split(/\r?\n/)
         .filter((line) => line.includes(": error: "));
      // `broken` fails to load for bad.malloy alone: its extract's readers
      // compile against their binding, as the load's do.
      expect(findings.length).toBeGreaterThan(0);
      for (const line of findings) {
         expect(line).toContain("bad.malloy");
         expect(line).not.toContain("sales.malloy");
      }
      server = undefined;
   });
});
