// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` persisted view or named query over a `#(materialize)` pair
 * table (an inlined join_many) stored in its own destination is built from
 * that table with its join put back (text/pair_reroot.ts), and served from
 * its own table, equal to live.
 *
 *  - The drop-raw proof, per shape: the pair table is built alone, every raw
 *    table is then emptied out of band, and the downstream, built next,
 *    still builds into the destination with `upstreamReuse: "reused"`, names
 *    the pair table in `builtFrom`, and serves every query from its own
 *    table, equal to what live answered before the raw rows went: a
 *    childless parent (the pair table's parent-row flag), a parent's own
 *    measure and `count()` once per parent, `count`, `sum`, `avg`, `min` and
 *    `max` through the join, a model measure and an inline one, through one
 *    join and through a path of two.
 *  - A pair table whose leaf key check failed refuses the downstream at run
 *    (`schema_incompatible`), naming the upstream and the check, and its
 *    queries answer live.
 *  - A pair table behind a gate: the downstream is refused at plan, as every
 *    frozen table over a gate is, and each caller's answer equals live's.
 *
 * Every grouping and order is by a number: a Postgres warehouse compares
 * strings under its collation and a destination byte-exact, and a query
 * that orders a string is answered live by design.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the warehouse and the
 * DuckLake catalog; the build in the destination runs on DuckDB.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import type { RefusedReason } from "../../src/service/materialization/domain/types";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";

const ENV = "e1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/**
 * The raw tables, in the warehouse's `public` schema. Order 3 has no item (a
 * childless parent); item 101 has no option (a childless middle row). With
 * `duplicateLeaf`, item 102 is held by two orders: the leaf's key is not
 * unique.
 */
const RAW = (duplicateLeaf: boolean): Record<string, string> => ({
   sp_orders: `SELECT * FROM (VALUES
    (1, 'x', CAST(10.0 AS DECIMAL(10,1))),
    (2, 'x', CAST(20.0 AS DECIMAL(10,1))),
    (3, 'y', CAST(5.0 AS DECIMAL(10,1))),
    (4, 'z', CAST(7.0 AS DECIMAL(10,1)))
  ) AS t(id, cust, amount)`,
   sp_items: `SELECT * FROM (VALUES
    (100, 1, CAST(3.00 AS DECIMAL(10,2))),
    (101, 1, CAST(4.50 AS DECIMAL(10,2))),
    (102, 2, CAST(6.00 AS DECIMAL(10,2))),
    (${duplicateLeaf ? 102 : 103}, 4, CAST(1.25 AS DECIMAL(10,2)))
  ) AS t(item_id, order_id, price)`,
   sp_opts: `SELECT * FROM (VALUES
    (1000, 100, CAST(0.50 AS DECIMAL(10,2))),
    (1001, 100, CAST(0.25 AS DECIMAL(10,2))),
    (1002, 102, CAST(1.00 AS DECIMAL(10,2)))
  ) AS t(option_id, item_id, extra)`,
});

const HEAD = `##! experimental { persistence }
`;

/** One join: orders through items, stored in `lake`. */
const ONE_LEVEL = `${HEAD}source: items is warehouse.table('public.sp_items') extend {
  primary_key: item_id
}

#(materialize) storage="lake" inline=["items"]
source: orders is warehouse.table('public.sp_orders') extend {
  primary_key: id
  join_many: items is items on items.order_id = id
  measure: total is amount.sum()
  measure: item_count is items.count()
  measure: price_sum is items.price.sum()
}
`;

/** The measures every one-join downstream groups, model and inline alike. */
const ONE_LEVEL_AGGREGATES = `group_by: id
    aggregate:
      total
      n is count()
      item_count
      price_sum
      avg_price is items.price.avg()
      min_price is items.price.min()
      max_price is items.price.max()
      avg_amount is amount.avg()
      inline_items is items.count()`;

const ONE_LEVEL_COLUMNS = `id, total, n, item_count, price_sum, avg_price, min_price, max_price, avg_amount, inline_items`;

/**
 * The queries each one-join downstream answers from its table: every row,
 * the rows past the childless parent, and a roll-up of its columns.
 */
const oneLevelQueries = (result: string): string[] => [
   `run: ${result} -> { select: ${ONE_LEVEL_COLUMNS}; order_by: id }`,
   `run: ${result} -> { where: id > 2; select: ${ONE_LEVEL_COLUMNS}; order_by: id }`,
   `run: ${result} -> {
  aggregate:
    orders_n is count()
    total_sum is total.sum()
    items_sum is item_count.sum()
    price_total is price_sum.sum()
    amount_avg is avg_amount.avg()
}`,
];

/** A path of two joins: orders through items through options, stored in `lake`. */
const TWO_LEVEL = `${HEAD}source: opts is warehouse.table('public.sp_opts') extend {
  primary_key: option_id
}

source: items is warehouse.table('public.sp_items') extend {
  primary_key: item_id
  join_many: options is opts on options.item_id = item_id
}

#(materialize) storage="lake" inline=["items.options"]
source: orders is warehouse.table('public.sp_orders') extend {
  primary_key: id
  join_many: items is items on items.order_id = id
  measure: total is amount.sum()
}

source: s is orders extend {
  #@ persist storage="lake"
  view: by_id is {
    group_by: id
    aggregate:
      total
      n is count()
      item_count is items.count()
      option_count is items.options.count()
      price_sum is items.price.sum()
      extra_sum is items.options.extra.sum()
      avg_extra is items.options.extra.avg()
      min_extra is items.options.extra.min()
      max_extra is items.options.extra.max()
  }
}
`;

const TWO_LEVEL_COLUMNS = `id, total, n, item_count, option_count, price_sum, extra_sum, avg_extra, min_extra, max_extra`;

interface Mechanism {
   label: string;
   files: Record<string, string>;
   /** The downstream's entry's `sourceName`. */
   downstream: RegExp;
   /** Each query answered from the downstream's table (or live, refused). */
   queries: string[];
   /** The givens each query runs under, one answer per set. */
   givens?: Record<string, unknown>[];
   duplicateLeaf?: boolean;
   /** Built and served (the default), or refused, and where. */
   expect?:
      | { refusedAtPlan: RegExp; reason: RefusedReason }
      | { failedAtRun: RegExp; code: string };
}

const MECHANISMS: Mechanism[] = [
   {
      label: "a storage= persisted view through one join",
      files: {
         "m.malloy": `${ONE_LEVEL}
source: s is orders extend {
  #@ persist storage="lake"
  view: by_id is {
    ${ONE_LEVEL_AGGREGATES}
  }
}
`,
      },
      downstream: /^s__by_id__view$/,
      queries: oneLevelQueries("s -> by_id"),
   },
   {
      label: "a storage= persisted query through one join",
      files: {
         "m.malloy": `${ONE_LEVEL}
#@ persist storage="lake"
query: q is orders -> {
  ${ONE_LEVEL_AGGREGATES}
}
`,
      },
      downstream: /^q__query$/,
      queries: oneLevelQueries("q"),
   },
   {
      label: "a storage= #@ persist source through one join",
      files: {
         "m.malloy": `${ONE_LEVEL}
#@ persist storage="lake"
source: p is orders -> {
  ${ONE_LEVEL_AGGREGATES}
}
`,
      },
      downstream: /^p$/,
      queries: oneLevelQueries("p"),
   },
   {
      label: "a storage= persisted view through a path of two joins",
      files: { "m.malloy": TWO_LEVEL },
      downstream: /^s__by_id__view$/,
      queries: [
         `run: s -> by_id -> { select: ${TWO_LEVEL_COLUMNS}; order_by: id }`,
         `run: s -> by_id -> {
  aggregate:
    options_n is option_count.sum()
    extra_total is extra_sum.sum()
    items_n is item_count.sum()
}`,
      ],
   },
   {
      label: "a storage= persisted view over a pair table whose leaf key check failed",
      files: {
         "m.malloy": `${ONE_LEVEL}
source: s is orders extend {
  #@ persist storage="lake"
  view: by_id is {
    ${ONE_LEVEL_AGGREGATES}
  }
}
`,
      },
      downstream: /^s__by_id__view$/,
      queries: oneLevelQueries("s -> by_id").slice(0, 1),
      duplicateLeaf: true,
      expect: {
         code: "schema_incompatible",
         failedAtRun:
            /upstream 'orders''s pair table: the leaf key check of its inlined join_many.*found the key 'items\.item_id' held more than once or NULL/,
      },
   },
   {
      label: "a storage= persisted view over a gated pair table",
      files: {
         "m.malloy": `##! experimental { persistence givens }
given: IDS :: number[]

source: items is warehouse.table('public.sp_items') extend {
  primary_key: item_id
}

#(access_filter) id in $IDS
#(materialize) storage="lake" inline=["items"]
source: orders is warehouse.table('public.sp_orders') extend {
  primary_key: id
  join_many: items is items on items.order_id = id
  measure: total is amount.sum()
  measure: item_count is items.count()
  measure: price_sum is items.price.sum()
}

source: s is orders extend {
  #@ persist storage="lake"
  view: by_id is {
    ${ONE_LEVEL_AGGREGATES}
  }
}
`,
      },
      downstream: /^s__by_id__view$/,
      queries: oneLevelQueries("s -> by_id").slice(0, 1),
      givens: [{ IDS: [1, 2, 3, 4] }, { IDS: [3, 4] }],
      // A frozen table is never built over a gate it reaches.
      expect: {
         reason: "access_filter",
         refusedAtPlan: /s__by_id__view|by_id/,
      },
   },
];

interface Entry {
   sourceName?: string;
   sourceEntityId: string;
   physicalTableName: string;
   storageDestinationName?: string;
   upstreamReuse?: string;
   builtAt?: string;
   error?: string;
   builtFrom?: {
      sourceEntityId: string;
      physicalTableName: string;
      builtAt?: string;
   }[];
   contract?: { keys?: Record<string, unknown> };
}

const entriesOf = (m: Materialization): Entry[] =>
   Object.values(
      (m.manifest as { entries?: Record<string, Entry> } | null)?.entries ?? {},
   );

const failuresOf = (
   m: Materialization,
): { sourceName?: string; code?: string; reason?: string }[] =>
   Object.values(
      (
         m.manifest as {
            failures?: Record<
               string,
               { sourceName?: string; code?: string; reason?: string }
            >;
         } | null
      )?.failures ?? {},
   );

/** Each value a number reads as, so `"3.75"` and `3.75` compare equal. */
const asNumbers = (rows: unknown): unknown =>
   (rows as Record<string, unknown>[]).map((r) =>
      Object.fromEntries(
         Object.entries(r).map(([k, v]) => [
            k,
            v === null || v === undefined || Number.isNaN(Number(v))
               ? v
               : Number(v),
         ]),
      ),
   );

/** A Postgres warehouse and a DuckLake destination catalogued on the same server. */
async function connections(root: string) {
   const token = `${process.pid}_${Date.now()}`;
   const dbs = [`sp_wh_${token}`, `sp_lake_${token}`];
   const admin = new PostgresConnection({
      name: "admin",
      connectionString: POSTGRES_URL!,
   });
   for (const db of dbs) await admin.runSQL(`CREATE DATABASE ${db}`);
   const parsed = new URL(POSTGRES_URL!);
   const pg = {
      host: parsed.hostname,
      port: Number(parsed.port || 5432),
      userName: decodeURIComponent(parsed.username),
      password: decodeURIComponent(parsed.password),
   };
   const bucket = path.join(root, "bucket_lake");
   fs.mkdirSync(bucket);
   return {
      warehouse: {
         name: "warehouse",
         type: "postgres",
         postgresConnection: { ...pg, databaseName: dbs[0] },
      },
      destinations: [
         {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: { postgresConnection: { ...pg, databaseName: dbs[1] } },
               storage: { bucketUrl: bucket },
            },
         },
      ],
      drop: async () => {
         for (const db of dbs) {
            await admin
               .runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin.close().catch(() => undefined);
      },
   };
}

for (const mechanism of POSTGRES_URL ? MECHANISMS : []) {
   describe(`${mechanism.label} (Postgres, DuckLake)`, () => {
      let restore: () => void;
      let root: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;
      let drop: () => Promise<void> = async () => {};
      let first: Materialization;
      let second: Materialization;
      const givens = mechanism.givens ?? [undefined];
      const live: unknown[] = [];
      const served: { rows: unknown; kind?: string }[] = [];

      const ask = async (
         query: string,
         given: Record<string, unknown> | undefined,
      ) => {
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         const result = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query, ...(given ? { givens: given } : {}) } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         return {
            rows: JSON.parse(JSON.stringify(result.compactResult)) as unknown,
            kind: result.path?.servedBy?.kind,
         };
      };
      const build = async (opts: object): Promise<Materialization> => {
         const created = await service.createMaterialization(ENV, PKG, opts);
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         const deadline = Date.now() + 120_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
               while (running.has(created.id)) {
                  await new Promise((r) => setTimeout(r, 10));
               }
               return (await repo.getMaterializationById(created.id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((r) => setTimeout(r, 20));
         }
      };
      const askAll = async () => {
         const out: { rows: unknown; kind?: string }[] = [];
         for (const query of mechanism.queries) {
            for (const given of givens) out.push(await ask(query, given));
         }
         return out;
      };

      beforeAll(async () => {
         restore = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         let envPath: string;
         ({ root, envPath, db, repo } = await openTempStorage("sp-", {
            id: "env-1",
            name: ENV,
         }));
         writePackageFiles(path.join(envPath, PKG), mechanism.files, {
            manifest: { name: PKG, description: "fixture" },
         });
         const made = await connections(root);
         drop = made.drop;
         env = await Environment.create(
            ENV,
            envPath,
            [made.warehouse as never],
            made.destinations as never[],
         );
         const warehouse = await env.getMalloyConnection("warehouse");
         const raw = RAW(mechanism.duplicateLeaf === true);
         for (const [name, sql] of Object.entries(raw)) {
            await warehouse.runSQL(`CREATE TABLE public.${name} AS ${sql}`);
         }
         await env.addPackage(PKG);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         live.push(...(await askAll()).map((a) => a.rows));
         first = await build({ sourceNames: ["orders"] });
         // Out of band: a downstream that recomputed from raw would hold no
         // rows. A refused one answers live, from them.
         if (!mechanism.expect) {
            for (const name of Object.keys(raw)) {
               await warehouse.runSQL(`DELETE FROM public.${name}`);
            }
         }
         second = await build({});
         served.push(...(await askAll()));
      }, 300_000);
      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         await drop();
         if (root) fs.rmSync(root, { recursive: true, force: true });
         restore?.();
      });

      const downstreamEntries = (m: Materialization) =>
         entriesOf(m).filter((e) =>
            mechanism.downstream.test(e.sourceName ?? ""),
         );
      const refusal = async () => {
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         return Object.values(pkg.getBuildPlan()?.refusedSources ?? {}).find(
            (r) => mechanism.downstream.test(r.name),
         );
      };

      it("builds the pair table alone first, in the destination", () => {
         expect([first.status, first.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const pair = entriesOf(first).filter((e) => e.sourceName === "orders");
         expect(pair).toHaveLength(1);
         expect(pair[0].storageDestinationName).toBe("lake");
      });

      it("answers every query live before the build, with rows", () => {
         for (const rows of live) {
            expect((rows as unknown[]).length).toBeGreaterThan(0);
         }
      });

      const outcome = mechanism.expect;
      if (outcome === undefined) {
         it("is planned: no refusal names it", async () => {
            expect(await refusal()).toBeUndefined();
         });

         it("builds the downstream into the destination over the pair table, named in builtFrom", () => {
            expect([second.status, second.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            expect(failuresOf(second)).toEqual([]);
            const upstream = entriesOf(first).find(
               (e) => e.sourceName === "orders",
            )!;
            const downstream = downstreamEntries(second);
            expect(downstream).toHaveLength(1);
            expect(downstream[0].storageDestinationName).toBe("lake");
            expect(downstream[0].upstreamReuse).toBe("reused");
            expect(
               (downstream[0].builtFrom ?? []).map((b) => [
                  b.sourceEntityId,
                  b.physicalTableName,
                  b.builtAt,
               ]),
            ).toEqual([
               [
                  upstream.sourceEntityId,
                  upstream.physicalTableName,
                  upstream.builtAt,
               ],
            ]);
         });

         it("serves every query from its own table, equal to live before the raw rows went", () => {
            served.forEach((answer, i) => {
               expect(answer.kind).not.toBe("live");
               expect(asNumbers(answer.rows)).toEqual(asNumbers(live[i]));
            });
         });
      } else if ("failedAtRun" in outcome) {
         it("records the pair table's leaf key check as failed", () => {
            const pair = entriesOf(first).find(
               (e) => e.sourceName === "orders",
            );
            const keys = pair?.contract?.keys ?? {};
            expect(Object.values(keys)).toContainEqual({
               unique: false,
               level: "leaf",
            });
         });

         it("refuses the downstream at run, naming the upstream and the check, and never builds it from raw", () => {
            // No table: the run records the failure alone.
            expect(downstreamEntries(second)).toEqual([]);
            const failures = failuresOf(second).filter((x) =>
               mechanism.downstream.test(x.sourceName ?? ""),
            );
            expect(failures).toHaveLength(1);
            expect(failures[0].code).toBe(outcome.code);
            expect(failures[0].reason).toMatch(outcome.failedAtRun);
         });

         it("answers its queries live, equal to live", () => {
            served.forEach((answer, i) => {
               expect(answer.kind).toBe("live");
               expect(asNumbers(answer.rows)).toEqual(asNumbers(live[i]));
            });
         });
      } else {
         it("refuses the downstream at plan, naming why, and never builds it", async () => {
            const why = await refusal();
            expect(why?.reason).toBe(outcome.reason);
            expect(why?.message).toMatch(outcome.refusedAtPlan);
            expect(downstreamEntries(second)).toEqual([]);
            expect(
               failuresOf(second).filter((f) =>
                  mechanism.downstream.test(f.sourceName ?? ""),
               ),
            ).toEqual([]);
         });

         it("answers each caller's query equal to live", () => {
            served.forEach((answer, i) => {
               expect(answer.kind).toBe("live");
               expect(asNumbers(answer.rows)).toEqual(asNumbers(live[i]));
            });
         });
      }
   });
}
