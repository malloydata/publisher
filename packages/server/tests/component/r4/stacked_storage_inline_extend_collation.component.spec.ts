// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `storage=` downstream over an inline `extend` of a stored base, judged
 * as the same downstream over that extend declared as a named base. Its
 * build runs in the DuckLake destination, which compares strings
 * byte-exact, so each string it groups, compares or orders is followed
 * through the fields the extend declares to the base's columns and judged
 * by how Postgres compares that column live:
 *
 * - under the database's `en_US` default (deterministic) a grouping builds
 *   and an ordering is refused;
 * - under `C` both build;
 * - under a case-insensitive ICU collation (nondeterministic) a grouping or
 *   an equality filter is refused, since live merges 'apple' and 'Apple';
 * - a read that cannot be traced is refused at plan, naming its remedy: raw
 *   SQL is never carried by a build over a stored table, and a string read
 *   through a join to a source nothing stores needs a stored source joined.
 *
 * A collation refusal comes at build, against the contract `a`'s table
 * records, in the same words for both forms. Every answer over a
 * downstream, built or refused, equals live.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
 * drop databases on.
 */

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
import { unrecordedAudit } from "../../../src/service/access_record";
import { Environment } from "../../../src/service/environment";
import { parsePackageName } from "../../../src/service/identity";
import type { MaterializationService } from "../../../src/service/materialization/run/materialization_service";
import {
   INLINE_RAW_SQL,
   inlineUnstoredJoin,
} from "../../../src/service/materialization/reads/chain_string_reads";
import { QueryPrivileges } from "../../../src/service/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../src/test_helpers/temp_storage";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

setDefaultTimeout(600_000);

/** Each value, and each case-insensitive group, has its own count. */
const VALUES: [string, number][] = [
   ["apple", 3],
   ["Apple", 1],
   ["banana", 2],
   ["Banana", 4],
   ["cherry", 5],
];

function seed(): string[] {
   let id = 0;
   const rows = VALUES.flatMap(([v, n]) =>
      Array.from({ length: n }, () => `(${++id}, '${v}')`),
   );
   return [
      `CREATE COLLATION ci_l2 (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
      `CREATE TABLE raw_items (id int, v text)`,
      `INSERT INTO raw_items VALUES ${rows.join(", ")}`,
      `CREATE TABLE items (id int, cat text, ci text COLLATE ci_l2, cc text COLLATE "C")`,
      `INSERT INTO items SELECT id, v, v, v FROM raw_items`,
      `CREATE TABLE tags (id int, tag text COLLATE "C")`,
      `INSERT INTO tags SELECT id, 't' || (id % 2) FROM raw_items`,
   ];
}

/**
 * `a` is the stored base, over the warehouse's table. Each downstream
 * comes in two forms: `<shape>_named` over a named extend of `a`, and
 * `<shape>_inline` over the same extend written inline. `cat` is under the
 * database's `en_US` default, `ci` a case-insensitive ICU collation, `cc`
 * under `C`. Each extend's field reads its column through `a`'s own
 * dimension, so the read is followed through two expressions.
 */
const MODEL = `##! experimental { persistence sql_functions }
#@ persist storage="lake" name="a"
source: a is pg.table('public.items') -> { select: id, cat, ci, cc } extend {
  dimension:
    cat_t is trim(cat)
    ci_t is trim(ci)
    cc_t is trim(cc)
}

source: tags is pg.table('public.tags')

source: a_cat is a extend { dimension: r is concat(cat_t, '') }
source: a_ci is a extend { dimension: r is concat(ci_t, '') }
source: a_cc is a extend { dimension: r is concat(cc_t, '') }

// A deterministic column, grouped: builds.
#@ persist storage="lake" name="cat_group_named"
source: cat_group_named is a_cat -> { group_by: r; aggregate: n is count() }
#@ persist storage="lake" name="cat_group_inline"
source: cat_group_inline is a extend { dimension: r is concat(cat_t, '') } -> {
  group_by: r; aggregate: n is count()
}

// The en_US default, ordered: refused (en_US does not order as bytes do).
#@ persist storage="lake" name="cat_top_named"
source: cat_top_named is a_cat -> {
  group_by: r; aggregate: n is count(); order_by: r; limit: 2
}
#@ persist storage="lake" name="cat_top_inline"
source: cat_top_inline is a extend { dimension: r is concat(cat_t, '') } -> {
  group_by: r; aggregate: n is count(); order_by: r; limit: 2
}

// A nondeterministic (case-insensitive) column, grouped: refused.
#@ persist storage="lake" name="ci_group_named"
source: ci_group_named is a_ci -> { group_by: r; aggregate: n is count() }
#@ persist storage="lake" name="ci_group_inline"
source: ci_group_inline is a extend { dimension: r is concat(ci_t, '') } -> {
  group_by: r; aggregate: n is count()
}

// A nondeterministic column, filtered by the extend's own where: refused.
#@ persist storage="lake" name="ci_where_inline"
source: ci_where_inline is a extend { where: ci = 'apple' } -> {
  aggregate: n is count()
}
source: a_ci_apple is a extend { where: ci = 'apple' }
#@ persist storage="lake" name="ci_where_named"
source: ci_where_named is a_ci_apple -> { aggregate: n is count() }

// A binary column, ordered: builds.
#@ persist storage="lake" name="cc_top_named"
source: cc_top_named is a_cc -> {
  group_by: r; aggregate: n is count(); order_by: r; limit: 2
}
#@ persist storage="lake" name="cc_top_inline"
source: cc_top_inline is a extend { dimension: r is concat(cc_t, '') } -> {
  group_by: r; aggregate: n is count(); order_by: r; limit: 2
}

// Reads that cannot be traced, over the binary column: refused all the same.
#@ persist storage="lake" name="cc_sql_inline"
source: cc_sql_inline is a extend { dimension: r is sql_string("lower(\${cc})") } -> {
  group_by: r; aggregate: n is count()
}
#@ persist storage="lake" name="cc_join_inline"
source: cc_join_inline is a extend { join_one: t is tags on id = t.id } -> {
  group_by: tag is t.tag; aggregate: n is count()
}

// The case-insensitive column's value under the binary column's name: a
// dimension that shadows it, inline and named, and a stage output's name.
// Each reads ci, so it is refused, as the column it reads is.
#@ persist storage="lake" name="shadow_inline"
source: shadow_inline is a extend { except: cc; dimension: cc is ci_t } -> {
  group_by: cc; aggregate: n is count()
}
source: a_shadow is a extend { except: cc; dimension: cc is ci_t }
#@ persist storage="lake" name="shadow_named"
source: shadow_named is a_shadow -> { group_by: cc; aggregate: n is count() }
#@ persist storage="lake" name="output_alias"
source: output_alias is a -> { group_by: cc is ci; aggregate: n is count() }
`;

/** Each downstream's build: stacked on `a`'s table, or refused. */
const BUILT: Record<string, "reused" | "refused"> = {
   cat_group_named: "reused",
   cat_group_inline: "reused",
   cat_top_named: "refused",
   cat_top_inline: "refused",
   ci_group_named: "refused",
   ci_group_inline: "refused",
   ci_where_inline: "refused",
   ci_where_named: "refused",
   cc_top_named: "reused",
   cc_top_inline: "reused",
   cc_sql_inline: "refused",
   cc_join_inline: "refused",
   shadow_inline: "refused",
   shadow_named: "refused",
   output_alias: "refused",
};

/** Pairs judged alike: the inline form, and its named-base twin. */
const TWINS: [string, string][] = [
   ["cat_group_inline", "cat_group_named"],
   ["cat_top_inline", "cat_top_named"],
   ["ci_group_inline", "ci_group_named"],
   ["ci_where_inline", "ci_where_named"],
   ["cc_top_inline", "cc_top_named"],
   ["shadow_inline", "shadow_named"],
];

interface Answer {
   rows: unknown;
   servedBy: string;
}

type Outcome = { answer: Answer } | { error: string };

const queryOf = (source: string) =>
   source.includes("_where_")
      ? `run: ${source} -> { aggregate: t is sum(n) }`
      : `run: ${source} -> { group_by: n; aggregate: g is count(); order_by: n }`;

describe.skipIf(!POSTGRES_URL)(
   "a storage= downstream over an inline extend of a stored base is judged as over a named base",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const warehouse = `inline_coll_wh_${token}`;
      const catalog = `inline_coll_lake_${token}`;
      let admin: PostgresConnection;
      let root: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment | undefined;
      let service: MaterializationService;
      let restore = () => {};
      let run: Materialization | undefined;
      let warnings: { subject?: string; message?: string }[] = [];
      const live = new Map<string, Outcome>();
      const served = new Map<string, Outcome>();

      async function ask(source: string): Promise<Outcome> {
         const pkg = await env!.getPackage(parsePackageName(PKG), false);
         try {
            const result = await pkg
               .getModel("m.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  { query: queryOf(source) } as never,
                  QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
               );
            return {
               answer: {
                  rows: result.compactResult,
                  servedBy: result.path?.servedBy?.kind ?? "live",
               },
            };
         } catch (error) {
            return {
               error: error instanceof Error ? error.message : String(error),
            };
         }
      }

      async function build(): Promise<Materialization> {
         const created = await service.createMaterialization(ENV, PKG, {});
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         const deadline = Date.now() + 300_000;
         for (;;) {
            const m = await repo.getMaterializationById(created.id);
            if (
               m &&
               ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
            ) {
               while (running.has(created.id)) {
                  await new Promise((resolve) => setTimeout(resolve, 10));
               }
               return (await repo.getMaterializationById(created.id)) ?? m;
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 50));
         }
      }

      /** Each downstream's table in the last run, by source name. */
      function entries(): Record<string, Record<string, unknown>> {
         const manifest = run?.manifest as {
            entries?: Record<string, Record<string, unknown>>;
         };
         const out: Record<string, Record<string, unknown>> = {};
         for (const e of Object.values(manifest?.entries ?? {})) {
            out[String(e.sourceName)] = e;
         }
         return out;
      }

      /**
       * Why `source` is not built, with its own name taken out: refused at
       * plan (its package warning), or at build, against its upstream's
       * recorded contract (its run entry's error).
       */
      function refusal(source: string): string | undefined {
         const why =
            warnings.find((w) => w.subject === source)?.message ??
            (entries()[source]?.error as string | undefined);
         return why?.replaceAll(source, "<source>");
      }

      beforeAll(async () => {
         restore = installSettings({
            env: {},
         }).restore;
         await freshLoadPool();
         ({ root, db, repo } = await openTempStorage("inline-coll-", {
            id: ENV_ID,
            name: ENV,
         }));
         admin = new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL!,
         });
         await admin.runSQL(
            `CREATE DATABASE ${warehouse} LOCALE 'en_US.utf8' ENCODING 'UTF8' TEMPLATE template0`,
         );
         await admin.runSQL(`CREATE DATABASE ${catalog}`);
         const parsed = new URL(POSTGRES_URL!);
         const pg = {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
         };
         const seeder = new PostgresConnection({
            name: "seed",
            connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouse}`,
         });
         for (const sql of seed()) await seeder.runSQL(sql);
         await seeder.close();

         const envPath = path.join(root, "env");
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": MODEL },
            {
               manifest: {
                  name: PKG,
                  description: "inline extend collation",
               },
            },
         );
         const bucket = path.join(root, "bucket");
         fs.mkdirSync(bucket);
         env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: "pg",
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouse },
               } as never,
            ],
            [
               {
                  name: "lake",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: { ...pg, databaseName: catalog },
                     },
                     storage: { bucketUrl: bucket },
                  },
               } as never,
            ],
         );
         await env.addPackage(PKG);
         service = serviceOverEnvironment(
            () => repo,
            () => env!,
         );
         for (const s of Object.keys(BUILT)) live.set(s, await ask(s));
         run = await build();
         for (const s of Object.keys(BUILT)) served.set(s, await ask(s));
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         warnings = pkg.annotationFindingWarnings();
      });

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         if (db) await disposeTempStorage({ db, root });
         for (const name of [warehouse, catalog]) {
            await admin
               ?.runSQL(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin?.close().catch(() => undefined);
         restore();
         await freshLoadPool();
      });

      it("builds each downstream whose strings compare as live, and refuses the rest", () => {
         expect([run?.status, run?.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const got = entries();
         const built: Record<string, string> = {};
         for (const name of Object.keys(BUILT)) {
            const entry = got[name];
            built[name] =
               entry === undefined || entry.error
                  ? "refused"
                  : entry.upstreamReuse === "reused"
                    ? "reused"
                    : `built from the warehouse (${String(entry.upstreamReuse)})`;
         }
         expect(built).toEqual(BUILT);
      });

      it("refuses an inline extend for the reason it refuses its named-base twin", () => {
         for (const [inline, named] of TWINS) {
            expect([inline, refusal(inline)]).toEqual([inline, refusal(named)]);
         }
         // The en_US ordering, and the case-insensitive key grouped or
         // filtered, each followed through the extend to its column.
         expect(refusal("cat_top_inline")).toContain(
            "it orders 'r', which the table of its upstream 'a' records as compared by equality only",
         );
         expect(refusal("ci_group_inline")).toContain(
            "it groups or compares 'r', which the table of its upstream 'a' records as compared unlike byte order",
         );
         expect(refusal("ci_where_inline")).toContain(
            "it groups or compares 'ci', which the table of its upstream 'a' records as compared unlike byte order",
         );
         expect(refusal("cat_group_inline")).toBeUndefined();
         expect(refusal("cc_top_inline")).toBeUndefined();
         // A value named like another stored column is judged by the
         // column it reads.
         for (const source of ["shadow_inline", "output_alias"]) {
            expect([source, refusal(source)]).toEqual([
               source,
               expect.stringContaining(
                  "it groups or compares 'cc', which the table of its upstream 'a' records as compared unlike byte order",
               ),
            ]);
         }
      });

      it("refuses an inline extend whose reads cannot be traced, naming the remedy for each", () => {
         // Raw SQL: no build carries it, named base or not.
         expect(refusal("cc_sql_inline")).toContain(INLINE_RAW_SQL);
         // A string read through a join to an unstored source.
         expect(refusal("cc_join_inline")).toContain(inlineUnstoredJoin("tag"));
      });

      for (const source of Object.keys(BUILT)) {
         it(`${source}: equal to live`, () => {
            const l = live.get(source)!;
            const got = served.get(source)!;
            if ("error" in l) throw new Error(`live failed: ${l.error}`);
            if ("error" in got) throw new Error(`served failed: ${got.error}`);
            expect(l.answer.servedBy).toBe("live");
            expect(JSON.stringify(got.answer.rows)).toBe(
               JSON.stringify(l.answer.rows),
            );
            expect(got.answer.servedBy).toBe(
               BUILT[source] === "refused" ? "live" : "materialized",
            );
         });
      }
   },
);
