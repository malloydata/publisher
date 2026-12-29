// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { Environment } from "../../environment/environment";
import { parsePackageName, VersionRef } from "../../core/identity";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";
import { runStoreBindingResolverFor } from "./run_history";
import { MaterializationService } from "./materialization_service";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { heldModel } from "../../../test_helpers/spec_environment";

/**
 * Database `#(materialize)` through real builds and the real router (phase 3
 * pull request 6): a source with no `storage=` is built into its own warehouse
 * (a DuckDB, and a real Postgres when `PUBLISHER_TEST_POSTGRES_URL` names one,
 * each the environment's `warehouse`), its table bound from the
 * database manifest, and the served copy answers from it on that connection,
 * equal to live: a full build, and on Postgres (where incremental refresh is
 * supported) an incremental refresh that appends a delta, and an incremental
 * rolling window, whose window the served copy applies again at read.
 */

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";

/** A warehouse the spec runs on: DuckDB always, Postgres when one is given. */
interface Tier {
   label: string;
   config: Record<string, unknown>;
   /** Where the spec's tables live: the seed and every built table. */
   schema?: string;
   /** Whether the tier runs the Postgres-only SQL of the big-number delta. */
   postgres: boolean;
}

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SCHEMA = "database_served_spec";

const TIERS: Tier[] = [
   {
      label: "DuckDB",
      config: {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 1" },
      },
      postgres: false,
   },
   ...(POSTGRES_URL
      ? [
           {
              label: "Postgres",
              config: {
                 name: "warehouse",
                 type: "postgres",
                 postgresConnection: { connectionString: POSTGRES_URL },
              },
              schema: SCHEMA,
              postgres: true,
           },
        ]
      : []),
];

/** A model of the test's own, in place of {@link modelFor}'s. */
let modelOverride: ((q: (name: string) => string) => string) | undefined;

function modelFor(tier: Tier): string {
   const q = (name: string) => (tier.schema ? `${tier.schema}.${name}` : name);
   const incremental = `
#(materialize) name="${q("ev_inc")}" refresh="incremental" watermark="d"
source: ev_inc is ev extend {
  measure: total is amt.sum(), n is count()
}

#(materialize) name="${q("ev_recent")}" refresh="incremental" watermark="d"
source: ev_recent is ev extend {
  where: d >= now - 30 days
  measure: total is amt.sum(), n is count()
}
`;
   return `source: ev is warehouse.table('${q("ev")}') extend {
  dimension: tier is pick 'high' when amt > 10 else 'low'
}

#(materialize) name="${q("ev_all")}"
source: ev_all is ev extend {
  dimension: big is amt > 10
  measure: total is amt.sum(), n is count()
}
${incremental}`;
}

async function settledRun(
   repository: Pick<ResourceRepository, "getMaterializationById">,
   service: MaterializationService,
   id: string,
): Promise<Materialization> {
   const deadline = Date.now() + 60_000;
   for (;;) {
      const m = await repository.getMaterializationById(id);
      if (
         m &&
         (m.status === "MANIFEST_FILE_READY" ||
            m.status === "FAILED" ||
            m.status === "CANCELLED")
      ) {
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         while (running.has(id)) {
            if (Date.now() > deadline) throw new Error(`run ${id} never ended`);
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await repository.getMaterializationById(id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error(`run ${id} never settled`);
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

type Row = Record<string, unknown>;

function sortRows(rows: Row[]): string {
   return JSON.stringify(
      rows
         .map((r) =>
            Object.fromEntries(
               Object.entries(r).map(([k, v]) => [
                  k,
                  typeof v === "bigint" ? Number(v) : v,
               ]),
            ),
         )
         .map((r) => JSON.stringify(r))
         .sort(),
   );
}

let restoreSettings: () => void;

for (const tier of TIERS)
   describe(`database #(materialize) through real builds, served by the served copy (${tier.label})`, () => {
      let root: string;
      let envPath: string;
      let sourcesPath: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;

      async function publish(version: string) {
         const location = path.join(sourcesPath, `${PKG}-${version}`);
         writePackageFiles(
            location,
            {
               "model.malloy": modelOverride
                  ? modelOverride((name) =>
                       tier.schema ? `${tier.schema}.${name}` : name,
                    )
                  : modelFor(tier),
            },
            {
               manifest: {
                  name: PKG,
                  version,
                  materialization: { scope: "package" },
               },
            },
         );
         return env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            { sourceLocation: location, promotion: "on-publish" },
         );
      }

      async function build(forceRefresh = false): Promise<Materialization> {
         const created = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
            ...(forceRefresh ? { forceRefresh } : {}),
         });
         return settledRun(repo, service, created.id);
      }

      async function sql(text: string): Promise<Row[]> {
         const connection = await env.getMalloyConnection("warehouse");
         return (await connection.runSQL(text)).rows as Row[];
      }

      /** A row count, read back on either warehouse (Postgres's runSQL reads a `row` column). */
      async function countOf(from: string): Promise<number> {
         const select = `SELECT count(*) AS c FROM ${from}`;
         const rows = await sql(
            tier.schema
               ? `SELECT row_to_json(t) AS row FROM (${select}) t`
               : select,
         );
         return Number(rows[0].c);
      }

      async function pkg(): Promise<Package> {
         return env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         });
      }

      /** One query served (the switch on) and live (off), on the same package. */
      async function both(query: string) {
         const model = await heldModel(await pkg(), "model.malloy");
         if (!model) throw new Error("model.malloy did not load");
         const runQuery = () =>
            model.runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         const served = await runQuery();
         // Live: the same model serving no binding, so no candidate reads
         // a table (the live compile reads none).
         model.setServeBindings([]);
         let live: Awaited<ReturnType<typeof runQuery>>;
         try {
            live = await runQuery();
         } finally {
            // Back to the package's own snapshot.
            (
               model as unknown as { bindingsOverride: undefined }
            ).bindingsOverride = undefined;
         }
         return { served, live };
      }

      beforeEach(async () => {
         restoreSettings = installSettings({
            env: {
               PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            },
         }).restore;
         await __setPackageLoadPoolForTests(null);
         ({ root, envPath, db, repo } = await openTempStorage(
            "database-served-",
            {
               id: ENV_ID,
               name: ENV,
            },
         ));
         sourcesPath = path.join(root, "sources");
         env = await Environment.create(ENV, envPath, [tier.config as never]);
         env.bindVersions(repo, ENV_ID, {
            downloaderFor: (_packageName, location) => async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
         });
         env.setRunStoreBindingResolver(
            runStoreBindingResolverFor(repo, ENV_ID),
         );
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         if (tier.schema) {
            await sql(`DROP SCHEMA IF EXISTS ${tier.schema} CASCADE`);
            await sql(`CREATE SCHEMA ${tier.schema}`);
         }
         // Rows up to two days ago, in the 30-day window and out of it.
         await sql(`CREATE TABLE ${table("ev")} AS SELECT * FROM (VALUES
         (1, 'east', 10.5, CAST(current_date - INTERVAL '40 days' AS TIMESTAMP)),
         (2, 'east', 20.0, CAST(current_date - INTERVAL '10 days' AS TIMESTAMP)),
         (3, 'west', 5.5, CAST(current_date - INTERVAL '5 days' AS TIMESTAMP)),
         (4, 'west', 11.0, CAST(current_date - INTERVAL '2 days' AS TIMESTAMP))
       ) AS t(id, region, amt, d)`);
      });

      const table = (name: string) =>
         tier.schema ? `${tier.schema}.${name}` : name;

      afterEach(async () => {
         if (tier.schema) {
            await sql(`DROP SCHEMA IF EXISTS ${tier.schema} CASCADE`).catch(
               () => undefined,
            );
         }
         await env.closeAllConnections().catch(() => undefined);
         await disposeTempStorage({ db, root });
         modelOverride = undefined;
         restoreSettings();
         await __setPackageLoadPoolForTests(null);
      });

      const QUERIES = {
         ev_all:
            "run: ev_all -> { group_by: region, big, tier; aggregate: total, n }",
         ev_inc: "run: ev_inc -> { group_by: region; aggregate: total, n }",
         ev_recent:
            "run: ev_recent -> { group_by: region; aggregate: total, n }",
      } as const;
      const built: (keyof typeof QUERIES)[] = ["ev_all", "ev_inc", "ev_recent"];

      async function expectServedEqualsLive(
         source: keyof typeof QUERIES,
      ): Promise<void> {
         const { served, live } = await both(QUERIES[source]);
         expect(sortRows(served.compactResult as unknown as Row[])).toBe(
            sortRows(live.compactResult as unknown as Row[]),
         );
         // Live read the warehouse's own table; served, the source's database
         // table through the served copy.
         expect(live.path?.servedBy.kind ?? "live").toBe("live");
         const address = Object.values(
            (await pkg()).getBuildPlan()!.sources,
         ).find((s) => s.name === source)!.sourceEntityId;
         expect(served.path?.servedBy).toMatchObject({
            kind: "materialized",
            tableId: address,
            tier: "database",
            via: "served_copy",
         });
         // The source's own warehouse: a database hit, not a storage one.
         expect(served.servedFrom).toBe("database");
      }

      it(
         "builds each database source into its warehouse and answers it from there, equal to live",
         async () => {
            await publish("1.0.0");
            const run = await build();
            expect(run.status).toBe("MANIFEST_FILE_READY");
            const plan = (await pkg()).getBuildPlan()!;
            expect(
               Object.values(plan.sources)
                  .map((s) => [s.name, s.annotationFields?.storage])
                  .sort(),
            ).toEqual(built.map((name) => [name, undefined]));
            expect(
               (await pkg())
                  .materialization()
                  .serveVerdicts()
                  .map((v) => v.verdict),
            ).toEqual(built.map(() => "serves"));
            for (const source of built) await expectServedEqualsLive(source);
            // A query that reads no stored table, but names a result column
            // as the table is named, is not answered from that table.
            const { served } = await both(
               "run: ev -> { group_by: region; aggregate: ev_all is count() }",
            );
            expect(served.path?.servedBy.kind ?? "live").toBe("live");
         },
         { timeout: 60_000 },
      );

      it(
         "never builds over a table at name= that no run of the package wrote, and rebuilds its own",
         async () => {
            // An author's table in the warehouse the source reads, at the
            // name= one source asks for: the build swap would drop it.
            await sql(
               `CREATE TABLE ${table("customers")} AS SELECT 1 AS cid, 'alice' AS cname`,
            );
            modelOverride = (q) => `source: ev is warehouse.table('${q("ev")}')

#(materialize) name="${q("customers")}"
source: ev_taken is ev extend { measure: n is count() }

#(materialize) name="${q("ev_own")}"
source: ev_own is ev extend {
  where: region = 'east'
  measure: n is count()
}
`;
            await publish("1.0.0");
            const first = await build();
            // The run commits the source that built; the other fails alone.
            const failures = Object.values(
               (first.manifest as { failures?: Record<string, unknown> })
                  ?.failures ?? {},
            ) as { sourceName?: string; reason?: string; code?: string }[];
            expect(failures.map((f) => f.sourceName)).toEqual(["ev_taken"]);
            // Refused by the ownership check (table_ownership.ts), which
            // runs before the database name= preflight.
            expect(failures[0].reason).toContain("table_owned_elsewhere");
            // The code as a field, so a client never parses the prose.
            expect(failures[0].code).toBe("table_owned_elsewhere");
            expect(failures[0].reason).toContain(
               "a table with no Publisher mark",
            );
            // The author's table is untouched, and the other source built.
            expect(
               await countOf(
                  `${table("customers")} WHERE cid = 1 AND cname = 'alice'`,
               ),
            ).toBe(1);
            expect(await countOf(table("ev_own"))).toBe(2);
            // A table this package's own run wrote at its name= is rebuilt.
            await sql(`INSERT INTO ${table("ev")} VALUES
            (9, 'east', 1.0, CAST(current_date AS TIMESTAMP))`);
            await build(true);
            expect(await countOf(table("ev_own"))).toBe(3);
         },
         { timeout: 60_000 },
      );

      it(
         "refreshes an incremental database source and an incremental rolling window with a delta, each still equal to live",
         async () => {
            await publish("1.0.0");
            const first = await build();
            expect(first.status).toBe("MANIFEST_FILE_READY");
            // New rows just above the boundary the first build covered
            // through (on the build's own clock, which need not be the
            // database's): the next delta's range starts there.
            const covered = (
               Object.values(
                  (first.manifest as { entries?: Record<string, unknown> })
                     ?.entries ?? {},
               ) as {
                  sourceName?: string;
                  ledger?: { coveredThrough?: string };
               }[]
            ).find((e) => e.sourceName === "ev_inc")?.ledger?.coveredThrough;
            expect(covered).toBeDefined();
            const at = `TIMESTAMP '${covered!.replace("T", " ")}' + INTERVAL '1 second'`;
            await sql(`INSERT INTO ${table("ev")} VALUES
            (5, 'east', 7.0, ${at}),
            (6, 'west', 3.0, ${at})`);
            // The second build's clock passes them.
            await new Promise((resolve) => setTimeout(resolve, 2100));
            const second = await build();
            expect([second.status, second.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            const entries = Object.values(
               (second.manifest as { entries?: Record<string, unknown> })
                  ?.entries ?? {},
            ) as { sourceName?: string; refresh?: string }[];
            const refresh = (name: string) =>
               entries.find((e) => e.sourceName === name)?.refresh;
            expect(refresh("ev_inc")).toBe("delta");
            expect(refresh("ev_recent")).toBe("delta");
            for (const source of ["ev_inc", "ev_recent"] as const) {
               await expectServedEqualsLive(source);
            }
            // The served answers include the delta's rows.
            const { served } = await both("run: ev_inc -> { aggregate: n }");
            expect(Number((served.compactResult as Row[])[0].n)).toBe(6);
         },
         { timeout: 60_000 },
      );

      it.skipIf(!tier.postgres)(
         "refreshes a number watermark past 2^53 with a delta, reading a source whose SQL ends in a -- comment",
         async () => {
            // Ids a JS Number cannot hold: 9007199254740993 reads as …992.
            await sql(`CREATE TABLE ${table("big")} AS SELECT * FROM (VALUES
            (9007199254740991::bigint, 'east', 1.0),
            (9007199254740993::bigint, 'west', 2.0)
          ) AS t(id, region, amt)`);
            // The trailing comment swallowed a hand-written closing paren.
            modelOverride = (q) => `source: big is warehouse.sql("""
  SELECT id, region, amt FROM ${q("big")} -- the feed's own note
""")

#(materialize) name="${q("big_inc")}" refresh="incremental" watermark="id"
source: big_inc is big extend {
  measure: total is amt.sum(), n is count()
}
`;
            await publish("1.0.0");
            const first = await build();
            expect(first.status).toBe("MANIFEST_FILE_READY");
            const ledgerOf = (run: Materialization) =>
               (
                  Object.values(
                     (run.manifest as { entries?: Record<string, unknown> })
                        ?.entries ?? {},
                  ) as {
                     sourceName?: string;
                     refresh?: string;
                     ledger?: { coveredThrough?: string };
                  }[]
               ).find((e) => e.sourceName === "big_inc");
            expect(ledgerOf(first)?.ledger?.coveredThrough).toBe(
               "9007199254740993",
            );
            await sql(`INSERT INTO ${table("big")} VALUES
            (9007199254740994::bigint, 'east', 4.0),
            (9007199254740995::bigint, 'west', 8.0)`);
            const second = await build();
            expect(second.status).toBe("MANIFEST_FILE_READY");
            expect(ledgerOf(second)?.refresh).toBe("delta");
            expect(ledgerOf(second)?.ledger?.coveredThrough).toBe(
               "9007199254740995",
            );
            // The range is past 993 and through 995, read exactly: through
            // a JS Number its end read as …996 and recorded past the rows
            // the table holds.
            const rows = await sql(
               `SELECT row_to_json(t) AS row FROM (SELECT id::text AS id FROM ${table(
                  "big_inc",
               )} ORDER BY id) t`,
            );
            expect(rows.map((r) => r.id)).toEqual([
               "9007199254740991",
               "9007199254740993",
               "9007199254740994",
               "9007199254740995",
            ]);
         },
         { timeout: 60_000 },
      );

      if (!tier.postgres) return;

      describe("a rollup of text, on a table whose spellings its GROUP BY merges", () => {
         /** The query's rows, what answered, and what the path says of the rollup. */
         async function asked(query: string) {
            const { served, live } = await both(query);
            const rows = (r: typeof served) =>
               sortRows(r.compactResult as unknown as Row[]);
            const rollup = served.path?.considered.find(
               (c) => c.kind === "rollup",
            ) as Record<string, unknown> | undefined;
            return {
               rows: rows(served),
               live: rows(live),
               servedFrom: served.servedFrom,
               by: served.path?.servedBy.kind,
               rollup: [
                  rollup?.outcome,
                  rollup?.reason,
                  rollup?.declineCode,
               ].filter((v) => v !== undefined),
            };
         }

         const SKIPPED = [
            "skipped",
            "COMPARISON_SEMANTICS",
            "rollup_merged_spellings",
         ];

         /** `t`: `a` and one other spelling of it (rows 1 and 2), then `b`. */
         async function builtRollups() {
            await sql(`CREATE EXTENSION IF NOT EXISTS citext`);
            await sql(
               `CREATE COLLATION ${table("ci")} (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
            );
            await sql(
               `CREATE DOMAIN ${table("ci_text")} AS text COLLATE ${table("ci")}`,
            );
            await sql(
               `CREATE TABLE ${table("t")} (ci text COLLATE ${table("ci")}, ct citext, bp bpchar, dom ${table("ci_text")}, iv interval, ip inet, x text, c5 character(5), k int, n int)`,
            );
            await sql(
               `INSERT INTO ${table("t")} VALUES ('a', 'a', 'a', 'a', '24 hours', '10.0.0.1', 'a', 'a', 1, 1), ('A', 'A', 'a ', 'A', '1 day', '10.0.0.1', 'A', 'a ', 1, 2), ('b', 'b', 'b', 'b', '2 days', '10.0.0.2', 'b', 'b', 2, 4)`,
            );
            const rollupOn = (column: string) => `
source: t_${column} is t extend {
  #(rollup) grain=["${column}"]
  measure: total is n.sum()
}`;
            // Each measure's text is its own where the grain is: one text is one table.
            modelOverride = (q) => `source: t is warehouse.table('${q("t")}')
${["ci", "ct", "bp", "dom", "iv", "ip", "x", "c5", "k"].map(rollupOn).join("\n")}

source: t_cast is t extend {
  dimension: ct_text is ct::string
  dimension: bp_text is concat(bp, '')
  #(rollup) grain=["ct_text", "bp_text"]
  measure: total is n.sum()
}

source: t_refuse is t extend {
  #(rollup) grain=["ci"] freshness.window="1d" freshness.fallback="refuse"
  measure: total is sum(n + 0)
}

#(materialize)
source: t_base is t extend {
  #(rollup) grain=["ci"]
  measure: total is sum(n * 1)
}
`;
            await publish("1.0.0");
            expect((await build()).status).toBe("MANIFEST_FILE_READY");
         }

         it(
            "is not used, and the path says why",
            async () => {
               await builtRollups();
               const SOURCES = {
                  // A collation that ignores case, `citext`, and unpadded `bpchar`.
                  t_ci: "ascii(ci) = 97",
                  t_ct: "ct::string = 'a'",
                  t_bp: "bp ~ 'a'",
                  // A domain over the collated text, and an interval's units.
                  t_dom: "ascii(dom) = 97",
                  t_iv: "concat(iv, '') = '24:00:00'",
                  // Its table is there and fresh, so `refuse` refuses nothing.
                  t_refuse: "ascii(ci) = 97",
               };
               for (const [source, where] of Object.entries(SOURCES)) {
                  const query = `run: ${source} -> { where: ${where}; aggregate: total }`;
                  const one = sortRows([{ total: 1 }]);
                  expect({ query, ...(await asked(query)) }).toEqual({
                     query,
                     rows: one,
                     live: one,
                     servedFrom: null,
                     by: "live",
                     rollup: SKIPPED,
                  });
               }
               // Over a stored base, whose table holds every row, that answers
               // (the path then names no rollup).
               expect(
                  await asked(
                     "run: t_base -> { where: ascii(ci) = 97; aggregate: total }",
                  ),
               ).toMatchObject({
                  rows: sortRows([{ total: 1 }]),
                  by: "materialized",
                  rollup: [],
               });
            },
            { timeout: 120_000 },
         );

         it(
            "is used where the column's equal values are one spelling",
            async () => {
               await builtRollups();
               for (const [query, rows] of Object.entries({
                  "run: t_x -> { where: ascii(x) = 97; aggregate: total }": [
                     { total: 1 },
                  ],
                  "run: t_c5 -> { group_by: c is concat(c5, '|'); aggregate: total }":
                     [
                        { c: "a    |", total: 3 },
                        { c: "b    |", total: 4 },
                     ],
                  "run: t_cast -> { where: ct_text = 'a'; aggregate: total }": [
                     { total: 1 },
                  ],
                  "run: t_cast -> { where: bp_text = 'a '; aggregate: total }":
                     [{ total: 2 }],
                  "run: t_ip -> { aggregate: total }": [{ total: 7 }],
                  "run: t_k -> { group_by: k; aggregate: total }": [
                     { k: 1, total: 3 },
                     { k: 2, total: 4 },
                  ],
               })) {
                  expect({ query, ...(await asked(query)) }).toEqual({
                     query,
                     rows: sortRows(rows),
                     live: sortRows(rows),
                     servedFrom: "database",
                     by: "rollup",
                     rollup: ["used"],
                  });
               }
            },
            { timeout: 120_000 },
         );
      });
   });
