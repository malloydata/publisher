// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(materialize)` sources whose fields are named like their columns but
 * for case (`scientific_name is SCIENTIFIC_NAME`), as a model that names its
 * fields after its columns has. DuckDB, BigQuery and a `storage=`
 * destination ignore the case of a column's name, so a table cannot hold
 * both names. Each shape below is one source, and each must build, serve
 * its query from its table, and answer what live does:
 *
 *  - a dimension the source's own `extend` writes, plain, as a join key,
 *    reversed (`FAMILY is family`), computed (`upper(COMMON_NAME)`), two
 *    computed ones colliding with each other, private, and a timeframe;
 *  - one inherited from a base, in the same file and in an imported one;
 *  - a join on such a key, the joined source's primary key being one, and an
 *    `inline=` join whose joined source has one;
 *  - an extension of a stored source that adds one;
 *  - and, for collateral damage, a source with no collision and the
 *    `rename:` workaround.
 *
 * A dimension inherited from a base, or from a stored parent, is not in the
 * served copy's text, so where the table cannot hold both names (a
 * `storage=` destination, or a DuckDB table, which renames the second) its
 * source fails the publish instead, with how to rename it
 * ({@link PARENT_SHAPES}). A Postgres table holds both, so there it builds,
 * and each shape's dimension differs from its column so the test proves the
 * two are stored apart.
 *
 * A shape not handled yet is listed in {@link KNOWN} for the tiers it fails
 * on, and its test is expected to fail there, so fixing it flips the test.
 *
 * A DuckDB warehouse on the database tier always runs. Postgres, on the
 * database tier and into a DuckLake `storage=` destination, runs when
 * `PUBLISHER_TEST_POSTGRES_URL` names a server; CI runs it in the
 * connection integration job.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type { Package } from "../../src/service/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "e1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

type TierKey = "duckdb" | "postgres" | "lake";

/**
 * `collate` makes Postgres compare the strings as the stored table does, so
 * grouping by one is served (a collation the table does not keep is answered
 * live, which is another guard's business).
 */
const SEED = (schema: string, collate: string) => [
   `CREATE TABLE ${schema}.cf_taxonomy AS SELECT
      "SPECIES_CODE"${collate} AS "SPECIES_CODE",
      "SCIENTIFIC_NAME"${collate} AS "SCIENTIFIC_NAME",
      "COMMON_NAME"${collate} AS "COMMON_NAME",
      family${collate} AS family
    FROM (VALUES
      ('amecro', 'Corvus brachyrhynchos', 'American Crow', 'Corvidae'),
      ('blujay', 'Cyanocitta cristata', 'Blue Jay', 'Corvidae'),
      ('norcar', 'Cardinalis cardinalis', 'Northern Cardinal', 'Cardinalidae')
    ) AS t("SPECIES_CODE", "SCIENTIFIC_NAME", "COMMON_NAME", family)`,
   `CREATE TABLE ${schema}.cf_observations AS SELECT
      id, "SPECIES_CODE"${collate} AS "SPECIES_CODE", how_many, "OBSERVED_AT"
    FROM (VALUES
      (1, 'amecro', 3, TIMESTAMP '2026-01-01 08:30:00'),
      (2, 'amecro', 1, TIMESTAMP '2026-01-01 17:45:00'),
      (3, 'blujay', 2, TIMESTAMP '2026-01-02 09:00:00'),
      (4, 'nosuch', 5, TIMESTAMP '2026-01-03 12:00:00')
    ) AS t(id, "SPECIES_CODE", how_many, "OBSERVED_AT")`,
];

/** A base in another file, imported whole by the model. */
const BASE_FILE = (schema: string) => `
source: taxonomy_elsewhere is warehouse.table('${schema}.cf_taxonomy') extend {
  dimension: scientific_name is upper(SCIENTIFIC_NAME)
}
`;

/**
 * The sources that inherit a dimension named like a column but for case. On
 * a tier that folds case each fails the publish; they are loaded one at a
 * time there, since one fails the whole package.
 */
const PARENT_SHAPES = {
   inherited: (m: string, _tax: string) => `${m}
source: inherited is taxonomy extend { primary_key: SPECIES_CODE }
`,
   inherited_import: (m: string, _tax: string) => `${m}
source: inherited_import is taxonomy_elsewhere extend { primary_key: SPECIES_CODE }
`,
   extended: (m: string, tax: string) => `${m}
source: own_upper is ${tax} extend {
  primary_key: SPECIES_CODE
  dimension: scientific_name is upper(SCIENTIFIC_NAME)
}

${m}
source: extended is own_upper extend {
  dimension: common_name is COMMON_NAME
}
`,
};

/**
 * An inherited dimension that is its column under another case. A DuckDB
 * table keeps the second name as `name_1`, so reading the dimension reads
 * the column, which is right: it builds there as on main. A storage= table
 * cannot hold both, so there it fails the publish.
 */
const ALIAS_SHAPE = (m: string, tax: string) => `
source: taxonomy_alias is ${tax} extend {
  dimension: scientific_name is SCIENTIFIC_NAME
}

${m}
source: inherited_alias is taxonomy_alias extend { primary_key: SPECIES_CODE }
`;

const MODEL = (schema: string, storage: string, foldsCase: boolean) => {
   const tax = `warehouse.table('${schema}.cf_taxonomy')`;
   const obs = `warehouse.table('${schema}.cf_observations')`;
   const m = `#(materialize)${storage}`;
   return `##! experimental { persistence }
import "base.malloy"

source: taxonomy is ${tax} extend {
  dimension: scientific_name is upper(SCIENTIFIC_NAME)
}

${m}
source: own_alias is ${tax} extend {
  primary_key: SPECIES_CODE
  dimension: scientific_name is SCIENTIFIC_NAME
}

${m}
source: join_key is ${obs} extend {
  primary_key: id
  join_one: own_alias with SPECIES_CODE
  dimension: species_code is SPECIES_CODE
  measure: birds is how_many.sum()
}

${m}
source: reverse_case is ${tax} extend {
  dimension: FAMILY is family
}

${m}
source: expression is ${tax} extend {
  dimension: common_name is upper(COMMON_NAME)
}

${m}
source: two_computed is ${tax} extend {
  dimension: label is lower(COMMON_NAME)
  dimension: LABEL is upper(COMMON_NAME)
}

${m}
source: hidden is ${tax} extend {
  private dimension: scientific_name is SCIENTIFIC_NAME
  dimension: sci_upper is upper(scientific_name)
}

${m}
source: timeframe is ${obs} extend {
  dimension: observed_at is OBSERVED_AT.day
}

${foldsCase ? "" : PARENT_SHAPES.inherited(m, tax)}
${storage ? "" : ALIAS_SHAPE(m, tax)}
${foldsCase ? "" : PARENT_SHAPES.inherited_import(m, tax)}

${m}
source: keyed is ${tax} extend {
  dimension: species_code is SPECIES_CODE
  primary_key: species_code
}

${m}
source: keyed_join is ${obs} extend {
  primary_key: id
  join_one: keyed with SPECIES_CODE
  measure: birds is how_many.sum()
}

#(materialize) inline=["own_alias"]${storage}
source: inlined is ${obs} extend {
  primary_key: id
  join_one: own_alias with SPECIES_CODE
  measure: birds is how_many.sum()
}

${foldsCase ? "" : PARENT_SHAPES.extended(m, tax)}

${m}
source: renamed is ${tax} extend {
  rename: scientific_name is SCIENTIFIC_NAME
  primary_key: SPECIES_CODE
}

${m}
source: control is ${tax} extend {
  primary_key: SPECIES_CODE
  dimension: sci is SCIENTIFIC_NAME
}
`;
};

/** One query per shape, reading the field named like a column and the column. */
const QUERIES: Record<string, string> = {
   own_alias:
      "run: own_alias -> { group_by: SPECIES_CODE, scientific_name, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   join_key:
      "run: join_key -> { group_by: species_code, SPECIES_CODE, own_alias.scientific_name; aggregate: birds; order_by: species_code }",
   reverse_case:
      "run: reverse_case -> { group_by: SPECIES_CODE, FAMILY, family; order_by: SPECIES_CODE }",
   expression:
      "run: expression -> { group_by: SPECIES_CODE, common_name, COMMON_NAME; order_by: SPECIES_CODE }",
   two_computed:
      "run: two_computed -> { group_by: SPECIES_CODE, label, LABEL; order_by: SPECIES_CODE }",
   hidden:
      "run: hidden -> { group_by: SPECIES_CODE, sci_upper, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   timeframe:
      "run: timeframe -> { group_by: id, observed_at, OBSERVED_AT; order_by: id }",
   inherited_alias:
      "run: inherited_alias -> { group_by: SPECIES_CODE, scientific_name, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   inherited:
      "run: inherited -> { group_by: SPECIES_CODE, scientific_name, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   inherited_import:
      "run: inherited_import -> { group_by: SPECIES_CODE, scientific_name, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   keyed_join:
      "run: keyed_join -> { group_by: keyed.species_code, keyed.SPECIES_CODE; aggregate: birds; order_by: species_code }",
   inlined:
      "run: inlined -> { group_by: SPECIES_CODE, own_alias.SCIENTIFIC_NAME; aggregate: birds; order_by: SPECIES_CODE }",
   inlined_alias:
      "run: inlined -> { group_by: SPECIES_CODE, own_alias.scientific_name; aggregate: birds; order_by: SPECIES_CODE }",
   extended:
      "run: extended -> { group_by: SPECIES_CODE, scientific_name, common_name, COMMON_NAME; order_by: SPECIES_CODE }",
   renamed:
      "run: renamed -> { group_by: SPECIES_CODE, scientific_name; order_by: SPECIES_CODE }",
   control:
      "run: control -> { group_by: SPECIES_CODE, sci, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
};

/**
 * The shapes not handled yet, by tier, each with what happens instead. A
 * test listed here is expected to fail on that tier.
 */
const KNOWN: Partial<Record<string, Partial<Record<TierKey, string>>>> = {
   inlined_alias: {
      duckdb: "answers live, the joined dimension not stored",
      lake: "answers live, the joined dimension not stored",
   },
};

interface Tier {
   key: TierKey;
   label: string;
   schema: string;
   collate: string;
   storage: string;
   connections: (root: string) => Promise<{
      warehouse: unknown;
      destinations: unknown[];
      drop?: () => Promise<void>;
   }>;
}

function postgresTier(key: TierKey, label: string, toLake: boolean): Tier {
   return {
      key,
      label,
      schema: "public",
      collate: ' COLLATE "C"',
      storage: toLake ? ' storage="lake"' : "",
      connections: async (root) => {
         const token = `${process.pid}_${Date.now()}`;
         const dbs = [
            `cf_wh_${token}`,
            ...(toLake ? [`cf_lake_${token}`] : []),
         ];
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
         const bucket = path.join(root, "bucket");
         fs.mkdirSync(bucket);
         return {
            warehouse: {
               name: "warehouse",
               type: "postgres",
               postgresConnection: { ...pg, databaseName: dbs[0] },
            },
            destinations: toLake
               ? [
                    {
                       name: "lake",
                       type: "ducklake",
                       ducklakeConnection: {
                          catalog: {
                             postgresConnection: {
                                ...pg,
                                databaseName: dbs[1],
                             },
                          },
                          storage: { bucketUrl: bucket },
                       },
                    },
                 ]
               : [],
            drop: async () => {
               for (const db of dbs) {
                  await admin
                     .runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
                     .catch(() => undefined);
               }
               await admin.close();
            },
         };
      },
   };
}

const tiers: Tier[] = [
   {
      key: "duckdb",
      label: "DuckDB, database tier",
      schema: "main",
      collate: "",
      storage: "",
      connections: async () => ({
         warehouse: {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
         destinations: [],
      }),
   },
   ...(POSTGRES_URL
      ? [
           postgresTier("postgres", "Postgres, database tier", false),
           postgresTier(
              "lake",
              "Postgres into a DuckLake storage destination",
              true,
           ),
        ]
      : []),
];

/** The source a query runs on: the first name after `run:`. */
const sourceOf = (query: string) => /^run: (\w+)/.exec(query)![1];

for (const tier of tiers) {
   describe(`fields named like columns but for case (${tier.label})`, () => {
      // Only a Postgres table holds two names that differ by case. Where the
      // table folds case an inherited one fails the publish, so it is not in
      // the model the other shapes are queried from.
      const foldsCase = tier.key !== "postgres";
      const queried = (name: string) =>
         !(foldsCase && Object.hasOwn(PARENT_SHAPES, name)) &&
         !(tier.storage && name === "inherited_alias");
      let restore: () => void;
      let root: string;
      let env: Environment;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let service: MaterializationService;
      let pkg: Package;
      let drop: (() => Promise<void>) | undefined;
      let built: Materialization;
      const live: Record<string, unknown> = {};

      const ask = async (query: string) => {
         const result = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         const servedBy = (
            result.path as { servedBy?: { kind?: string } } | undefined
         )?.servedBy;
         return {
            rows: JSON.parse(JSON.stringify(result.compactResult)) as unknown,
            kind: servedBy?.kind,
            path: result.path,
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
      /**
       * The run's failed build for one source, if any. A run that builds some
       * of its sources still settles ready, so each failure is read off the
       * manifest's `failures`, filed under one of the sources sharing its
       * table: its reason names the source it built.
       */
      const failureOf = (source: string): string | undefined => {
         const failures = Object.values(
            (built.manifest as { failures?: Record<string, unknown> })
               ?.failures ?? {},
         ) as { sourceName?: string; reason?: string }[];
         return failures.find(
            (f) =>
               f.sourceName === source ||
               (f.reason ?? "").includes(`source '${source}'`),
         )?.reason;
      };

      beforeAll(async () => {
         restore = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         await freshLoadPool();
         root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "cf-")));
         const envPath = path.join(root, "env");
         fs.mkdirSync(envPath);
         writePackageFiles(
            path.join(envPath, PKG),
            {
               "m.malloy": MODEL(tier.schema, tier.storage, foldsCase),
               "base.malloy": BASE_FILE(tier.schema),
            },
            { manifest: { name: PKG, description: "fixture" } },
         );
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            ["env-1", ENV, envPath],
         );
         repo = createDuckDBRepository(db);
         const c = await tier.connections(root);
         drop = c.drop;
         env = await Environment.create(
            ENV,
            envPath,
            [c.warehouse as never],
            c.destinations as never[],
         );
         const warehouse = await env.getMalloyConnection("warehouse");
         for (const sql of SEED(tier.schema, tier.collate)) {
            await warehouse.runSQL(sql);
         }
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         for (const [name, query] of Object.entries(QUERIES)) {
            if (!queried(name)) continue;
            live[name] = (await ask(query)).rows;
         }
         built = await build({});
      }, 300_000);
      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         await drop?.();
         fs.rmSync(root, { recursive: true, force: true });
         restore();
         await freshLoadPool();
      });

      // Each shape that fails the publish on this tier, with its text.
      const failing: [string, (m: string, tax: string) => string][] = [
         ...(foldsCase ? Object.entries(PARENT_SHAPES) : []),
         ...(tier.storage
            ? [["inherited_alias", ALIAS_SHAPE] as [string, typeof ALIAS_SHAPE]]
            : []),
      ];
      for (const [shape, textOf] of failing) {
         it(`${shape}: fails the publish, saying how to rename the dimension`, async () => {
            const tax = `warehouse.table('${tier.schema}.cf_taxonomy')`;
            const m = `#(materialize)${tier.storage}`;
            const name = `pkg_${shape}`;
            writePackageFiles(
               path.join(root, "env", name),
               {
                  "m.malloy": `##! experimental { persistence }
import "base.malloy"

source: taxonomy is ${tax} extend {
  dimension: scientific_name is upper(SCIENTIFIC_NAME)
}

${m}
source: own_alias is ${tax} extend {
  primary_key: SPECIES_CODE
  dimension: scientific_name is SCIENTIFIC_NAME
}

${textOf(m, tax)}`,
                  "base.malloy": BASE_FILE(tier.schema),
               },
               { manifest: { name, description: "fixture" } },
            );
            const failed = await env.addPackage(name).then(
               () => undefined,
               (e: Error) => e,
            );
            expect(failed?.message).toContain(
               `#(materialize) on source "${shape}" is invalid: it inherits dimension "scientific_name" from a source it extends, and its stored table would also hold column "SCIENTIFIC_NAME"`,
            );
            expect(failed?.message).toContain(
               "`rename: scientific_name is SCIENTIFIC_NAME`",
            );
         });
      }

      for (const [name, query] of Object.entries(QUERIES)) {
         if (!queried(name)) continue;
         const known = KNOWN[name]?.[tier.key];
         const test = known ? it.failing : it;
         test(`${name}: builds, serves from its table, equal to live${known ? ` (known: ${known})` : ""}`, async () => {
            expect(failureOf(sourceOf(query))).toBeUndefined();
            const served = await ask(query);
            if (served.kind !== "materialized" && !known) {
               console.log(`${tier.key} ${name}`, JSON.stringify(served.path));
            }
            expect(served.kind).toBe("materialized");
            expect(served.rows).toEqual(live[name]);
         });
      }
   });
}
