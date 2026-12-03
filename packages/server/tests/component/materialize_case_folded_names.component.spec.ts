// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source with a dimension whose name equals one of its
 * columns' once case is ignored (`scientific_name is SCIENTIFIC_NAME`), as a
 * model that names its fields after its columns has. DuckDB, BigQuery and a
 * `storage=` destination ignore the case of a column's name, so a table
 * holding both is refused. Each source builds, serves from its table, and
 * answers what live does, the plain one and the one that joins another on
 * such a column (`join_one: species with SPECIES_CODE` beside
 * `species_code is SPECIES_CODE`).
 *
 * A DuckDB warehouse on the database tier always runs. Postgres, on the
 * database tier and into a DuckLake `storage=` destination, runs when
 * `PUBLISHER_TEST_POSTGRES_URL` names a server.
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

/**
 * `collate` makes Postgres compare the strings as the stored table does, so
 * grouping by one is served (a collation the table does not keep is answered
 * live, which is another guard's business).
 */
const SEED = (schema: string, collate: string) => [
   `CREATE TABLE ${schema}.cf_taxonomy AS SELECT "SPECIES_CODE"${collate} AS "SPECIES_CODE", "SCIENTIFIC_NAME"${collate} AS "SCIENTIFIC_NAME" FROM (VALUES
      ('amecro', 'Corvus brachyrhynchos'), ('blujay', 'Cyanocitta cristata')
    ) AS t("SPECIES_CODE", "SCIENTIFIC_NAME")`,
   `CREATE TABLE ${schema}.cf_observations AS SELECT id, "SPECIES_CODE"${collate} AS "SPECIES_CODE", how_many FROM (VALUES
      (1, 'amecro', 3), (2, 'amecro', 1), (3, 'blujay', 2), (4, 'nosuch', 5)
    ) AS t(id, "SPECIES_CODE", how_many)`,
];

const MODEL = (
   schema: string,
   storage: string,
) => `##! experimental { persistence }
#(materialize)${storage}
source: species is warehouse.table('${schema}.cf_taxonomy') extend {
  primary_key: SPECIES_CODE
  dimension: scientific_name is SCIENTIFIC_NAME
}

#(materialize)${storage}
source: observations is warehouse.table('${schema}.cf_observations') extend {
  primary_key: id
  join_one: species with SPECIES_CODE
  dimension: species_code is SPECIES_CODE
  measure: birds is how_many.sum()
}

#(materialize) inline=["species"]${storage}
source: observations_inline is warehouse.table('${schema}.cf_observations') extend {
  primary_key: id
  join_one: species with SPECIES_CODE
  measure: birds is how_many.sum()
}
`;

const QUERIES = {
   species:
      "run: species -> { group_by: SPECIES_CODE, scientific_name, SCIENTIFIC_NAME; order_by: SPECIES_CODE }",
   observations:
      "run: observations -> { group_by: species_code, SPECIES_CODE, species.scientific_name; aggregate: birds; order_by: species_code }",
   observations_inline:
      "run: observations_inline -> { group_by: SPECIES_CODE, species.SPECIES_CODE, species.SCIENTIFIC_NAME; aggregate: birds; order_by: SPECIES_CODE }",
};

/**
 * An inlined join's stored columns hold the joined source's column, not its
 * dimension named like it, which the served copy has no join to compute: a
 * query reading the dimension answers live.
 */
const INLINED_DIMENSION =
   "run: observations_inline -> { group_by: SPECIES_CODE, species.scientific_name; aggregate: birds; order_by: SPECIES_CODE }";

interface Tier {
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

function postgresTier(label: string, toLake: boolean): Tier {
   return {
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
           postgresTier("Postgres, database tier", false),
           postgresTier("Postgres into a DuckLake storage destination", true),
        ]
      : []),
];

for (const tier of tiers) {
   describe(`a dimension named like a column but for case (${tier.label})`, () => {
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
         return {
            rows: JSON.parse(JSON.stringify(result.compactResult)) as unknown,
            kind: (result.path as { servedBy?: { kind?: string } } | undefined)
               ?.servedBy?.kind,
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
            { "m.malloy": MODEL(tier.schema, tier.storage) },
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
         for (const sql of SEED(tier.schema, tier.collate))
            await warehouse.runSQL(sql);
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         for (const [name, query] of Object.entries(QUERIES)) {
            live[name] = (await ask(query)).rows;
         }
         live.inlinedDimension = (await ask(INLINED_DIMENSION)).rows;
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

      it("builds every source", () => {
         expect([built.status, built.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entries =
            (built.manifest as { entries?: Record<string, unknown> })
               ?.entries ?? {};
         expect(
            Object.values(entries)
               .map((e) => (e as { sourceName?: string }).sourceName)
               .sort(),
         ).toEqual(["observations", "observations_inline", "species"]);
      });

      for (const name of Object.keys(QUERIES) as (keyof typeof QUERIES)[]) {
         it(`serves ${name} from its table, equal to live`, async () => {
            const served = await ask(QUERIES[name]);
            expect(served.kind).toBe("materialized");
            expect(served.rows).toEqual(live[name]);
         });
      }

      it("answers an inlined join's dimension named like its column live", async () => {
         const answer = await ask(INLINED_DIMENSION);
         expect(answer.kind).toBe("live");
         expect(answer.rows).toEqual(live.inlinedDimension);
      });
   });
}
