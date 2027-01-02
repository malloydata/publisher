// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The motivating shape of `inline=` on a join_one keyed by several columns,
 * through real auto-runs on a database `#(materialize)`: web sessions
 * joined to daily ad spend by (day, campaign). It builds after its tuple
 * check, its table holds one row per session, and it serves equal to live;
 * a repeated (day, campaign) fails its build, naming the combination, and
 * it answers live. DuckDB, and Postgres when `PUBLISHER_TEST_POSTGRES_URL`
 * names one, where the build also reads both campaign columns' collations
 * from the catalog.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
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
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

const SEED = (schema: string) => {
   // A joined numeric is answered live on Postgres, from the table on DuckDB.
   const cost = schema === "main" ? "DECIMAL(10,1)" : "FLOAT8";
   return [
      `CREATE TABLE ${schema}.ck_sessions AS SELECT * FROM (VALUES
      (1, DATE '2026-01-01', 'c1', 10), (2, DATE '2026-01-01', 'c2', 20),
      (3, DATE '2026-01-02', 'c1', 30), (4, DATE '2026-01-03', 'c9', 5)
    ) AS t(id, dt, campaign, visits)`,
      `CREATE TABLE ${schema}.ck_spend AS SELECT * FROM (VALUES
      (DATE '2026-01-01', 'c1', CAST(1.5 AS ${cost})),
      (DATE '2026-01-01', 'c2', CAST(2.5 AS ${cost})),
      (DATE '2026-01-02', 'c1', CAST(3.5 AS ${cost}))
    ) AS t(dt, campaign, cost)`,
      `CREATE TABLE ${schema}.ck_spend_dup AS SELECT * FROM (VALUES
      (DATE '2026-01-01', 'c1', CAST(1.5 AS ${cost})),
      (DATE '2026-01-01', 'c1', CAST(1.0 AS ${cost}))
    ) AS t(dt, campaign, cost)`,
   ];
};

const MODEL = (schema: string) => `##! experimental { persistence }
source: spend is warehouse.table('${schema}.ck_spend')
source: spend_dup is warehouse.table('${schema}.ck_spend_dup')
source: sessions is warehouse.table('${schema}.ck_sessions')

#(materialize) inline=["sp"]
source: s is sessions extend {
  primary_key: id
  join_one: sp is spend on dt = sp.dt and campaign = sp.campaign
  measure: n is count()
}

#(materialize) inline=["sp"]
source: s_dup is sessions extend {
  primary_key: id
  join_one: sp is spend_dup on dt = sp.dt and campaign = sp.campaign
  measure: n is count()
}
`;

const QUERY = (source: string) =>
   `run: ${source} -> { group_by: id, cost_text is sp.cost::string; aggregate: n; order_by: id }`;

const tiers = [
   {
      label: "DuckDB",
      schema: "main",
      warehouse: async () => ({
         config: {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as unknown,
         drop: undefined as undefined | (() => Promise<void>),
      }),
   },
   ...(POSTGRES_URL
      ? [
           {
              label: "Postgres",
              schema: "public",
              warehouse: async () => {
                 const db = `ck_${process.pid}_${Date.now()}`;
                 const admin = new PostgresConnection({
                    name: "admin",
                    connectionString: POSTGRES_URL,
                 });
                 await admin.runSQL(`CREATE DATABASE ${db}`);
                 const parsed = new URL(POSTGRES_URL);
                 return {
                    config: {
                       name: "warehouse",
                       type: "postgres",
                       postgresConnection: {
                          host: parsed.hostname,
                          port: Number(parsed.port || 5432),
                          userName: decodeURIComponent(parsed.username),
                          password: decodeURIComponent(parsed.password),
                          databaseName: db,
                       },
                    } as unknown,
                    drop: async () => {
                       await admin
                          .runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
                          .catch(() => undefined);
                       await admin.close();
                    },
                 };
              },
           },
        ]
      : []),
];

for (const tier of tiers) {
   describe(`inline= keyed by (dt, campaign), database tier (${tier.label})`, () => {
      let restore: () => void;
      let root: string;
      let env: Environment;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let service: MaterializationService;
      let pkg: Package;
      let drop: (() => Promise<void>) | undefined;
      let built: Materialization;
      let failed: Materialization;
      let live: unknown;

      const ask = async (query: string) => {
         const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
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
         root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "ck-")));
         const envPath = path.join(root, "env");
         fs.mkdirSync(envPath);
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": MODEL(tier.schema) },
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
         const w = await tier.warehouse();
         drop = w.drop;
         env = await Environment.create(ENV, envPath, [w.config as never], []);
         const warehouse = await env.getMalloyConnection("warehouse");
         for (const sql of SEED(tier.schema)) await warehouse.runSQL(sql);
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         live = (await ask(QUERY("s"))).rows;
         built = await build({ sourceNames: ["s"] });
         failed = await build({ sourceNames: ["s_dup"] });
      }, 300_000);
      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         await drop?.();
         fs.rmSync(root, { recursive: true, force: true });
         restore();
         await freshLoadPool();
      });

      it("builds it after its tuple check passes", () => {
         expect([built.status, built.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entries =
            (built.manifest as { entries?: Record<string, unknown> })
               ?.entries ?? {};
         expect(
            Object.values(entries).map(
               (e) => (e as { sourceName?: string }).sourceName,
            ),
         ).toContain("s");
         expect(
            (
               built.metadata?.inlineUniquenessChecks as
                  | { checks?: unknown[] }
                  | undefined
            )?.checks,
         ).toEqual([{ sourceName: "s", join: "sp", outcome: "ran" }]);
      });

      it("serves it from its table, one row per session, equal to live", async () => {
         const served = await ask(QUERY("s"));
         expect(served.kind).toBe("materialized");
         expect(served.rows).toEqual(live);
         expect((live as unknown[]).length).toBe(4);
      });

      it("fails the build over a repeated (dt, campaign), naming the combination", () => {
         expect(failed.status).toBe("FAILED");
         expect(JSON.stringify(failed)).toContain(
            "holds a ('dt', 'campaign') combination more than once (NULLs aside)",
         );
      });

      it("answers the failed source live", async () => {
         const answer = await ask(QUERY("s_dup"));
         expect(answer.kind).not.toBe("materialized");
         // Live matches session 1 to both spend rows.
         expect((answer.rows as unknown[]).length).toBe(5);
      });
   });
}
