// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database rollup built into a DuckLake a DuckDB connection attached and
 * USEd, with a 128-bit integer grain column `big_id`: the lake stores it as a
 * DOUBLE while the source declares a HUGEINT, so no read gives live's digits
 * and the bind leaves it out of the served rollup (`withoutLeftOut`). A query
 * reading `big_id` answers live; one that does not is still served.
 *
 * Read through a source that leaves `big_id` out (`include { public: k, n }`),
 * the variant restated that source's access on the rollup and named
 * `big_id` private, though the served rollup no longer declared it. The
 * variant did not compile, and even `group_by: k; aggregate: n` answered live.
 */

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
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence access_modifiers }
source: raw is warehouse.sql("""
  SELECT k, big_id::HUGEINT AS big_id FROM (VALUES
    ('a', 1), ('a', 2), ('b', 2)
  ) AS t(k, big_id)
""") extend {
  #(rollup) grain=["k", "big_id"]
  measure: n is count()
}

source: no_big is raw include { public: k, n }
`;

const QUERIES: Record<string, string> = {
   base: "run: raw -> { group_by: k; aggregate: n; order_by: k }",
   refined: "run: no_big -> { group_by: k; aggregate: n; order_by: k }",
   by_big: "run: raw -> { group_by: big_id; aggregate: n; order_by: big_id }",
};

interface Answer {
   rows?: Record<string, unknown>[];
   error?: string;
   kind?: string;
}

interface Fixture {
   root: string;
   env: Environment;
   pkg: Package;
   repo: ResourceRepository;
   db: DuckDBConnection;
   service: MaterializationService;
}

async function build(f: Fixture): Promise<Materialization> {
   const created = await f.service.createMaterialization(ENV, PKG, {});
   const running = (
      f.service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   const deadline = Date.now() + 120_000;
   for (;;) {
      const m = await f.repo.getMaterializationById(created.id);
      if (
         m &&
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
      ) {
         while (running.has(created.id)) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await f.repo.getMaterializationById(created.id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error("run never settled");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

async function ask(f: Fixture, name: string): Promise<Answer> {
   try {
      const result = await f.pkg
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query: QUERIES[name] } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
      const report = result.path as
         | { servedBy?: { kind?: string } }
         | undefined;
      return {
         rows: JSON.parse(
            JSON.stringify(result.compactResult, (_, v) =>
               typeof v === "bigint" ? v.toString() : v,
            ),
         ) as Record<string, unknown>[],
         kind: report?.servedBy?.kind,
      };
   } catch (err) {
      return { error: err instanceof Error ? err.message : String(err) };
   }
}

describe.skipIf(process.platform === "win32")(
   "a refinement that leaves out a grain column a DuckLake stores as a DOUBLE",
   () => {
      const live: Record<string, Answer> = {};
      const served: Record<string, Answer> = {};
      let f: Fixture | undefined;
      let restore: () => void;

      beforeAll(async () => {
         restore = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         await freshLoadPool();
         const root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "left-out-grain-")),
         );
         // Inside the environment directory, the only place an env
         // connection's setupSQL reaches (duckdb_lockdown.ts).
         const envPath = path.join(root, "env");
         const lakeDir = path.join(envPath, "lake");
         fs.mkdirSync(path.join(lakeDir, "data"), { recursive: true });
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": MODEL },
            { manifest: { name: PKG, description: "fixture" } },
         );
         const db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            [ENV_ID, ENV, envPath],
         );
         const repo = createDuckDBRepository(db);
         const setupSQL = [
            // No INSTALL: setupSQL runs confined, with ducklake preloaded.
            "LOAD ducklake",
            "SET ducklake_default_data_inlining_row_limit = 0",
            `ATTACH IF NOT EXISTS 'ducklake:${path.join(lakeDir, "origin.ducklake")}' AS origin_lake (DATA_PATH '${path.join(lakeDir, "data")}/')`,
            "USE origin_lake",
         ].join(";\n");
         const env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: "warehouse",
                  type: "duckdb",
                  duckdbConnection: { setupSQL },
               } as never,
            ],
            [],
         );
         await env.addPackage(PKG);
         const pkg = await env.getPackage(parsePackageName(PKG), false);
         const service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         f = { root, env, pkg, repo, db, service };
         for (const name of Object.keys(QUERIES)) {
            live[name] = await ask(f, name);
         }
         const run = await build(f);
         expect([run.status, run.error]).toEqual(["MANIFEST_FILE_READY", null]);
         for (const name of Object.keys(QUERIES)) {
            served[name] = await ask(f, name);
         }
      }, 300_000);

      afterAll(async () => {
         if (f) {
            await f.env.closeAllConnections().catch(() => undefined);
            await f.db.close();
            fs.rmSync(f.root, { recursive: true, force: true });
         }
         restore?.();
         await freshLoadPool();
      });

      it("answers a query reading the left-out column live, equal to live", () => {
         expect(served.by_big.error).toBeUndefined();
         expect(served.by_big.rows).toEqual(live.by_big.rows);
         expect(served.by_big.kind).toBe("live");
      });

      it("serves the base's query that does not read it from the rollup", () => {
         expect(served.base.rows).toEqual(live.base.rows);
         expect(served.base.kind).toBe("rollup");
      });

      it("serves the refinement's query that does not read it from the rollup", () => {
         expect(served.refined.error).toBeUndefined();
         expect(served.refined.rows).toEqual(live.refined.rows);
         expect(served.refined.kind).toBe("rollup");
      });
   },
);
