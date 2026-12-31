// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database rollup over a source that extends one stored base and joins
 * another its build never reads, end to end on DuckDB through a real
 * Environment and MaterializationService: the rollup's upstream in the plan
 * is the base its SQL reads, its entry's `builtFrom` names that base's table
 * alone, and a run in which the joined base's table cannot be built still
 * builds the rollup over the base it reads (rollup_compile.ts, `basesRead`).
 * The plan side, with a base read only through a `where:`, is pinned in
 * rollup_reads_only.spec.ts.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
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

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence }
source: raw is warehouse.table('main.rr_orders')
source: regions_raw is warehouse.table('main.rr_regions')

#(materialize) name="rr_orders_t"
source: orders is raw extend { primary_key: id }

#(materialize) name="rr_regions_t"
source: regions is regions_raw extend { primary_key: region }

source: both is orders extend {
  join_one: r is regions on r.region = region
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
`;

const RAW_TABLES = [
   "CREATE TABLE main.rr_orders AS SELECT * FROM (VALUES (1, 'a', 'x', 1.5), (2, 'b', 'y', 2.5)) AS t(id, cat, region, amt)",
   "CREATE TABLE main.rr_regions AS SELECT * FROM (VALUES ('x', 'X'), ('y', 'Y')) AS t(region, label)",
];

interface Entry {
   sourceName?: string;
   physicalTableName: string;
   builtAt?: string;
   builtFrom?: { sourceEntityId: string }[];
}

const entriesOf = (m: Materialization): Record<string, Entry> =>
   (m.manifest as { entries?: Record<string, Entry> }).entries ?? {};

/** The entries whose source's name starts with `prefix`, with their addresses. */
const entriesNamed = (m: Materialization, prefix: string): [string, Entry][] =>
   Object.entries(entriesOf(m)).filter(([, e]) =>
      (e.sourceName ?? "").startsWith(prefix),
   );

describe("a rollup over a source joining a stored base its build never reads", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "rr-")));
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL },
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
      env = await Environment.create(
         ENV,
         envPath,
         [
            {
               name: "warehouse",
               type: "duckdb",
               duckdbConnection: { setupSQL: "SELECT 1" },
            } as never,
         ],
         [],
      );
      const warehouse = await env.getMalloyConnection("warehouse");
      for (const statement of RAW_TABLES) await warehouse.runSQL(statement);
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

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

   it("names only the base it reads as the rollup's upstream in the plan", () => {
      const plan = pkg.getBuildPlan()!;
      const byID = Object.fromEntries(
         Object.values(plan.sources).map((s) => [s.sourceID, s]),
      );
      const rollup = Object.values(plan.sources).find(
         (s) => s.origin === "rollup",
      )!;
      expect(rollup).toBeDefined();
      const node = plan.graphs
         .flatMap((g) => g.nodes.flat())
         .find((n) => n.sourceID === rollup.sourceID)!;
      expect((node.dependsOn ?? []).map((id) => byID[id]?.name)).toEqual([
         "orders",
      ]);
   });

   it("builds the rollup over the base it reads when the joined base cannot be built", async () => {
      // The joined base's rows are gone: its build fails, and the rollup,
      // which never reads its table, is built anyway.
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("DROP TABLE main.rr_regions");
      const run = await build({});
      expect(run.status).toBe("MANIFEST_FILE_READY");
      // The failed base has no entry, only its failure.
      expect(entriesNamed(run, "regions")).toEqual([]);
      const failures = Object.values(
         (
            run.manifest as {
               failures?: Record<
                  string,
                  { sourceName?: string; reason: string }
               >;
            }
         ).failures ?? {},
      );
      expect(
         failures.find((f) => f.sourceName === "regions")?.reason,
      ).toContain("rr_regions");
      const [orders] = entriesNamed(run, "orders");
      expect(orders).toBeDefined();
      const rollups = entriesNamed(run, "both");
      expect(rollups).toHaveLength(1);
      expect(
         (rollups[0]![1].builtFrom ?? []).map((b) => b.sourceEntityId),
      ).toEqual([orders![0]]);
   });
});
