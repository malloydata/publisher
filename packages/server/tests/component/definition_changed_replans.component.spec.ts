// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run that finds a source compiling to another address than the one it
 * was dispatched for (`definition_changed`: an upstream column was retyped
 * since the plan was derived) re-derives the package's served build plan
 * before it settles. The next read of the plan names the address the source
 * compiles to now, and a run dispatched at it builds. Re-derivations are one
 * at a time per package, and a failed one keeps the plan in force. End to
 * end through a real Environment and MaterializationService on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { Connection } from "@malloydata/malloy";
import { logger } from "../../src/logger";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { readUpstreamSchemas } from "../../src/service/materialization";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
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

const MODEL = `##! experimental { persistence }
#(materialize)
source: c_mat is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
`;

type RunManifest = {
   entries?: Record<string, { physicalTableName?: string; error?: string }>;
   failures?: Record<string, { code?: string; retryable?: boolean }>;
} | null;

/** One package on a fresh environment and repository, its source planned. */
interface Fixture {
   env: Environment;
   pkg: Package;
   warehouse: Connection;
   sourceID: string;
   /** The address the plan named at load. */
   loaded: string;
   /** The address the plan the host reads names for c_mat now. */
   plannedAddress(): Promise<string>;
   /** A host's run of c_mat at `address` into `table`, settled. */
   run(address: string, table: string): Promise<Materialization>;
   close(): Promise<void>;
}

async function fixture(): Promise<Fixture> {
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "definition-changed-replan-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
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
      ["env-1", ENV, envPath],
   );
   const repo: ResourceRepository = createDuckDBRepository(db);
   const env = await Environment.create(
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
   await warehouse.runSQL(
      "CREATE TABLE t AS SELECT cat, amt::INTEGER AS amt FROM (VALUES ('a', 1), ('b', 5)) AS x(cat, amt)",
   );
   await env.addPackage(PKG);
   const pkg = await env.getPackage(parsePackageName(PKG), false);
   const service: MaterializationService = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const [sourceID, planned] = Object.entries(pkg.getBuildPlan()!.sources).find(
      ([, s]) => s.name === "c_mat",
   )!;
   // A run reads the table from its catalog again, as a run on a copy
   // loaded before the change does once it has read the table anew.
   const connection = (name: string) => pkg.getMalloyConnection(name);
   (
      pkg as unknown as {
         readUpstreamSchemas: (tables: never[], use: string) => unknown;
      }
   ).readUpstreamSchemas = (tables) =>
      readUpstreamSchemas({ tables, connection, refresh: true });

   const settle = async (id: string): Promise<Materialization> => {
      const deadline = Date.now() + 120_000;
      for (;;) {
         const m = await repo.getMaterializationById(id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "MANIFEST_FAILED"].includes(
               m.status,
            )
         ) {
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };
   return {
      env,
      pkg,
      warehouse,
      sourceID,
      loaded: planned.sourceEntityId,
      async plannedAddress() {
         // What `GET …/build-plan` reads.
         await pkg.whenBuildPlanCurrent();
         expect(pkg.isBuildPlanUnavailable()).toBe(false);
         const source = Object.values(pkg.getServedBuildPlan().sources).find(
            (s) => s.name === "c_mat",
         )!;
         return source.sourceEntityId;
      },
      async run(address, table) {
         const created = await service.createMaterialization(ENV, PKG, {
            buildInstructions: [
               {
                  sourceEntityId: address,
                  sourceID,
                  materializedTableId: `mt-${table}`,
                  physicalTableName: table,
                  realization: "COPY",
               },
            ],
         } as never);
         return settle(created.id);
      },
      async close() {
         await env.closeAllConnections().catch(() => undefined);
         await db.close();
         fs.rmSync(root, { recursive: true, force: true });
      },
   };
}

function failureCodes(
   run: Materialization,
): Record<string, string | undefined> {
   const failures = (run.manifest as RunManifest)?.failures ?? {};
   return Object.fromEntries(
      Object.entries(failures).map(([address, f]) => [address, f.code]),
   );
}

let restore: () => void;

beforeAll(async () => {
   restore = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   await freshLoadPool();
});

afterAll(async () => {
   restore();
   await freshLoadPool();
});

describe("a run that finds a source's address moved re-derives the served plan", () => {
   let f: Fixture;
   let first: Materialization;
   let afterFirst: string;
   let second: Materialization;

   beforeAll(async () => {
      f = await fixture();
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      first = await f.run(f.loaded, "c_mat_t1");
      afterFirst = await f.plannedAddress();
      second = await f.run(afterFirst, "c_mat_t2");
   }, 300_000);

   afterAll(async () => {
      await f?.close();
   });

   it("answers the run definition_changed under the dispatched address", () => {
      expect(failureCodes(first)).toEqual({ [f.loaded]: "definition_changed" });
   });

   it("names the address the source compiles to now in the next plan read", () => {
      expect(afterFirst).not.toBe(f.loaded);
   });

   it("builds the next run, dispatched at that address", () => {
      expect(failureCodes(second)).toEqual({});
      const entries = (second.manifest as RunManifest)?.entries ?? {};
      expect(entries[afterFirst]?.physicalTableName).toBe("c_mat_t2");
      expect(entries[afterFirst]?.error).toBeUndefined();
   });
});

describe("re-derivations after a moved address, one at a time per package", () => {
   let f: Fixture;
   let refreshes = 0;

   beforeAll(async () => {
      f = await fixture();
      const refresh = f.pkg.refreshBuildPlan.bind(f.pkg);
      f.pkg.refreshBuildPlan = (options) => {
         refreshes++;
         return refresh(options);
      };
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
   }, 300_000);

   afterAll(async () => {
      await f?.close();
   });

   it("re-derives once for two reports at once", async () => {
      const both = await Promise.all([
         f.pkg.replanWhereDefinitionChanged([f.loaded]),
         f.pkg.replanWhereDefinitionChanged([f.loaded]),
      ]);
      expect(both).toEqual([true, true]);
      expect(refreshes).toBe(1);
      expect(await f.plannedAddress()).not.toBe(f.loaded);
   });

   it("re-derives nothing for a later report of an address the plan no longer names", async () => {
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      expect(refreshes).toBe(1);
      // Nor can a host dispatch it any more: the plan refuses it up front.
      await expect(f.run(f.loaded, "c_mat_t3")).rejects.toThrow(
         "unknown sourceEntityId",
      );
      expect(refreshes).toBe(1);
   });
});

describe("a failed re-derivation after a moved address", () => {
   let f: Fixture;
   let run: Materialization;
   let afterRun: string;
   let warn: ReturnType<typeof spyOn<typeof logger, "warn">>;
   let refresh: Package["refreshBuildPlan"];
   const rederiveFailed = () =>
      (f.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "materialization-plan-rederive-failed",
      );

   beforeAll(async () => {
      warn = spyOn(logger, "warn");
      f = await fixture();
      // The upstream cannot be read by the time the plan is derived again.
      refresh = f.pkg.refreshBuildPlan.bind(f.pkg);
      f.pkg.refreshBuildPlan = async (options) => {
         await f.warehouse.runSQL("DROP TABLE t");
         return refresh(options);
      };
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      warn.mockClear();
      run = await f.run(f.loaded, "c_mat_t1");
      afterRun = await f.plannedAddress();
   }, 300_000);

   afterAll(async () => {
      warn?.mockRestore();
      await f?.close();
   });

   it("still answers the run definition_changed", () => {
      expect(failureCodes(run)).toEqual({ [f.loaded]: "definition_changed" });
   });

   it("keeps serving the plan in force", () => {
      expect(afterRun).toBe(f.loaded);
   });

   it("says why in the log", () => {
      const messages = warn.mock.calls.map(([message]) => String(message));
      expect(messages).toContain("Failed to compute build plan");
      expect(
         messages.some((m) =>
            m.startsWith(
               "Could not re-derive the build plan after a run found sources compiling to other addresses",
            ),
         ),
      ).toBe(true);
   });

   it("warns on the package, naming the source and why", () => {
      const [warning, ...rest] = rederiveFailed();
      expect(rest).toEqual([]);
      expect(warning).toMatchObject({ subject: "c_mat", severity: "warn" });
      expect(warning.message).toContain("could not be derived again");
      expect(warning.message).toMatch(/\bt\b/);
   });

   it("clears the warning once a re-derivation succeeds", async () => {
      await f.warehouse.runSQL(
         "CREATE TABLE t AS SELECT cat, amt::DOUBLE AS amt FROM (VALUES ('a', 1), ('b', 5)) AS x(cat, amt)",
      );
      f.pkg.refreshBuildPlan = refresh;
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(true);
      expect(rederiveFailed()).toEqual([]);
      expect(await f.plannedAddress()).not.toBe(f.loaded);
   });
});
