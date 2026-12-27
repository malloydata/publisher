// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run that finds a source compiling to another address than the one it
 * was dispatched for (`definition_changed`: an upstream column was retyped
 * since the plan was derived) re-derives the package's served build plan
 * before it settles. The next read of the plan names the address the source
 * compiles to now, and a run dispatched at it builds. Re-derivations are one
 * at a time per package, with one follow-up for a report that joined and was
 * missed; a failed one keeps the plan in force, warns on the package, and is
 * not tried again for the same addresses until a backoff. A published
 * version plans from its input contract, so its address does not move. End to end through a real
 * Environment and MaterializationService on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { Connection } from "@malloydata/malloy";
import { logger } from "../../src/logger";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { readUpstreamSchemas } from "../../src/service/materialization";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import {
   DEFINITION_REPLAN_BACKOFF_MS,
   type Package,
} from "../../src/service/package/package";
import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { failedWorkerPlan } from "../../src/test_helpers/materialization_test_fixtures";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";

const C_MAT =
   "source: c_mat is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }";
const D_MAT =
   "source: d_mat is warehouse.table('u') -> { group_by: cat; aggregate: total is amt.sum() }";
const MODEL = `##! experimental { persistence }
#(materialize)
${C_MAT}
`;
const TWO_SOURCES = `${MODEL}#(materialize)
${D_MAT}
`;

const table = (name: string, type: string) =>
   `CREATE TABLE ${name} AS SELECT cat, amt::${type} AS amt FROM (VALUES ('a', 1), ('b', 5)) AS x(cat, amt)`;

type RunManifest = {
   entries?: Record<string, { physicalTableName?: string; error?: string }>;
   failures?: Record<string, { code?: string; retryable?: boolean }>;
} | null;

/** One package on a fresh environment and repository, its sources planned. */
interface Fixture {
   env: Environment;
   pkg: Package;
   warehouse: Connection;
   /** The address the plan named at load for `source` (c_mat by default). */
   loaded: string;
   loadedOf(source: string): string;
   /** The address the plan the host reads names for `source` now. */
   plannedAddress(source?: string): Promise<string>;
   /** A host's run of c_mat at `address` into `table`, settled. */
   run(address: string, table: string): Promise<Materialization>;
   /** A standalone run of the package, settled and rebound. */
   autoRun(): Promise<Materialization>;
   /** The package's file as it is on disk. */
   modelText(): string;
   query(malloy: string): Promise<string | undefined>;
   close(): Promise<void>;
}

async function fixture(
   options: { model?: string; seed?: string[]; versioned?: boolean } = {},
): Promise<Fixture> {
   const {
      model = MODEL,
      seed = [table("t", "INTEGER")],
      versioned = false,
   } = options;
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "definition-changed-replan-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   const source = versioned
      ? path.join(root, "source")
      : path.join(envPath, PKG);
   writePackageFiles(
      source,
      { "m.malloy": model },
      {
         manifest: {
            name: PKG,
            description: "fixture",
            ...(versioned ? { version: VERSION } : {}),
         },
      },
   );
   const db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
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
   for (const sql of seed) await warehouse.runSQL(sql);
   if (versioned) {
      // As EnvironmentStore.bindVersionRegistry wires a versioned environment.
      env.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
      });
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(source, stagingPath, { recursive: true });
         },
         { sourceLocation: source, promotion: "on-publish" },
      );
   } else {
      await env.addPackage(PKG);
   }
   const pkg = await env.getPackage(
      parsePackageName(PKG),
      false,
      versioned ? { versionId: VersionRef.parse(VERSION) } : {},
   );
   const service: MaterializationService = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const loadedPlan = pkg.getBuildPlan()!.sources;
   const entryOf = (name: string) =>
      Object.entries(loadedPlan).find(([, s]) => s.name === name)!;
   // A run reads the table from its catalog again, as a run on a copy
   // loaded before the change does once it has read the table anew. A
   // published version reads none: its contract holds them.
   const connection = (name: string) => pkg.getMalloyConnection(name);
   if (!versioned) {
      (
         pkg as unknown as {
            readUpstreamSchemas: (tables: never[], use: string) => unknown;
         }
      ).readUpstreamSchemas = (tables) =>
         readUpstreamSchemas({ tables, connection, refresh: true });
   }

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
            // A run rebinds after its final status; done once the service
            // stops tracking it.
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };
   const version = versioned ? { version: VERSION } : {};
   return {
      env,
      pkg,
      warehouse,
      loaded: entryOf("c_mat")[1].sourceEntityId,
      loadedOf: (name) => entryOf(name)[1].sourceEntityId,
      async plannedAddress(name = "c_mat") {
         // What `GET …/build-plan` reads.
         await pkg.whenBuildPlanCurrent();
         expect(pkg.isBuildPlanUnavailable()).toBe(false);
         return Object.values(pkg.getBuildPlan().sources).find(
            (s) => s.name === name,
         )!.sourceEntityId;
      },
      async run(address, physicalTableName) {
         const created = await service.createMaterialization(ENV, PKG, {
            ...version,
            buildInstructions: [
               {
                  sourceEntityId: address,
                  sourceID: entryOf("c_mat")[0],
                  materializedTableId: `mt-${physicalTableName}`,
                  physicalTableName,
                  generation: 1,
                  realization: "COPY",
               },
            ],
         } as never);
         return settle(created.id);
      },
      async autoRun() {
         const created = await service.createMaterialization(
            ENV,
            PKG,
            version as never,
         );
         return settle(created.id);
      },
      modelText: () =>
         fs.readFileSync(path.join(pkg.getPackagePath(), "m.malloy"), "utf8"),
      async query(malloy) {
         const result = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: malloy } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         return result.servedFrom ?? undefined;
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

/** Count `pkg`'s plan re-derivations, running `around` each one's inside. */
function countRefreshes(
   pkg: Package,
   around: (
      refresh: () => Promise<boolean>,
      call: number,
   ) => Promise<boolean> = (refresh) => refresh(),
): { count: () => number; restore: () => void } {
   const original = pkg.refreshBuildPlan;
   const bound = original.bind(pkg);
   let calls = 0;
   pkg.refreshBuildPlan = (options) => {
      calls++;
      return around(() => bound(options), calls);
   };
   return {
      count: () => calls,
      restore: () => {
         pkg.refreshBuildPlan = original;
      },
   };
}

let restore: () => void;

beforeAll(async () => {
   restore = installSettings({
      env: {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         // Each case moves an address by changing a column's type, which an
         // enforced binding check refuses as drift (docs/inputs.md): these
         // cases are about the re-plan, so the check observes.
         PUBLISHER_REFUSE_ON_DRIFT: "false",
      },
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
   let refreshes: ReturnType<typeof countRefreshes>;

   beforeAll(async () => {
      f = await fixture();
      refreshes = countRefreshes(f.pkg);
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
   }, 300_000);

   afterAll(async () => {
      refreshes?.restore();
      await f?.close();
   });

   it("re-derives once for two reports at once", async () => {
      const both = await Promise.all([
         f.pkg.replanWhereDefinitionChanged([f.loaded]),
         f.pkg.replanWhereDefinitionChanged([f.loaded]),
      ]);
      expect(both).toEqual([true, true]);
      expect(refreshes.count()).toBe(1);
      expect(await f.plannedAddress()).not.toBe(f.loaded);
   });

   it("re-derives nothing for a later report of an address the plan no longer names", async () => {
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      expect(refreshes.count()).toBe(1);
      // Nor can a host dispatch it any more: the plan refuses it up front.
      await expect(f.run(f.loaded, "c_mat_t3")).rejects.toThrow(
         "unknown sourceEntityId",
      );
      expect(refreshes.count()).toBe(1);
   });
});

describe("a report that joins a re-derivation and is missed by it", () => {
   let f: Fixture;
   let refreshes: ReturnType<typeof countRefreshes>;
   let results: boolean[];

   beforeAll(async () => {
      f = await fixture({
         model: TWO_SOURCES,
         seed: [table("t", "INTEGER"), table("u", "INTEGER")],
      });
      // u changes after the first re-derivation has read the warehouse.
      refreshes = countRefreshes(f.pkg, async (refresh, call) => {
         const derived = await refresh();
         if (call === 1) {
            await f.warehouse.runSQL(
               "ALTER TABLE u ALTER COLUMN amt TYPE DOUBLE",
            );
         }
         return derived;
      });
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      results = await Promise.all([
         f.pkg.replanWhereDefinitionChanged([f.loadedOf("c_mat")]),
         f.pkg.replanWhereDefinitionChanged([f.loadedOf("d_mat")]),
      ]);
   }, 300_000);

   afterAll(async () => {
      refreshes?.restore();
      await f?.close();
   });

   it("is re-derived once more after the one it joined", async () => {
      expect(results).toEqual([true, true]);
      expect(refreshes.count()).toBe(2);
      expect(await f.plannedAddress("c_mat")).not.toBe(f.loadedOf("c_mat"));
      expect(await f.plannedAddress("d_mat")).not.toBe(f.loadedOf("d_mat"));
   });
});

describe("a failed re-derivation after a moved address", () => {
   let f: Fixture;
   let run: Materialization;
   let afterRun: string;
   let warn: ReturnType<typeof spyOn<typeof logger, "warn">>;
   let refreshes: ReturnType<typeof countRefreshes>;
   let now: ReturnType<typeof spyOn<DateConstructor, "now">>;
   let clock = Date.now();
   const rederiveFailed = () =>
      (f.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "materialization-plan-rederive-failed",
      );

   beforeAll(async () => {
      warn = spyOn(logger, "warn");
      f = await fixture();
      // The upstream cannot be read by the time the plan is derived again.
      refreshes = countRefreshes(f.pkg, async (refresh) => {
         await f.warehouse.runSQL("DROP TABLE IF EXISTS t");
         return refresh();
      });
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      warn.mockClear();
      // The backoff reads this clock, which only the tests below move.
      clock = Date.now();
      now = spyOn(Date, "now").mockImplementation(() => clock);
      run = await f.run(f.loaded, "c_mat_t1");
      afterRun = await f.plannedAddress();
   }, 300_000);

   afterAll(async () => {
      now?.mockRestore();
      warn?.mockRestore();
      refreshes?.restore();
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

   it("does not try the same addresses again until its backoff has passed, doubling it", async () => {
      expect(refreshes.count()).toBe(1);
      clock += DEFINITION_REPLAN_BACKOFF_MS - 1;
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      expect(refreshes.count()).toBe(1);
      clock += 1;
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      expect(refreshes.count()).toBe(2);
      // The second failure in a row waits twice as long.
      clock += DEFINITION_REPLAN_BACKOFF_MS;
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      expect(refreshes.count()).toBe(2);
      expect(rederiveFailed()).toHaveLength(1);
   });

   it("clears the warning once a re-derivation succeeds", async () => {
      refreshes.restore();
      await f.warehouse.runSQL(table("t", "DOUBLE"));
      clock += DEFINITION_REPLAN_BACKOFF_MS;
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(true);
      expect(rederiveFailed()).toEqual([]);
      expect(await f.plannedAddress()).not.toBe(f.loaded);
   });
});

describe("a re-derivation that fails on a DuckDB FATAL error", () => {
   let f: Fixture;
   let restorePlan: () => void;

   beforeAll(async () => {
      f = await fixture();
      // The plan compute fails as a DuckDB instance that kept running past a
      // FATAL error leaves it: DuckDB's text, quoting a path and a value.
      const plan = (
         f.pkg as unknown as {
            mz: {
               plan: {
                  refresh: (
                     derive: () => Promise<unknown>,
                     options?: object,
                  ) => Promise<boolean>;
               };
            };
         }
      ).mz.plan;
      const original = plan.refresh;
      plan.refresh = (_derive, options) =>
         original.call(
            plan,
            async () =>
               failedWorkerPlan(
                  "FATAL Error: failed to read '/srv/private/t.parquet' at value 'hunter2'",
               ),
            options,
         );
      restorePlan = () => {
         plan.refresh = original;
      };
   }, 300_000);

   afterAll(async () => {
      restorePlan?.();
      await f?.close();
   });

   it("warns on the package in fixed words, never DuckDB's text (#2379)", async () => {
      expect(await f.pkg.replanWhereDefinitionChanged([f.loaded])).toBe(false);
      const [warning, ...rest] = (
         f.pkg.getPackageMetadata().warnings ?? []
      ).filter((w) => w.code === "materialization-plan-rederive-failed");
      expect(rest).toEqual([]);
      expect(warning.message).toContain(
         "could not be derived again: FATAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged. The plan in force keeps serving",
      );
      expect(warning.message).not.toContain("hunter2");
      expect(warning.message).not.toContain("/srv/private");
   });
});

describe("a published version whose upstream table was retyped", () => {
   let f: Fixture;
   let filesBefore: string;
   let packageBefore: Package;
   let first: Materialization;
   let afterFirst: string;
   let built: Materialization;
   let servedFrom: string | undefined;

   beforeAll(async () => {
      f = await fixture({ versioned: true });
      filesBefore = f.modelText();
      packageBefore = f.pkg;
      await f.warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      // Its own run first: once a host has built the version, it has none.
      built = await f.autoRun();
      servedFrom = await f.query(
         "run: c_mat -> { group_by: cat; aggregate: s is total.sum() }",
      );
      first = await f.run(f.loaded, "c_mat_t1");
      afterFirst = await f.plannedAddress();
   }, 300_000);

   afterAll(async () => {
      await f?.close();
   });

   it("builds the run at the address it was dispatched at, its plan as it was", async () => {
      expect(failureCodes(first)).toEqual({});
      expect(
         (first.manifest as RunManifest)?.entries?.[f.loaded]
            ?.physicalTableName,
      ).toBe("c_mat_t1");
      expect(afterFirst).toBe(f.loaded);
      // The same loaded copy, its files as published.
      expect(
         await f.env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(VERSION),
         }),
      ).toBe(packageBefore);
      expect(f.modelText()).toBe(filesBefore);
   });

   it("serves the table a run of its own builds there", () => {
      expect(failureCodes(built)).toEqual({});
      expect(
         (built.manifest as RunManifest)?.entries?.[f.loaded]?.error,
      ).toBeUndefined();
      expect(
         Object.keys((built.manifest as RunManifest)?.entries ?? {}),
      ).toContain(f.loaded);
      expect(servedFrom).toBe("database");
   });
});
