// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../../../logger";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import {
   INTERRUPTED_RUN_ERROR,
   LEASE_EXPIRED_RUN_ERROR,
   type Materialization,
   type ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import {
   createRunLeasePolicy,
   LEASE_VALIDITY_MS,
   type RunLeasePolicy,
} from "../../../storage/duckdb/run_lease";
import {
   failInterruptedMaterializations,
   LEASE_SWEEP_INTERVAL_MS,
   StorageManager,
} from "../../../storage/StorageManager";
import { contractFor } from "../../../test_helpers/contract_fixture";
import {
   createMocks,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../../test_helpers/materialization_test_fixtures";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../../test_helpers/metrics_harness";
import { autoRunTableName } from "../../../test_helpers/readable_table_name";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { Environment } from "../../environment/environment";
import { VersionRef } from "../../core/identity";
import { runStoreBindingResolverFor } from "./run_history";
import { VersionService } from "../../versions/version_service";
import { BindingLifecycle } from "../binding_lifecycle";
import { BuildCancelledError } from "../domain/build_cancelled";
import type { FreshnessManifest, ObservedColumns } from "../domain/types";
import { PlanLifecycle } from "../plan_lifecycle";
import type { Snapshot } from "../domain/binding";
import {
   MaterializationService,
   type RunCollaboratorOverrides,
} from "./materialization_service";
import { TableClaims } from "./table_claims";
import { assertNoOwnedNameHeld, LockOrderError } from "./table_ownership";

/**
 * Characterization of the run layer as it behaves today, for the refactor
 * that moves sweeps into the run lifecycle and folds the per-run registries:
 *
 * - a swept run (lease expired, or interrupted by a restart): FAILED with
 *   its sweep's error, visible in the run history, counted in
 *   `publisher_materialization_runs_total` as `outcome="swept"` with a
 *   `materialization.run.finished`, and its tables left in place;
 * - the lock order package -> version -> table -> owned-name;
 * - `holdBindingState` / `releaseBindingState`;
 * - the tables other runs of the package are writing (`inFlightElsewhere`)
 *   handed to a retired run's reclaim;
 * - two overlapping bind commits, run one after the other.
 *
 * Where a refactor changes one of these on purpose, it changes the pin with it.
 */

const RUNS_TOTAL = "publisher_materialization_runs_total";

/** A lease policy on a clock the spec moves. */
function policyAt(
   clock: { ms: number },
   overrides: Partial<RunLeasePolicy> = {},
): RunLeasePolicy {
   return createRunLeasePolicy({
      hostname: "host-a",
      pid: 100,
      bootId: "boot-1",
      now: () => clock.ms,
      ...overrides,
   });
}

/** The `materialization.run.finished` events logged at any level. */
function finishedEvents(spies: ReturnType<typeof spyOn>[]): unknown[] {
   return spies
      .flatMap((s) => s.mock.calls as unknown[][])
      .filter((args) => args[0] === "materialization.run.finished");
}

describe("a swept run", () => {
   let dir: string;
   let dbPath: string;
   const managers: StorageManager[] = [];
   let harness: MetricsHarness;
   let logs: ReturnType<typeof spyOn>[];

   beforeEach(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "run-char-"));
      dbPath = path.join(dir, "publisher.db");
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      logs = [
         spyOn(logger, "info").mockImplementation(() => undefined as never),
         spyOn(logger, "warn").mockImplementation(() => undefined as never),
         spyOn(logger, "error").mockImplementation(() => undefined as never),
      ];
   });

   afterEach(async () => {
      for (const s of logs) s.mockRestore();
      for (const m of managers.splice(0)) await m.close();
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   async function open(policy: RunLeasePolicy) {
      let fn: (() => Promise<void>) | undefined;
      const manager = new StorageManager(
         { type: "duckdb", duckdb: { path: dbPath } },
         {
            policy,
            every: (ms, f) => {
               expect(ms).toBe(LEASE_SWEEP_INTERVAL_MS);
               fn = f;
               return () => {
                  fn = undefined;
               };
            },
         },
      );
      managers.push(manager);
      await manager.initialize();
      // As a server does: the run layer listens for the runs a sweep settles.
      new MaterializationService({
         storageManager: manager,
         getEnvironment: async () => {
            throw new Error("not used");
         },
         getLoadedEnvironments: () => [],
      } as never);
      return {
         manager,
         // Resolves once the tick has settled: nothing waits on a guess.
         tick: async () => {
            await fn?.();
         },
      };
   }

   async function newEnvironment(manager: StorageManager): Promise<string> {
      const env = await manager.getRepository().createEnvironment({
         name: "env",
         path: "/tmp/env",
         description: undefined,
         metadata: undefined,
      } as never);
      return env.id;
   }

   it("lease expired: FAILED with the lease error, in the history, its metadata kept; counted in runs_total as swept, with a run.finished", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager, tick } = await open(policyAt(clock));
      const repo = manager.getRepository();
      const envId = await newEnvironment(manager);
      const hung = await repo.createMaterialization(envId, "pkg", "PENDING", {
         mode: "auto",
         writesTables: ["orders_t"],
      });

      clock.ms += LEASE_VALIDITY_MS + 1_000;
      await tick();

      const swept = (await repo.getMaterializationById(hung.id))!;
      expect(swept.status).toBe("FAILED");
      expect(swept.error).toBe(LEASE_EXPIRED_RUN_ERROR);
      expect(swept.completedAt).not.toBeNull();
      expect(swept.metadata?.writesTables).toEqual(["orders_t"]);
      const history = await repo.listRunHistory!(envId, "pkg");
      expect(history.find((r) => r.id === hung.id)?.status).toBe("FAILED");

      expect(
         await harness.collectCounter(RUNS_TOTAL, {
            mode: "auto",
            outcome: "swept",
         }),
      ).toBe(1);
      expect(await harness.collectCounter(RUNS_TOTAL)).toBe(1);
      expect(finishedEvents(logs)).toEqual([
         [
            "materialization.run.finished",
            expect.objectContaining({
               runId: hung.id,
               packageName: "pkg",
               mode: "auto",
               outcome: "swept",
            }),
         ],
      ]);
      const warned = (logs[1].mock.calls as unknown[][]).find(
         (c) => c[0] === "Marked a materialization FAILED: its lease expired",
      );
      expect(warned?.[1]).toMatchObject({
         runId: hung.id,
         packageName: "pkg",
         writesTables: ["orders_t"],
      });
   });

   it("restart-interrupted: FAILED with the interrupted error at the next open, and counted as swept once the run layer listens", async () => {
      const first = await open(policyAt({ ms: Date.now() }));
      const envId = await newEnvironment(first.manager);
      const left = await first.manager
         .getRepository()
         .createMaterialization(envId, "pkg", "PENDING", { mode: "auto" });
      await first.manager.close();
      managers.splice(managers.indexOf(first.manager), 1);

      const second = await open(
         policyAt({ ms: Date.now() }, { bootId: "boot-2" }),
      );
      const swept = (await second.manager
         .getRepository()
         .getMaterializationById(left.id))!;
      expect(swept.status).toBe("FAILED");
      expect(swept.error).toBe(INTERRUPTED_RUN_ERROR);

      // The open sweep ran before the run layer listened: it is held for it.
      expect(
         await harness.collectCounter(RUNS_TOTAL, {
            mode: "auto",
            outcome: "swept",
         }),
      ).toBe(1);
      expect(finishedEvents(logs)).toHaveLength(1);
   });

   it("does not count a listener that throws as a failed sweep", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager, tick } = await open(policyAt(clock));
      manager.onRunsSwept(() => {
         throw new Error("listener broke");
      });
      const envId = await newEnvironment(manager);
      await manager
         .getRepository()
         .createMaterialization(envId, "pkg", "PENDING", { mode: "auto" });
      clock.ms += LEASE_VALIDITY_MS + 1_000;
      await tick();
      expect(
         await harness.collectCounter(
            "publisher_interrupted_run_sweep_failures_total",
         ),
      ).toBe(0);
      const warned = (logs[1].mock.calls as unknown[][]).find(
         (c) => c[0] === "Could not record the runs a sweep settled",
      );
      expect(warned?.[1]).toEqual({ code: expect.any(String) });
   });

   it("counts nothing while no run layer listens, and hands the held runs over once one does", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const manager = new StorageManager(
         { type: "duckdb", duckdb: { path: dbPath } },
         { policy: policyAt(clock), every: () => () => undefined },
      );
      managers.push(manager);
      await manager.initialize();
      const envId = await newEnvironment(manager);
      await manager
         .getRepository()
         .createMaterialization(envId, "pkg", "PENDING", {
            mode: "orchestrated",
         });
      await manager.close();
      managers.splice(managers.indexOf(manager), 1);

      const reopened = new StorageManager(
         { type: "duckdb", duckdb: { path: dbPath } },
         {
            policy: policyAt(clock, { bootId: "boot-2" }),
            every: () => () => undefined,
         },
      );
      managers.push(reopened);
      await reopened.initialize();
      expect(await harness.collectCounter(RUNS_TOTAL)).toBe(0);
      const heard: string[] = [];
      reopened.onRunsSwept((runs) => heard.push(...runs.map((r) => r.id)));
      expect(heard).toHaveLength(1);
   });
});

// ---------------------------------------------------------------------------
// Over a real Environment with published versions, as the reclaim and
// versions specs build one.
// ---------------------------------------------------------------------------

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";

const versionTable = (version: string) =>
   autoRunTableName(ENV, PKG, "summary", {
      modelPath: "model.malloy",
      version,
      prefix: "summary",
   });
const TABLE_V1 = versionTable("1.0.0");
const TABLE_V2 = versionTable("2.0.0");

describe("over a real environment", () => {
   let root: string;
   let envPath: string;
   let sourcesPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let reclaims: Promise<void>[] = [];
   const environments: Environment[] = [];
   let restoreSettings: () => void;

   function writePackage(version: string, answer: number): string {
      const dir = path.join(sourcesPath, `${version}-${answer}`);
      writePackageFiles(
         dir,
         {
            "model.malloy": [
               "##! experimental.persistence",
               `source: base is warehouse.sql("SELECT ${answer} AS answer")`,
               '#(materialize) name="summary"',
               "source: summary is base -> { group_by: answer }",
               "",
            ].join("\n"),
         },
         {
            manifest: {
               name: PKG,
               version,
               materialization: { scope: "version" },
            },
         },
      );
      return dir;
   }

   async function newEnvironment(): Promise<Environment> {
      const created = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      environments.push(created);
      created.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
      });
      created.setRunStoreBindingResolver(
         runStoreBindingResolverFor(repo, ENV_ID),
      );
      return created;
   }

   function newService(
      collaborators: RunCollaboratorOverrides = {},
   ): MaterializationService {
      const created = serviceOverEnvironment(
         () => repo,
         () => env,
         collaborators,
      );
      env.setVersionDeletedHook((packageName, versionId) => {
         reclaims.push(
            created.reclaimer.cleanUpDeletedVersion(
               ENV,
               packageName,
               versionId,
            ),
         );
      });
      return created;
   }

   async function publish(version: string, answer: number) {
      const location = writePackage(version, answer);
      return env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         { sourceLocation: location, promotion: "on-publish" },
      );
   }

   async function settled(id: string): Promise<Materialization> {
      const deadline = Date.now() + 60_000;
      const running = (
         service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         }
      ).runningAbortControllers;
      for (;;) {
         const m = await repo.getMaterializationById(id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            while (running.has(id)) {
               if (Date.now() > deadline)
                  throw new Error(`run ${id} never ended`);
               await new Promise((r) => setTimeout(r, 10));
            }
            return (await repo.getMaterializationById(id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error(`run ${id} never settled`);
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   async function warehouseTables(): Promise<string[]> {
      const connection = await env.getMalloyConnection("warehouse");
      const result = await connection.runSQL(
         "SELECT table_name FROM information_schema.tables ORDER BY table_name",
      );
      return (result.rows as Record<string, unknown>[]).map((r) =>
         String(r.table_name),
      );
   }

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      ({ root, envPath, db, repo } = await openTempStorage("run-char-env-", {
         id: ENV_ID,
         name: ENV,
      }));
      sourcesPath = path.join(root, "sources");
      reclaims = [];
      env = await newEnvironment();
      service = newService();
   });

   afterEach(async () => {
      for (const e of environments.splice(0)) {
         await e.closeAllConnections().catch(() => undefined);
      }
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   describe("a swept run's tables", () => {
      it("are left in the warehouse: the sweep reclaims nothing", async () => {
         await publish("1.0.0", 1);
         const warehouse = await env.getMalloyConnection("warehouse");
         await warehouse.runSQL(
            `CREATE TABLE ${TABLE_V1} AS SELECT 1 AS answer`,
         );
         const left = await repo.createMaterialization(
            ENV_ID,
            PKG,
            "PENDING",
            { scope: "version", mode: "auto", writesTables: [TABLE_V1] },
            { version: "1.0.0", lockVersion: "1.0.0" },
         );

         // As the next process's open sweep settles it.
         await failInterruptedMaterializations(
            db,
            createRunLeasePolicy({ bootId: "a-later-boot" }),
         );

         const swept = (await repo.getMaterializationById(left.id))!;
         expect(swept.status).toBe("FAILED");
         expect(swept.error).toBe(INTERRUPTED_RUN_ERROR);
         expect(await warehouseTables()).toEqual([TABLE_V1]);
      });
   });

   describe("the lock order", () => {
      /** The locks held now, outermost first. */
      let held: string[];
      let spies: { mockRestore(): void }[];

      function track<T extends object>(
         proto: T,
         method: keyof T & string,
         label: string,
      ) {
         const original = proto[method] as unknown as (
            ...args: unknown[]
         ) => Promise<unknown>;
         const fnIndex = (args: unknown[]) =>
            args.findIndex((a) => typeof a === "function");
         spies.push(
            spyOn(proto, method as never).mockImplementation(function (
               this: unknown,
               ...args: unknown[]
            ) {
               const i = fnIndex(args);
               const fn = args[i] as () => Promise<unknown>;
               args[i] = async () => {
                  held.push(label);
                  try {
                     return await fn();
                  } finally {
                     held.splice(held.lastIndexOf(label), 1);
                  }
               };
               return original.apply(this, args);
            } as never),
         );
      }

      beforeEach(() => {
         held = [];
         spies = [];
         track(Environment.prototype, "withPackageLock", "package");
         track(VersionService.prototype, "withVersionLock", "version");
         track(TableClaims.prototype, "withTableLock", "table");
      });

      afterEach(() => {
         for (const s of spies) s.mockRestore();
      });

      it("a version's run starts under its version lock, then the package's table lock", async () => {
         await publish("1.0.0", 1);
         let atCreate: string[] | undefined;
         const create = repo.createMaterialization.bind(repo);
         const spy = spyOn(repo, "createMaterialization").mockImplementation(
            async (...args: Parameters<typeof repo.createMaterialization>) => {
               atCreate ??= [...held];
               return create(...args);
            },
         );
         try {
            const run = await service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            });
            await settled(run.id);
         } finally {
            spy.mockRestore();
         }
         expect(atCreate).toEqual(["version", "table"]);
      });

      it("a caller's drop decides under the package lock, then the table lock, then the owned-name lock", async () => {
         await publish("1.0.0", 1);
         let atRead: { held: string[]; ownedName: boolean } | undefined;
         const list = repo.listRunHistory!.bind(repo);
         const spy = spyOn(repo, "listRunHistory").mockImplementation(
            async (
               ...args: Parameters<NonNullable<typeof repo.listRunHistory>>
            ) => {
               if (held.includes("table") && atRead === undefined) {
                  let ownedName = false;
                  try {
                     assertNoOwnedNameHeld("probe");
                  } catch (e) {
                     ownedName = e instanceof LockOrderError;
                  }
                  atRead = { held: [...held], ownedName };
               }
               return list(...args);
            },
         );
         try {
            await service
               .dropMaterializedTable(ENV, PKG, "warehouse", "no_such_table", {
                  versionId: VersionRef.parse("1.0.0"),
               })
               .catch(() => undefined);
         } finally {
            spy.mockRestore();
         }
         expect(atRead).toEqual({
            held: ["package", "table"],
            ownedName: true,
         });
      });
   });

   describe("a retired run's reclaim, beside a concurrent run of the package", () => {
      it("is handed the tables the package's other runs in this process started writing, not its own", async () => {
         await publish("1.0.0", 1);
         await publish("2.0.0", 2);
         let release!: () => void;
         const gate = new Promise<void>((r) => (release = r));
         const started: string[] = [];
         let bothStarted!: () => void;
         const both = new Promise<void>((r) => (bothStarted = r));
         service = newService((real) => ({
            buildOneSource: async (options) => {
               const table = options.instruction.physicalTableName;
               started.push(table);
               if (started.length === 2) bothStarted();
               if (table === TABLE_V1) {
                  // Stops at its package's abort.
                  const signal = options.signal!;
                  await new Promise<void>((_, reject) => {
                     if (signal.aborted) reject(new BuildCancelledError());
                     signal.addEventListener("abort", () =>
                        reject(new BuildCancelledError()),
                     );
                  });
               }
               // Still writing when the abort lands, until the spec lets go.
               await gate;
               return real.buildOneSource(options);
            },
         }));
         const requests: Parameters<
            MaterializationService["reclaimer"]["reclaimRetiredRunTables"]
         >[0][] = [];
         const reclaim = service.reclaimer.reclaimRetiredRunTables.bind(
            service.reclaimer,
         );
         const spy = spyOn(
            service.reclaimer,
            "reclaimRetiredRunTables",
         ).mockImplementation(async (request) => {
            requests.push(request);
            return reclaim(request);
         });
         try {
            const v1 = await service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            });
            const v2 = await service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("2.0.0"),
            });
            await both;
            expect(started.sort()).toEqual([TABLE_V1, TABLE_V2].sort());

            // The package retires: both runs are aborted; 1.0.0's stops at
            // once while 2.0.0's build is still writing.
            await service.abortPackageRuns(ENV, PKG, 0);
            expect((await settled(v1.id)).status).toBe("CANCELLED");
            expect(requests.map((r) => r.runId)).toEqual([v1.id]);
            expect(requests[0].targets.map((t) => t.physicalTableName)).toEqual(
               [TABLE_V1],
            );
            expect(requests[0].inFlightElsewhere).toEqual([TABLE_V2]);

            release();
            await settled(v2.id);
            const own = requests.find((r) => r.runId === v2.id);
            if (own) expect(own.inFlightElsewhere).toEqual([]);
         } finally {
            spy.mockRestore();
            release();
         }
      });
   });
});

// ---------------------------------------------------------------------------
// The binding lifecycle on its own.
// ---------------------------------------------------------------------------

const ADDRESS = "build-orders";
const COLUMNS = [{ name: "id", type: "INTEGER" }];
const READ: ObservedColumns = { dialect: "duckdb", columns: COLUMNS };

const database = (tableName: string): FreshnessManifest =>
   ({
      [ADDRESS]: {
         tableName,
         connectionName: "duckdb",
         contract: contractFor(),
         schema: COLUMNS,
      },
   }) as unknown as FreshnessManifest;

/** A model whose served-copy compile waits on the gate the spec hands it. */
function gatedModel() {
   const compiles: { snapshot: Snapshot; release: () => void }[] = [];
   const model = {
      setStringCapabilityReader: () => undefined,
      setScopeFactsRecorder: () => undefined,
      setServedCopyContext: () => undefined,
      refreshStringCapabilities: async () => undefined,
      servedCopyStale: () => false,
      persistedViewBuilds: () => [],
      getModelDef: () => ({ contents: {}, exports: [] }),
      recordScopeFactsOver: async () => undefined,
      prepareServedCopyOver: (snapshot: Snapshot) =>
         new Promise<void>((release) => {
            compiles.push({ snapshot, release });
         }),
   };
   return { model, compiles };
}

async function lifecycle(models: Map<string, unknown> = new Map()) {
   const held: { binding?: BindingLifecycle } = {};
   const plan = new PlanLifecycle(
      {
         packageName: () => "pkg",
         versionId: () => undefined,
         metadata: () => ({}) as never,
         buildPlanPackage: {} as never,
      },
      () => held.binding?.publish(),
   );
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const binding = new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => models as never,
         packagePath: () => "/pkg",
         malloyConfig: () => ({}) as never,
      },
      plan,
      mode: () => "local",
      columns: {
         readDatabase: async (entries) =>
            new Map(Object.keys(entries).map((id) => [id, READ])),
      },
   });
   held.binding = binding;
   return binding;
}

async function settle(): Promise<void> {
   for (let i = 0; i < 200; i++) await Promise.resolve();
   await new Promise((r) => setTimeout(r, 0));
}

describe("holdBindingState / releaseBindingState", () => {
   it("reports the held state over a bind that lands while held, and the bound state once released", async () => {
      const b = await lifecycle();
      const before = b.bindingState();
      expect(before).toEqual({
         manifestBindingStatus: "unbound",
         manifestEntryCount: 0,
         boundManifestUri: null,
         boundManifestDigest: null,
      });
      b.holdBindingState(before);
      await b.bindCompiled({
         database: database("orders_t"),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
      });
      b.markManifestBound("gs://bucket/manifest.json", "abc");
      expect(b.bindingState()).toEqual(before);

      b.releaseBindingState();
      expect(b.bindingState()).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestUri: "gs://bucket/manifest.json",
         boundManifestDigest: "abc",
      });
   });

   it("a held state wins over the state a compiling commit reports", async () => {
      const { model, compiles } = gatedModel();
      const b = await lifecycle(new Map([["m.malloy", model]]));
      b.markManifestBound("gs://bucket/old.json", "old");
      const held = {
         manifestBindingStatus: "bind_failed" as const,
         manifestEntryCount: 7,
         boundManifestUri: "gs://held",
         boundManifestDigest: "held",
      };
      b.holdBindingState(held);
      const commit = b.bindCompiled({
         database: database("orders_t"),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
      });
      await settle();
      expect(compiles).toHaveLength(1);
      expect(b.bindingState()).toEqual(held);
      b.releaseBindingState();
      // Released mid-commit: the state from before the commit.
      expect(b.bindingState()).toMatchObject({
         boundManifestUri: "gs://bucket/old.json",
      });
      compiles[0].release();
      await commit;
   });
});

describe("two overlapping bind commits", () => {
   it("run one after the other: the second compiles only after the first is done, and the later bind is what is served", async () => {
      const { model, compiles } = gatedModel();
      const b = await lifecycle(new Map([["m.malloy", model]]));
      // Each a reload's bind (`models: "installed"`), so each compiles
      // every model's served copy.
      const bind = (table: string) =>
         b.bindCompiled({
            database: database(table),
            databaseAsGiven: true,
            observed: new Map([[ADDRESS, READ]]),
            models: "installed",
         });

      const first = bind("orders_a");
      await settle();
      const second = bind("orders_b");
      await settle();
      // The first is compiling; the second waits for it, and queries read
      // what was bound before either.
      expect(compiles).toHaveLength(1);
      expect(b.servedDatabaseEntries()).toBeUndefined();
      // The bound data's identity is what queries read: none yet.
      expect(b.boundDataIdentities().get(ADDRESS)).toBeUndefined();
      expect(b.hasUnreadDatabaseTables()).toBe(true);

      compiles[0].release();
      await first;
      await settle();
      expect(compiles).toHaveLength(2);
      // The second's compile sees the first's tables as served.
      expect(b.servedDatabaseEntries()?.[ADDRESS]?.tableName).toBe("orders_a");
      // While the second compiles, the identity is still the first's: a
      // value read keyed on it never reads older tables than it names.
      expect(b.boundDataIdentities().get(ADDRESS)).toContain("orders_a");
      expect(
         Object.values(compiles[1].snapshot.entries).map(
            (e) => (e as { tableName: string }).tableName,
         ),
      ).toEqual(["orders_b"]);

      compiles[1].release();
      await second;
      expect(b.servedDatabaseEntries()?.[ADDRESS]?.tableName).toBe("orders_b");
      expect(b.boundDataIdentities().get(ADDRESS)).toContain("orders_b");
      expect(b.hasUnreadDatabaseTables()).toBe(false);
   });

   it("a bind changes a table's identity exactly when it binds another build or other data", async () => {
      const { model, compiles } = gatedModel();
      const b = await lifecycle(new Map([["m.malloy", model]]));
      const bind = async (more: Record<string, unknown>) => {
         const db = database("orders_t");
         Object.assign(db[ADDRESS], more);
         const commit = b.bindCompiled({
            database: db,
            databaseAsGiven: true,
            observed: new Map([[ADDRESS, READ]]),
            models: "installed",
         });
         await settle();
         compiles.at(-1)?.release();
         await commit;
         return b.boundDataIdentities().get(ADDRESS);
      };
      const at = {
         builtAddress: ADDRESS,
         dataAsOf: "2026-11-01T00:00:00.000Z",
      };
      const first = await bind({
         ...at,
         generation: 2,
         builtAt: "2026-11-01T00:00:00.000Z",
      });
      expect(
         await bind({
            ...at,
            generation: 2,
            builtAt: "2026-11-01T00:00:00.000Z",
         }),
      ).toBe(first);
      // The same build, finished again by a refresh that wrote nothing.
      expect(
         await bind({
            ...at,
            generation: 2,
            builtAt: "2026-11-01T06:00:00.000Z",
         }),
      ).toBe(first);
      // Another build of the table.
      expect(
         await bind({
            ...at,
            generation: 3,
            builtAt: "2026-11-02T00:00:00.000Z",
         }),
      ).not.toBe(first);
      // Other data.
      const third = await bind({
         ...at,
         generation: 3,
         builtAt: "2026-11-02T00:00:00.000Z",
         dataAsOf: "2026-11-03T00:00:00.000Z",
      });
      expect(
         await bind({
            ...at,
            generation: 3,
            builtAt: "2026-11-02T00:00:00.000Z",
         }),
      ).not.toBe(third);
   });

   it("a failed commit does not stop the next one", async () => {
      const { model, compiles } = gatedModel();
      let failNext = true;
      const failing = {
         ...model,
         prepareServedCopyOver: (snapshot: Snapshot) => {
            if (failNext) {
               failNext = false;
               return Promise.reject(new Error("compile failed"));
            }
            return model.prepareServedCopyOver(snapshot);
         },
      };
      const b = await lifecycle(new Map([["m.malloy", failing]]));
      const first = b.bindCompiled({
         database: database("orders_a"),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
      });
      const second = b.bindCompiled({
         database: database("orders_b"),
         databaseAsGiven: true,
         observed: new Map([[ADDRESS, READ]]),
         models: "installed",
      });
      await expect(first).rejects.toThrow("compile failed");
      await settle();
      expect(compiles).toHaveLength(1);
      compiles[0].release();
      await second;
      expect(b.servedDatabaseEntries()?.[ADDRESS]?.tableName).toBe("orders_b");
   });
});

// The unversioned start takes the package lock, which the harness's fake
// environment exposes directly.
describe("an unversioned package's run start", () => {
   it("creates its record under the package lock", async () => {
      const ctx = createMocks();
      let inLock = false;
      let createdInLock: boolean | undefined;
      const environment = await (
         ctx.environmentStore.getEnvironment as unknown as () => Promise<
            Record<string, unknown>
         >
      )();
      (
         ctx.environmentStore.getEnvironment as unknown as {
            resolves(v: unknown): void;
         }
      ).resolves({
         ...environment,
         withPackageLock: async (_name: string, fn: () => Promise<unknown>) => {
            inLock = true;
            try {
               return await fn();
            } finally {
               inLock = false;
            }
         },
      });
      ctx.repository.getActiveMaterialization.resolves(null);
      ctx.repository.createMaterialization.callsFake(async () => {
         createdInLock = inLock;
         return {
            id: "m-1",
            status: "PENDING",
            environmentId: "env-1",
            packageName: "pkg",
         } as never;
      });
      ctx.repository.getMaterializationById.resolves(null);
      ctx.repository.updateMaterialization.resolves(null as never);
      await ctx.service
         .createMaterialization("my-env", "pkg")
         .catch(() => undefined);
      expect(createdInLock).toBe(true);
      ctx.sandbox.restore();
   });
});
