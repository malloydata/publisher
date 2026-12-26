// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { locks } from "../../locks";
import { trackBackgroundWork } from "../../core/background_work";
import {
   internalErrorToHttpError,
   UnconfiguredConnectionError,
} from "../../../errors";
import { unrecordedAudit } from "../../governance/access_record";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PackageController } from "../../../controller/package.controller";
import { VersionController } from "../../../controller/version.controller";
import {
   INTERRUPTED_RUN_ERROR,
   type Materialization,
   type MaterializationTargetPhase,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../../storage/duckdb/DuckDBRepository";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { failInterruptedMaterializations } from "../../../storage/StorageManager";
import { Environment } from "../../environment/environment";
import { EnvironmentStore } from "../../server_root/environment_store";
import { installSettings } from "../../../test_helpers/settings_env";
import { logger } from "../../../logger";
import {
   MaterializationService,
   type RunCollaboratorOverrides,
   type RunCollaborators,
} from "./materialization_service";
import { stagingSuffix } from "./build_table_names";
import { SWEPT_DROP_TIMED_OUT_CODE } from "./reclaimer";
import { withWriteTargets, writeTargetsIn } from "../domain/serving_line";
import { runStoreBindingResolverFor } from "./run_history";
import { ownedTableComment } from "./table_ownership";
import { parseBuildStampComment } from "./table_mark_sql";
import { autoRunTableName } from "../../../test_helpers/readable_table_name";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../../core/identity";
import { startedStore } from "../../../test_helpers/started_store";
import { failNthWrite } from "../../../test_helpers/write_failure";
import { RetrievalService } from "../../../retrieval/service";
import { testRetrieval } from "../../../test_helpers/test_retrieval";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { startMetricsHarness } from "../../../test_helpers/metrics_harness";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import {
   createRunLeasePolicy,
   ownerOf,
} from "../../../storage/duckdb/run_lease";

// What archiving a version reclaims, and what it must leave alone: the keep
// rules of MaterializationService.reclaimVersionTables (a table another
// committed run still references; an orchestrated run's tables; anything
// under `scope: package`), the startup sweep that finishes a reclaim a crash
// cut short, and the archive hook and sweep as main_server.ts wires them onto a
// real EnvironmentStore. Builds are real, into a DuckDB file every version
// reaches (the environment's `warehouse` connection), so a dropped table is
// really gone and a kept one really answers.

const PKG = "sales";
const OTHER = "other";

type Scope = "version" | "package";

/** The table a `scope: version` version builds the source `base` into. */
const versionTable = (
   environmentName: string,
   version: string,
   packageName = PKG,
   base = "summary",
) =>
   autoRunTableName(environmentName, packageName, base, {
      modelPath: "model.malloy",
      version,
      // Each source is declared with `persist name="<base>"`.
      prefix: base,
   });

/**
 * A package whose persisted `summary` answers `answer`; with `detail`, a
 * second persisted source beside it. Different answers, different
 * definitions. With `incremental`, `summary` is instead refreshed
 * incrementally from the warehouse's `events` table (`answer`, `d`), and
 * answers what that table holds.
 */
function writePackage(
   sourcesPath: string,
   packageName: string,
   version: string,
   answer: number,
   scope: Scope,
   {
      detail = false,
      incremental = false,
   }: { detail?: boolean; incremental?: boolean } = {},
): string {
   const dir = path.join(
      sourcesPath,
      `${packageName}-${version}-${answer}-${scope}${detail ? "-detail" : ""}${incremental ? "-incremental" : ""}`,
   );
   writePackageFiles(
      dir,
      {
         "model.malloy": [
            "##! experimental.persistence",
            `source: base is warehouse.sql("SELECT ${answer} AS answer")`,
            ...(incremental
               ? [
                    "source: events is warehouse.table('events')",
                    '#(materialize) name="summary" refresh="incremental" watermark="d"',
                    "source: summary is events",
                 ]
               : [
                    '#(materialize) name="summary"',
                    "source: summary is base -> { group_by: answer }",
                 ]),
            ...(detail
               ? [
                    '#(materialize) name="detail"',
                    "source: detail is base -> { group_by: doubled is answer * 2 }",
                 ]
               : []),
            "",
         ].join("\n"),
      },
      { manifest: { name: packageName, version, materialization: { scope } } },
   );
   return dir;
}

/** The DuckDB `warehouse` connection every version of the environment reaches. */
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   // An environment DuckDB connection must carry setup SQL (or attached
   // databases); a no-op does.
   duckdbConnection: { setupSQL: "SELECT 1" },
} as const;

/** Wait until a run has settled and the service has stopped tracking it. */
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

async function tablesIn(environment: Environment): Promise<string[]> {
   const connection = await environment.getMalloyConnection("warehouse");
   const result = await connection.runSQL(
      "SELECT table_name FROM information_schema.tables ORDER BY table_name",
   );
   return (result.rows as Record<string, unknown>[]).map((r) =>
      String(r.table_name),
   );
}

/** The fixtures' connections use setupSQL, which this allows. */
const ALLOW_SETUP_SQL = { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" };
let restoreSettings: () => void;

beforeEach(() => {
   restoreSettings = installSettings({ env: ALLOW_SETUP_SQL }).restore;
});

afterEach(() => {
   restoreSettings();
});

// ---------------------------------------------------------------------------
// The service, over an Environment bound as EnvironmentStore binds one (the
// same setup as materialization_versions.spec.ts).
// ---------------------------------------------------------------------------

describe("reclaiming an archived version's tables", () => {
   const ENV = "testEnv";
   const ENV_ID = "env-1";
   const TABLE_V1 = versionTable(ENV, "1.0.0");
   const TABLE_V2 = versionTable(ENV, "2.0.0");
   const DETAIL_V1 = versionTable(ENV, "1.0.0", PKG, "detail");

   let root: string;
   let envPath: string;
   let sourcesPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   const environments: Environment[] = [];
   /** The reclaims archives started, so a test can wait for them. */
   let reclaims: Promise<void>[] = [];

   async function newEnvironment(): Promise<Environment> {
      const created = await Environment.create(ENV, envPath, [
         WAREHOUSE as never,
      ]);
      environments.push(created);
      created.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
      });
      // As EnvironmentStore.bindVersionRegistry sets it.
      created.setRunStoreBindingResolver(
         runStoreBindingResolverFor(repo, ENV_ID),
      );
      return created;
   }

   /**
    * A MaterializationService over `environment`, its archives reclaiming,
    * with any run collaborators a case replaces.
    */
   function newService(
      environment: Environment,
      collaborators: RunCollaboratorOverrides = {},
   ): MaterializationService {
      const created = serviceOverEnvironment(
         () => repo,
         () => environment,
         collaborators,
      );
      environment.setVersionArchivedHook((packageName, versionId) => {
         reclaims.push(
            created.reclaimer.reclaimVersionTables(ENV, packageName, versionId),
         );
      });
      environment.setVersionDeletedHook((packageName, versionId) => {
         reclaims.push(
            created.reclaimer.cleanUpDeletedVersion(
               ENV,
               packageName,
               versionId,
            ),
         );
      });
      environment.setOwedReclaimHook((packageName, versionId) =>
         created.reclaimer.reclaimOwedNow(environment, packageName, versionId),
      );
      return created;
   }

   /** Run collaborators whose first commit the store refuses. */
   function failingFirstCommit(
      real: RunCollaborators,
   ): Partial<RunCollaborators> {
      let failed = false;
      return {
         commitManifest: async (...args) => {
            if (failed) return real.commitManifest(...args);
            failed = true;
            throw new Error("the store refused the commit");
         },
      };
   }

   /** A restart: a fresh Environment and service over the same store. */
   async function restart(): Promise<void> {
      // A new process opens its own store object, with no history kept: the
      // one this test wrote around (raw SQL, the startup sweep) is not reused.
      repo = createDuckDBRepository(db);
      env = await newEnvironment();
      service = newService(env);
   }

   async function publish(
      version: string,
      answer: number,
      scope: Scope,
      { packageName = PKG, detail = false, incremental = false } = {},
   ) {
      const location = writePackage(
         sourcesPath,
         packageName,
         version,
         answer,
         scope,
         { detail, incremental },
      );
      return env.getVersionService()!.publish(
         packageName,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         { sourceLocation: location, promotion: "on-publish" },
      );
   }

   async function build(
      options: Parameters<
         MaterializationService["createMaterialization"]
      >[2] = {},
      packageName = PKG,
   ): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         packageName,
         options,
      );
      return settledRun(repo, service, created.id);
   }

   /** Build `sourceName` of a version into `table`, as a host instructs it. */
   async function buildInstructed(
      versionId: string,
      sourceName: string,
      table: string,
   ): Promise<Materialization> {
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(versionId),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources).find(
         (s) => s.name === sourceName,
      );
      expect(source).toBeDefined();
      return build({
         versionId: VersionRef.parse(versionId),
         buildInstructions: [
            {
               sourceID: source!.sourceID,
               sourceEntityId: source!.sourceEntityId,
               physicalTableName: table,
               generation: 1,
               realization: "COPY",
            },
         ] as never,
      });
   }

   async function archive(version: string, packageName = PKG) {
      await env.getVersionService()!.setArchived(packageName, version, true);
      await Promise.all(reclaims);
   }

   /** What a version's `summary` answers, and so which table it reads. */
   async function answerOf(versionId?: string): Promise<number> {
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(versionId),
      });
      const result = await pkg
         .getModel("model.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: summary -> { select: answer }",
         });
      const rows = (
         result as unknown as { compactResult?: { answer: number }[] }
      ).compactResult;
      return Number(rows![0].answer);
   }

   /** Make a built table answer `answer`, so whoever reads it is told apart. */
   async function tamper(table: string, answer: number): Promise<void> {
      const connection = await env.getMalloyConnection("warehouse");
      await connection.runSQL(`UPDATE ${table} SET answer = ${answer}`);
   }

   /**
    * Mark `table` on run `id` as a later release's ingest does (a `dlt`
    * block), on its manifest entry or else its recorded write, then restart,
    * so a reclaim reads it back from the store.
    */
   async function recordAsIngested(id: string, table: string): Promise<void> {
      const { manifest, metadata } = (await repo.getMaterializationById(id))!;
      const mark = <T extends { physicalTableName: string }>(e: T): T =>
         e.physicalTableName === table
            ? { ...e, dlt: { digest: "sha256:0" } }
            : e;
      await repo.updateMaterialization(
         id,
         manifest
            ? {
                 manifest: {
                    ...manifest,
                    entries: Object.fromEntries(
                       Object.entries(manifest.entries!).map(([key, e]) => [
                          key,
                          mark(e),
                       ]),
                    ),
                 },
              }
            : {
                 metadata: withWriteTargets(
                    metadata ?? null,
                    writeTargetsIn(metadata ?? null).map(mark),
                 ),
              },
      );
      await restart();
   }

   /**
    * Version 1.0.0 with a committed run whose TABLE_V1 an ingest filled, and
    * then a run that failed after recording it writes the same two tables.
    */
   async function ingestThenFailedRun(): Promise<string[]> {
      await publish("1.0.0", 1, "version", { detail: true });
      const committed = await build({ versionId: VersionRef.parse("1.0.0") });
      service = newService(env, failingFirstCommit);
      const failed = await build({
         versionId: VersionRef.parse("1.0.0"),
         forceRefresh: true,
      });
      expect([committed.status, failed.status]).toEqual([
         "MANIFEST_FILE_READY",
         "FAILED",
      ]);
      expect(failed.manifest ?? null).toBeNull();
      expect(
         writeTargetsIn(failed.metadata ?? null)
            .map((t) => t.physicalTableName)
            .sort(),
      ).toEqual([DETAIL_V1, TABLE_V1].sort());
      await recordAsIngested(committed.id, TABLE_V1);
      expect(await tablesIn(env)).toEqual([DETAIL_V1, TABLE_V1]);
      return [committed.id, failed.id];
   }

   /**
    * Version 1.0.0 with a run that failed after recording it writes TABLE_V1,
    * and then a committed one whose TABLE_V1 an ingest filled.
    */
   async function failedRunThenIngest(): Promise<[string, string]> {
      await publish("1.0.0", 1, "version");
      service = newService(env, failingFirstCommit);
      const versionId = VersionRef.parse("1.0.0");
      const failed = await build({ versionId });
      service = newService(env);
      const committed = await build({ versionId, forceRefresh: true });
      expect([failed.status, committed.status]).toEqual([
         "FAILED",
         "MANIFEST_FILE_READY",
      ]);
      expect(
         writeTargetsIn(failed.metadata ?? null).map(
            (t) => t.physicalTableName,
         ),
      ).toEqual([TABLE_V1]);
      await recordAsIngested(committed.id, TABLE_V1);
      return [failed.id, committed.id];
   }

   const statusOf = async (id: string) =>
      (await repo.getMaterializationById(id))?.status ?? null;

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage(
         "materialization-reclaim-",
         {
            id: ENV_ID,
            name: ENV,
         },
      ));
      sourcesPath = path.join(root, "sources");
      reclaims = [];
      env = await newEnvironment();
      service = newService(env);
   });

   afterEach(async () => {
      for (const environment of environments.splice(0)) {
         await environment.closeAllConnections().catch(() => undefined);
      }
      await disposeTempStorage({ db, root });
   });

   it("drops a table only the archived version's runs reference, and keeps one another committed run still serves", async () => {
      // 1.0.0 builds `summary` and `detail` into tables of its own. A host
      // then builds 2.0.0's `summary` into 1.0.0's `summary` table, so a
      // committed run of another version references that one table.
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version", { detail: true });
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(v1.status).toBe("MANIFEST_FILE_READY");
      const host = await buildInstructed("2.0.0", "summary", TABLE_V1);
      expect(host.status).toBe("MANIFEST_FILE_READY");
      expect(await tablesIn(env)).toEqual([DETAIL_V1, TABLE_V1]);

      // The host built 2.0.0, so it owns it: with no manifest bound, 2.0.0
      // serves live, never what this server's store holds for it.
      await restart();
      await tamper(TABLE_V1, 202);
      expect(await answerOf("2.0.0")).toBe(2);

      await archive("1.0.0");

      // `detail`'s table was 1.0.0's alone: dropped. `summary`'s is still
      // referenced by 2.0.0's run: kept, for the host to bind.
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await answerOf("2.0.0")).toBe(2);
      // The archived version's run is reclaimed; the other run is untouched.
      expect(await statusOf(v1.id)).toBeNull();
      expect(await statusOf(host.id)).toBe("MANIFEST_FILE_READY");
      // And it is still there, and 2.0.0 still live, after a restart.
      await restart();
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await answerOf("2.0.0")).toBe(2);
   });

   it("asks for the superseded extract generations after an auto-run commits and binds, and never after a host's run", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const asked = spyOn(service.reclaimer, "reclaimSupersededGenerations");
      try {
         const auto = await build({ versionId: VersionRef.parse("1.0.0") });
         expect(auto.status).toBe("MANIFEST_FILE_READY");
         expect(asked.mock.calls).toEqual([
            [ENV, PKG, auto.id, { versionId: "1.0.0", owned: "1.0.0" }, true],
         ]);
         const host = await buildInstructed("2.0.0", "summary", TABLE_V2);
         expect(host.status).toBe("MANIFEST_FILE_READY");
         expect(asked).toHaveBeenCalledTimes(1);
      } finally {
         asked.mockRestore();
      }
   });

   it("keeps an archived version's table a loaded copy is bound to in its database", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(v1.status).toBe("MANIFEST_FILE_READY");
      // 2.0.0 is bound to 1.0.0's table (a host's manifest names it), which
      // no run record says: only its bound names keep it.
      const v2 = env.peekVersion(PKG, "2.0.0")!;
      Object.defineProperty(v2, "boundTableNames", {
         value: () => [TABLE_V1],
         configurable: true,
      });
      await archive("1.0.0");
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
   });

   it("drops nothing of an archived version while a loaded copy's host cannot say which tables it is bound to", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version", { detail: true });
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(v1.status).toBe("MANIFEST_FILE_READY");
      const before = await tablesIn(env);
      expect(before).toEqual([DETAIL_V1, TABLE_V1]);
      // A host built against older types, or plain JS: no such method.
      for (const pkg of [
         ...env.getLoadedPackages(),
         ...["1.0.0", "2.0.0"].flatMap((v) => env.peekVersion(PKG, v) ?? []),
      ]) {
         Object.defineProperty(pkg, "boundStorageTableNames", {
            value: undefined,
            configurable: true,
         });
      }
      await archive("1.0.0");
      expect(await tablesIn(env)).toEqual(before);
   });

   it("never drops the tables an orchestrated run of the archived version built, and keeps its record", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const auto = await build({ versionId: VersionRef.parse("1.0.0") });
      const orchestrated = await buildInstructed("1.0.0", "summary", "host_v1");
      expect([auto.status, orchestrated.status]).toEqual([
         "MANIFEST_FILE_READY",
         "MANIFEST_FILE_READY",
      ]);
      // Both are this version's own runs: only `mode` tells them apart.
      expect(orchestrated.metadata).toMatchObject({
         mode: "orchestrated",
         scope: "version",
         versionId: "1.0.0",
      });
      expect((await tablesIn(env)).sort()).toEqual(
         ["host_v1", TABLE_V1].sort(),
      );

      await archive("1.0.0");

      // The auto-run's table and record are reclaimed; the host's are not.
      expect(await tablesIn(env)).toEqual(["host_v1"]);
      expect(await statusOf(auto.id)).toBeNull();
      const kept = await repo.getMaterializationById(orchestrated.id);
      expect(kept?.status).toBe("MANIFEST_FILE_READY");
      expect(
         Object.values(kept?.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         ),
      ).toEqual(["host_v1"]);
   });

   it("archiving a version keeps the record of its own run still going, which only a settled run gives up", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      // A run of 1.0.0 still going that no build here is tracking (one
      // recorded before a restart), so the archive is not refused.
      const running = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "auto" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );

      await archive("1.0.0");

      expect(await statusOf(running.id)).toBe("PENDING");
   });

   it("reclaims the tables of a run that failed after building them, though its manifest names none", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      // The run builds both tables, then cannot commit: it ends FAILED with
      // no manifest, the shape a cancelled or crashed run leaves too.
      service = newService(env, failingFirstCommit);
      const failed = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(failed.status).toBe("FAILED");
      expect(Object.keys(failed.manifest?.entries ?? {})).toEqual([]);
      expect((await tablesIn(env)).sort()).toEqual(
         [DETAIL_V1, TABLE_V1].sort(),
      );
      // Before it built, it recorded where each table lives.
      expect(
         writeTargetsIn(failed.metadata ?? null)
            .map((t) => `${t.connectionName}:${t.physicalTableName}`)
            .sort(),
      ).toEqual([`warehouse:${DETAIL_V1}`, `warehouse:${TABLE_V1}`].sort());

      await archive("1.0.0");

      // Both tables are dropped and the record goes with them, so nothing
      // is left behind that no record names.
      expect(await tablesIn(env)).toEqual([]);
      expect(await statusOf(failed.id)).toBeNull();
   });

   it("a run a dead process left unsettled is FAILED when the store opens, and its tables are reclaimed as a failed run's are", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      // The run builds both tables; the commit never comes back.
      service = newService(env, failingFirstCommit);
      const built = await build({ versionId: VersionRef.parse("1.0.0") });
      // As the process died mid-run: the record still says it is running and
      // holds its version's slot, under the lease of an earlier boot.
      // Nothing in this process tracks it.
      const earlierBoot = createRunLeasePolicy({ bootId: "an-earlier-boot" });
      await db.run(
         "UPDATE materializations SET status = 'MANIFEST_ROWS_READY', active_key = ?, completed_at = NULL, error = NULL, lease_owner = ?, lease_expires_at = ? WHERE id = ?",
         [
            `${ENV_ID}|${PKG}@1.0.0`,
            ownerOf(earlierBoot),
            new Date(Date.now() + 60_000).toISOString(),
            built.id,
         ],
      );
      const active = await service
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         })
         .then(
            () => new Error("not refused"),
            (error: unknown) => error as Error,
         );
      expect(active.message).toContain("already has an active materialization");
      expect(internalErrorToHttpError(active).json).toMatchObject({
         code: 409,
         reason: "MATERIALIZATION_CONFLICT",
      });
      // A record still running keeps its tables through an archive.
      await archive("1.0.0");
      expect(await statusOf(built.id)).toBe("MANIFEST_ROWS_READY");
      expect((await tablesIn(env)).sort()).toEqual(
         [DETAIL_V1, TABLE_V1].sort(),
      );

      // The restart: the store opens first, then the startup sweep runs.
      await failInterruptedMaterializations(db);
      await restart();
      const settled = (await repo.getMaterializationById(built.id))!;
      expect(settled.status).toBe("FAILED");
      expect(settled.error).toBe(INTERRUPTED_RUN_ERROR);
      await service.reclaimer.reclaimArchivedVersions();

      expect(await tablesIn(env)).toEqual([]);
      expect(await statusOf(built.id)).toBeNull();
   });

   it("reclaims nothing of a `scope: package` version, even when the package's later version is `scope: version`", async () => {
      // Whose a run's tables are is the run's own scope, not the package's
      // current one: 1.0.0 built the shared `summary`, 2.0.0 its own table.
      // A store from before 0.27.0, which did not hold a package to one
      // scope (SD-K-D5), so the change of scope is not refused here.
      const refusal = spyOn(
         env.getVersionService()! as unknown as {
            refuseScopeChange: () => Promise<void>;
         },
         "refuseScopeChange",
      ).mockResolvedValue(undefined);
      try {
         await publish("1.0.0", 1, "package");
         const shared = await build({});
         expect(shared.metadata).toMatchObject({
            versionId: "1.0.0",
            scope: "package",
         });
         await publish("2.0.0", 2, "version");
         const owned = await build({});
         expect(owned.metadata).toMatchObject({
            versionId: "2.0.0",
            scope: "version",
         });

         await archive("1.0.0");
         // Nor does the startup sweep.
         await service.reclaimer.reclaimArchivedVersions();

         expect(await tablesIn(env)).toEqual([TABLE_V2, "summary"].sort());
         expect(await statusOf(shared.id)).toBe("MANIFEST_FILE_READY");
         expect(await statusOf(owned.id)).toBe("MANIFEST_FILE_READY");
         // Back in service, 1.0.0 still reads the shared table its run built.
         await env.getVersionService()!.setArchived(PKG, "1.0.0", false);
         await tamper("summary", 101);
         expect(await answerOf("1.0.0")).toBe(101);
      } finally {
         refusal.mockRestore();
      }
   });

   it("a retired run's drop keeps a table a sibling version's committed run serves, and drops one only it wrote", async () => {
      // 1.0.0 built the shared `summary`; a run of 2.0.0 that a retire
      // aborted wrote `summary` again and a table of its own.
      await publish("1.0.0", 1, "package");
      expect((await build({})).status).toBe("MANIFEST_FILE_READY");
      await publish("2.0.0", 2, "package");
      const aborted = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "package", mode: "auto" },
         { version: "2.0.0", lockVersion: "2.0.0" },
      );
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("CREATE TABLE only_aborted AS SELECT 2 AS answer");
      const retire = (runId: string) =>
         service.reclaimer.reclaimRetiredRunTables({
            environment: env,
            environmentName: ENV,
            environmentId: ENV_ID,
            packageName: PKG,
            runId,
            targets: ["summary", "only_aborted"].map((physicalTableName) => ({
               sourceEntityId: "aborted",
               physicalTableName,
               connectionName: "warehouse",
            })),
            connectionFor: async (name) => env.getMalloyConnection(name),
         });

      // Nothing at all once the run's record is gone: what other runs
      // name can no longer be read.
      const gone = "no-such-run";
      await retire(gone);
      expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);

      // Another run is writing `only_aborted` now (its record says so):
      // kept, as it may hold that run's rows by now.
      const writing = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "package", mode: "auto", writesTables: ["only_aborted"] },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      await retire(aborted.id);
      expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);
      await repo.deleteMaterialization(writing.id);

      // A loaded copy is bound to `only_aborted` (a host's manifest names
      // it, which no run record says): kept, as every reclaim keeps it.
      const loaded = env.peekVersion(PKG, "1.0.0")!;
      Object.defineProperty(loaded, "boundTableNames", {
         value: () => ["only_aborted"],
         configurable: true,
      });
      await retire(aborted.id);
      expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);
      delete (loaded as { boundTableNames?: unknown }).boundTableNames;

      // A registered version that is not loaded binds a host manifest that
      // names `only_aborted`: its next load binds it, so it is kept; and
      // while such a manifest cannot be read, nothing is dropped.
      const registered = spyOn(env, "registeredManifests").mockImplementation(
         async () => [
            {
               packageName: "other",
               versionId: "9.0.0",
               manifestLocation: "gs://host/m.json",
               archived: false,
               loaded: false,
            },
         ],
      );
      const read = spyOn(env, "readRegisteredManifest").mockImplementation(
         async () =>
            ({
               tableNameManifest: {
                  d: { tableName: "only_aborted", connectionName: "warehouse" },
               },
               extractEntries: {},
            }) as never,
      );
      try {
         await retire(aborted.id);
         expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);
         read.mockImplementation(async () => {
            throw new Error("Service Unavailable");
         });
         await retire(aborted.id);
         expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);
         // Read from the one listing the keep-set took: a registry that
         // fails when listed again still keeps what the first listing names.
         read.mockImplementation(
            async () =>
               ({
                  tableNameManifest: {
                     d: {
                        tableName: "only_aborted",
                        connectionName: "warehouse",
                     },
                  },
                  extractEntries: {},
               }) as never,
         );
         const first = await env.registeredManifests();
         registered.mockImplementationOnce(async () => first);
         registered.mockImplementation(async () => {
            throw new Error("registry unavailable");
         });
         await retire(aborted.id);
         expect(await tablesIn(env)).toEqual(["only_aborted", "summary"]);
      } finally {
         registered.mockRestore();
         read.mockRestore();
      }

      await retire(aborted.id);
      expect(await tablesIn(env)).toEqual(["summary"]);
      // 1.0.0 still serves the shared table its run built.
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);
   });

   it("a retired run whose record is already terminal drops nothing: it committed before the abort reached it, so its record serves its tables", async () => {
      await publish("1.0.0", 1, "package");
      const committed = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "package", mode: "auto" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL(
         "CREATE TABLE only_committed AS SELECT 3 AS answer",
      );
      await repo.updateMaterialization(committed.id, {
         status: "MANIFEST_FILE_READY",
      });
      await service.reclaimer.reclaimRetiredRunTables({
         environment: env,
         environmentName: ENV,
         environmentId: ENV_ID,
         packageName: PKG,
         runId: committed.id,
         targets: [
            {
               sourceEntityId: "committed",
               physicalTableName: "only_committed",
               connectionName: "warehouse",
            },
         ],
         connectionFor: async (name) => env.getMalloyConnection(name),
      });
      expect(await tablesIn(env)).toContain("only_committed");
   });

   it("the startup sweep reclaims an archived version whose reclaim never ran, in every package, and leaves versions in service alone", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await publish("1.0.0", 7, "version", { packageName: OTHER });
      await publish("2.0.0", 8, "version", { packageName: OTHER });
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const v2 = await build({ versionId: VersionRef.parse("2.0.0") });
      const other1 = await build(
         { versionId: VersionRef.parse("1.0.0") },
         OTHER,
      );
      const otherTable = versionTable(ENV, "1.0.0", OTHER);

      // The process stops between each archive's commit and its reclaim.
      env.setVersionArchivedHook(null);
      await archive("1.0.0");
      await archive("1.0.0", OTHER);
      expect(reclaims).toEqual([]);
      expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
      expect(await statusOf(other1.id)).toBe("MANIFEST_FILE_READY");
      expect((await tablesIn(env)).sort()).toEqual(
         [otherTable, TABLE_V1, TABLE_V2].sort(),
      );

      await restart();
      await service.reclaimer.reclaimArchivedVersions();

      expect(await tablesIn(env)).toEqual([TABLE_V2]);
      expect(await statusOf(v1.id)).toBeNull();
      expect(await statusOf(other1.id)).toBeNull();
      // 2.0.0 is in service: its run and table stay, and it still reads them.
      expect(await statusOf(v2.id)).toBe("MANIFEST_FILE_READY");
      await tamper(TABLE_V2, 202);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("a reclaim that starts after the version was unarchived again drops nothing", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });

      // The archive's reclaim is started, but runs only after an unarchive.
      const started: [string, string][] = [];
      env.setVersionArchivedHook((packageName, versionId) => {
         started.push([packageName, versionId]);
      });
      const versions = env.getVersionService()!;
      await versions.setArchived(PKG, "1.0.0", true);
      await versions.setArchived(PKG, "1.0.0", false);
      expect(started).toEqual([[PKG, "1.0.0"]]);
      await service.reclaimer.reclaimVersionTables(ENV, PKG, "1.0.0");

      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
      // Back in service, it still reads the table it built.
      await tamper(TABLE_V1, 101);
      expect(await answerOf("1.0.0")).toBe(101);
   });

   it("deleting a version drops its own tables once its row is gone, and keeps an orchestrated run's and other versions'", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const orchestrated = await buildInstructed("1.0.0", "summary", "host_v1");
      const v2 = await build({ versionId: VersionRef.parse("2.0.0") });
      expect((await tablesIn(env)).sort()).toEqual(
         [DETAIL_V1, "host_v1", TABLE_V1, TABLE_V2].sort(),
      );

      resetMaterializationTelemetryForTesting();
      const harness = await startMetricsHarness();
      const deleted = await env
         .getVersionService()!
         .deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(false);

      // The cleanup runs after the delete answers.
      await Promise.all(reclaims);
      // A version's reclaim counts its drops as a reclaim, never a delete.
      const drops = await harness.collectAttributes(
         "publisher_materialization_drop_tables_total",
      );
      await harness.shutdown();
      expect(drops.length).toBeGreaterThan(0);
      for (const d of drops) expect(d).toMatchObject({ occasion: "reclaim" });
      expect((await tablesIn(env)).sort()).toEqual(
         ["host_v1", TABLE_V2].sort(),
      );
      expect(await statusOf(v1.id)).toBeNull();
      // The host's run is the host's: table and record stay.
      expect(await statusOf(orchestrated.id)).toBe("MANIFEST_FILE_READY");
      // 2.0.0 keeps its run and still reads its table.
      expect(await statusOf(v2.id)).toBe("MANIFEST_FILE_READY");
      await tamper(TABLE_V2, 202);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("deleting a version leaves a table a later release's ingest filled, drops the run's other table and deletes the run", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(await tablesIn(env)).toEqual([DETAIL_V1, TABLE_V1]);
      await recordAsIngested(v1.id, TABLE_V1);

      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await statusOf(v1.id)).toBeNull();
   });

   for (const ended of ["deleted", "archived"] as const) {
      it(`a version ${ended} after a failed run named an ingest's table keeps it, drops the runs' other table and deletes both runs`, async () => {
         const ids = await ingestThenFailedRun();
         await publish("2.0.0", 2, "version");

         if (ended === "archived") await archive("1.0.0");
         else await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
         await Promise.all(reclaims);
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await Promise.all(ids.map(statusOf))).toEqual([null, null]);
      });
   }

   for (const ended of ["deleted", "archived"] as const) {
      it(`a version ${ended} deletes the run that marks an ingest's table last, so a retry still finds the mark`, async () => {
         const ids = await failedRunThenIngest();
         await publish("2.0.0", 2, "version");
         const deletes = spyOn(repo, "deleteMaterialization");
         try {
            if (ended === "archived") await archive("1.0.0");
            else await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
            await Promise.all(reclaims);
            expect(deletes.mock.calls.map(([id]) => id)).toEqual(ids);
         } finally {
            deletes.mockRestore();
         }
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
      });
   }

   it("deleting a version keeps a table only a failed first pull's recorded write marks, and drops the run's other table", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      service = newService(env, failingFirstCommit);
      const failed = await build({ versionId: VersionRef.parse("1.0.0") });
      expect([failed.status, failed.manifest ?? null]).toEqual([
         "FAILED",
         null,
      ]);
      await recordAsIngested(failed.id, TABLE_V1);
      expect(await tablesIn(env)).toEqual([DETAIL_V1, TABLE_V1]);

      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await statusOf(failed.id)).toBeNull();
   });

   it("deleting a package's only version drops its tables and takes the package's records", async () => {
      await publish("1.0.0", 1, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(await tablesIn(env)).toEqual([TABLE_V1]);

      const deleted = await env
         .getVersionService()!
         .deleteVersion(PKG, "1.0.0");
      expect(deleted.packageRemoved).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      // The package went first; its version's own run waited for the
      // cleanup, which drops the table and then the run.
      await Promise.all(reclaims);
      expect(await tablesIn(env)).toEqual([]);
      expect(await statusOf(v1.id)).toBeNull();
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("the startup pass finishes a deleted version's cleanup that a crash cut short, its package gone with it", async () => {
      await publish("1.0.0", 1, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      // The server stops before the cleanup starts.
      env.setVersionDeletedHook(null);
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(await tablesIn(env)).toEqual([TABLE_V1]);
      expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");

      await restart();
      await service.reclaimer.reclaimArchivedVersions();
      expect(await tablesIn(env)).toEqual([]);
      expect(await statusOf(v1.id)).toBeNull();
   });

   it("a delete's cleanup stops the deleted version's own auto-runs that have not settled, and leaves other versions' runs", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      // An auto-run of 1.0.0 that is running here (it is aborted), one that
      // has not started (it is marked cancelled), and a run of 2.0.0.
      const running = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "auto" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      // Each in a slot of its own: one active run per slot.
      const waiting = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "package", mode: "auto" },
         { version: "1.0.0" },
      );
      const other = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "auto" },
         { version: "2.0.0", lockVersion: "2.0.0" },
      );
      const abort = new AbortController();
      (
         service as unknown as {
            runningAbortControllers: Map<string, AbortController>;
         }
      ).runningAbortControllers.set(running.id, abort);

      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);

      expect(abort.signal.aborted).toBe(true);
      expect(await statusOf(waiting.id)).toBe("CANCELLED");
      expect(await statusOf(other.id)).toBe("PENDING");
   });

   it("a delete's cleanup leaves the deleted version's orchestrated runs to their caller, running or waiting", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const running = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      const waiting = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0" },
      );
      const abort = new AbortController();
      (
         service as unknown as {
            runningAbortControllers: Map<string, AbortController>;
         }
      ).runningAbortControllers.set(running.id, abort);

      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);

      expect(abort.signal.aborted).toBe(false);
      expect(await statusOf(running.id)).toBe("PENDING");
      expect(await statusOf(waiting.id)).toBe("PENDING");
   });

   it("a publish of a deleted version's id keeps a build of the old one still running: its record, and its version's build slot", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      // An orchestrated build of 1.0.0, which a delete leaves running.
      const running = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);
      // The same id again, as a host places the version back.
      await publish("1.0.0", 1, "version");

      expect(await statusOf(running.id)).toBe("PENDING");
      expect(
         (await repo.getActiveMaterialization(ENV_ID, PKG, "1.0.0"))?.id,
      ).toBe(running.id);
      // A second build of 1.0.0 still waits for it, and it can settle.
      await expect(
         repo.createMaterialization(
            ENV_ID,
            PKG,
            "PENDING",
            { scope: "version", mode: "orchestrated" },
            { version: "1.0.0", lockVersion: "1.0.0" },
         ),
      ).rejects.toThrow();
      await (
         service as unknown as {
            lifecycle: {
               transition(id: string, next: string): Promise<unknown>;
            };
         }
      ).lifecycle.transition(running.id, "MANIFEST_ROWS_READY");
      expect(await statusOf(running.id)).toBe("MANIFEST_ROWS_READY");
   });

   it("a publish of a deleted version's id, before the delete's cleanup has run, first reclaims what the deleted version owed", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      // A build of 1.0.0 still running (an orchestrated one, which a delete
      // leaves running) holds the delete's cleanup back.
      const release = env.registerVersionBuild(PKG, "1.0.0");
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      expect(await tablesIn(env)).toContain(TABLE_V1);

      await publish("1.0.0", 11, "version");
      // The old version's own table went before the new one loaded, with
      // the run that named it.
      expect(await tablesIn(env)).not.toContain(TABLE_V1);
      expect(await statusOf(v1.id)).toBeNull();
      // The held cleanup then finds the id published again and leaves it.
      release();
      await Promise.all(reclaims);
      // The new content builds its own table and serves from it.
      await build({ versionId: VersionRef.parse("1.0.0") });
      await tamper(TABLE_V1, 111);
      expect(await answerOf("1.0.0")).toBe(111);
   });

   it("a publish of a deleted version's id keeps the deleted version's run that still owes a table, and the version's next reclaim drops it", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      // The delete's cleanup is held back, so the publish reclaims first.
      const release = env.registerVersionBuild(PKG, "1.0.0");
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");

      // The drop before the publish fails (as when the table's ownership
      // cannot be read): the run naming the table is kept, and so is it
      // when the publish clears the deleted version's other runs.
      service = newService(env, (real) => ({
         dropManifestEntries: async (...args) =>
            args[3] === v1.id ? args[5] : real.dropManifestEntries(...args),
      }));
      await publish("1.0.0", 11, "version");
      release();
      await Promise.all(reclaims);
      expect(await tablesIn(env)).toContain(TABLE_V1);
      expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
      // The new content never binds the old table: it answers live.
      await tamper(TABLE_V1, 99);
      expect(await answerOf("1.0.0")).toBe(11);

      // The version's next reclaim drops it, and the run with it.
      service = newService(env);
      await env.getVersionService()!.setLatest(PKG, "2.0.0");
      await archive("1.0.0");
      expect(await tablesIn(env)).not.toContain(TABLE_V1);
      expect(await statusOf(v1.id)).toBeNull();
   });

   it("deleting a versioned package stops each version's own running auto-run and leaves an orchestrated run running", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const auto = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "auto" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      const orchestrated = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "2.0.0", lockVersion: "2.0.0" },
      );
      const running = (
         service as unknown as {
            runningAbortControllers: Map<string, AbortController>;
         }
      ).runningAbortControllers;
      const autoAbort = new AbortController();
      const orchestratedAbort = new AbortController();
      running.set(auto.id, autoAbort);
      running.set(orchestrated.id, orchestratedAbort);

      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const row = await repo.getPackageByName(ENV_ID, PKG);
            if (row) await repo.deletePackage(row.id);
         },
      });
      await Promise.all(reclaims);

      expect(autoAbort.signal.aborted).toBe(true);
      expect(orchestratedAbort.signal.aborted).toBe(false);
      // The package's delete leaves the running orchestrated run its record,
      // and so its version's build slot.
      expect(await statusOf(orchestrated.id)).toBe("PENDING");
      expect(
         (await repo.getActiveMaterialization(ENV_ID, PKG, "2.0.0"))?.id,
      ).toBe(orchestrated.id);
   });

   it("deleting a package's only version keeps the record of a run of it still going, and deletes its settled runs with the package", async () => {
      await publish("1.0.0", 1, "version");
      const settled = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );
      await repo.updateMaterialization(settled.id, { status: "FAILED" });
      const running = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "PENDING",
         { scope: "version", mode: "orchestrated" },
         { version: "1.0.0", lockVersion: "1.0.0" },
      );

      const deleted = await env
         .getVersionService()!
         .deleteVersion(PKG, "1.0.0");
      await Promise.all(reclaims);

      expect(deleted.packageRemoved).toBe(true);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(await statusOf(settled.id)).toBeNull();
      expect(await statusOf(running.id)).toBe("PENDING");
      // It can still settle.
      await (
         service as unknown as {
            lifecycle: {
               transition(id: string, next: string): Promise<unknown>;
            };
         }
      ).lifecycle.transition(running.id, "MANIFEST_ROWS_READY");
      expect(await statusOf(running.id)).toBe("MANIFEST_ROWS_READY");
   });

   it("deleting a versioned package cleans up each version as deleting it alone does: its own tables go, an orchestrated run's table stays", async () => {
      await publish("1.0.0", 1, "version", { detail: true });
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      await buildInstructed("1.0.0", "summary", "host_v1");
      const v2 = await build({ versionId: VersionRef.parse("2.0.0") });
      expect((await tablesIn(env)).sort()).toEqual(
         [DETAIL_V1, "host_v1", TABLE_V1, TABLE_V2].sort(),
      );

      // As PackageController.deletePackage deletes it.
      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const row = await repo.getPackageByName(ENV_ID, PKG);
            if (row) await repo.deletePackage(row.id);
         },
      });
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);

      // The cleanup runs after the delete answers, once per version.
      await Promise.all(reclaims);
      expect(reclaims).toHaveLength(2);
      expect(await tablesIn(env)).toEqual(["host_v1"]);
      expect(await statusOf(v1.id)).toBeNull();
      expect(await statusOf(v2.id)).toBeNull();
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   describe("a package delete, fail-closed (SD-N7, SD-A7)", () => {
      /** The delete as PackageController.deletePackage makes it. */
      const deletePackage = (packageName = PKG) =>
         env.deletePackage(packageName, {
            removeRecords: async () => {
               const row = await repo.getPackageByName(ENV_ID, packageName);
               if (row) return repo.deletePackage(row.id);
            },
         });

      /** As main_server.ts wires it, onto whichever service is current. */
      const wireReclaim = () =>
         env.setPackageReclaimHook((packageName) =>
            service.reclaimer.reclaimDeletingPackage(env, packageName),
         );

      it("a versioned package's tables are dropped before the delete answers; a host's are kept", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "version", { detail: true });
         await publish("2.0.0", 2, "version");
         await build({ versionId: VersionRef.parse("1.0.0") });
         await buildInstructed("1.0.0", "summary", "host_v1");
         await build({ versionId: VersionRef.parse("2.0.0") });
         expect((await tablesIn(env)).sort()).toEqual(
            [DETAIL_V1, "host_v1", TABLE_V1, TABLE_V2].sort(),
         );

         await deletePackage();
         // Gone when the delete answers, with no background cleanup awaited.
         expect(await tablesIn(env)).toEqual(["host_v1"]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      });

      it("deleting a package's last version drops its `scope: package` tables before the delete answers, as a package delete does", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "package");
         const run = await build({ versionId: VersionRef.parse("1.0.0") });
         expect(await tablesIn(env)).toHaveLength(1);

         const deleted = await env
            .getVersionService()!
            .deleteVersion(PKG, "1.0.0");
         expect(deleted.packageRemoved).toBe(true);
         // Gone when the delete answers, with no background cleanup awaited.
         expect(await tablesIn(env)).toEqual([]);
         expect(await statusOf(run.id)).toBeNull();
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      });

      it("a drop that fails fails a last-version delete with the version intact and its run owing the table, and a retry finishes it", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "package");
         const run = await build({ versionId: VersionRef.parse("1.0.0") });
         const [table] = await tablesIn(env);

         service = newService(env, (real) => ({
            dropManifestEntries: async (...args) =>
               args[3] === run.id ? args[5] : real.dropManifestEntries(...args),
         }));
         const refused = await env
            .getVersionService()!
            .deleteVersion(PKG, "1.0.0")
            .catch((e: unknown) => e);
         expect(refused).toMatchObject({ reason: "DELETE_INCOMPLETE" });
         expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();
         expect(
            (await repo.listVersions(ENV_ID, PKG)).map((v) => v.versionId),
         ).toEqual(["1.0.0"]);
         expect(await statusOf(run.id)).toBe("MANIFEST_FILE_READY");
         expect(await tablesIn(env)).toEqual([table]);
         expect(await answerOf("1.0.0")).toBe(1);

         service = newService(env);
         await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
         expect(await tablesIn(env)).toEqual([]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("a drop that fails fails the delete with the package intact, and a retry finishes it", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "version");
         await publish("2.0.0", 2, "version");
         const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
         const v2 = await build({ versionId: VersionRef.parse("2.0.0") });

         // 1.0.0's drop fails; 2.0.0's goes.
         service = newService(env, (real) => ({
            dropManifestEntries: async (...args) =>
               args[3] === v1.id ? args[5] : real.dropManifestEntries(...args),
         }));
         const refused = await deletePackage().catch((e: unknown) => e);
         expect(refused).toMatchObject({
            reason: "DELETE_INCOMPLETE",
            status: 503,
         });
         expect(String((refused as Error).message)).toContain(TABLE_V1);
         // Nothing of the package was removed: its row, versions and files
         // stay, and the run that owes the table still names it.
         expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();
         expect(
            (await repo.listVersions(ENV_ID, PKG)).map((v) => v.versionId),
         ).toEqual(expect.arrayContaining(["1.0.0", "2.0.0"]));
         expect(await answerOf("1.0.0")).toBe(1);
         expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
         expect(await statusOf(v2.id)).toBeNull();
         expect(await tablesIn(env)).toEqual([TABLE_V1]);

         // The warehouse answers again: the retry drops what was owed.
         service = newService(env);
         await deletePackage();
         expect(await tablesIn(env)).toEqual([]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("a table a later release's ingest filled is left, the run's other table is dropped, and the delete finishes", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
         expect(await tablesIn(env)).toEqual([DETAIL_V1, TABLE_V1]);
         await recordAsIngested(v1.id, TABLE_V1);
         wireReclaim();

         await deletePackage();
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("a table an ingest filled is left when a failed run names it too, and the delete finishes", async () => {
         await ingestThenFailedRun();
         wireReclaim();

         await deletePackage();
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("a table an ingest filled is left by the retry of a delete that stopped between the two runs naming it", async () => {
         await failedRunThenIngest();
         wireReclaim();
         const remove = repo.deleteMaterialization.bind(repo);
         let calls = 0;
         const stops = spyOn(repo, "deleteMaterialization").mockImplementation(
            async (id: string) => {
               if (++calls > 1) throw new Error("stopped");
               return remove(id);
            },
         );
         try {
            await expect(deletePackage()).rejects.toThrow();
         } finally {
            stops.mockRestore();
         }
         expect(calls).toBe(2);
         expect(await repo.listMaterializations(ENV_ID, PKG)).toHaveLength(1);

         await deletePackage();
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("a table on a connection no longer configured is left, and does not hold the delete", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "version");
         await build({ versionId: VersionRef.parse("1.0.0") });
         // No loaded copy, and the environment no longer has `warehouse`:
         // no retry could ever reach the table.
         const peek = spyOn(env, "peekVersion").mockReturnValue(undefined);
         const lookup = env.getMalloyConnection.bind(env);
         const gone = spyOn(env, "getMalloyConnection").mockImplementation(
            async (name: string) => {
               if (name === "warehouse") {
                  throw new UnconfiguredConnectionError(name);
               }
               return lookup(name);
            },
         );
         try {
            await deletePackage();
         } finally {
            peek.mockRestore();
            gone.mockRestore();
         }
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
      });

      it("an archive's reclaim keeps a table on a connection no longer configured owed: only a delete leaves it", async () => {
         await publish("1.0.0", 1, "version");
         await publish("2.0.0", 2, "version");
         const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
         const peek = spyOn(env, "peekVersion").mockReturnValue(undefined);
         const lookup = env.getMalloyConnection.bind(env);
         const gone = spyOn(env, "getMalloyConnection").mockImplementation(
            async (name: string) => {
               if (name === "warehouse") {
                  throw new UnconfiguredConnectionError(name);
               }
               return lookup(name);
            },
         );
         try {
            await archive("1.0.0");
         } finally {
            peek.mockRestore();
            gone.mockRestore();
         }
         // Owed, not forgotten: the connection may be configured again.
         expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
         expect(await tablesIn(env)).toContain(TABLE_V1);

         // Configured again: the startup pass drops it.
         await service.reclaimer.reclaimArchivedVersions();
         expect(await tablesIn(env)).not.toContain(TABLE_V1);
         expect(await statusOf(v1.id)).toBeNull();
      });

      it("a table whose dataset is gone counts as dropped; a transient failure still fails the delete", async () => {
         wireReclaim();
         await publish("1.0.0", 1, "version");
         await build({ versionId: VersionRef.parse("1.0.0") });
         const connection = await env.getMalloyConnection("warehouse");
         const runSQL = connection.runSQL.bind(connection);
         let answer = "Connection reset by peer";
         const failing = spyOn(connection, "runSQL").mockImplementation(
            async (sql: string, ...rest: unknown[]) => {
               if (/duckdb_tables\(\)|DROP TABLE/.test(sql)) {
                  throw new Error(answer);
               }
               return runSQL(sql, ...(rest as []));
            },
         );
         try {
            // Transient: the delete fails closed, and the package stays.
            expect(
               await deletePackage().catch((e: unknown) => e),
            ).toMatchObject({ reason: "DELETE_INCOMPLETE" });
            expect(await repo.getPackageByName(ENV_ID, PKG)).not.toBeNull();

            // Definitive: the dataset is gone, and the table with it.
            answer = "Not found: Dataset proj:analytics was not found";
            await deletePackage();
         } finally {
            failing.mockRestore();
         }
         expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
         expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
      });

      it("an unversioned package's tables are dropped too", async () => {
         wireReclaim();
         writePackageFiles(
            path.join(envPath, "plain"),
            {
               "model.malloy": [
                  "##! experimental.persistence",
                  'source: base is warehouse.sql("SELECT 7 AS answer")',
                  "#(materialize)",
                  "source: summary is base -> { group_by: answer }",
                  "",
               ].join("\n"),
            },
            { manifest: { name: "plain", description: "fixture" } },
         );
         await env.addPackage("plain");
         const built = await build({}, "plain");
         expect(built.status).toBe("MANIFEST_FILE_READY");
         expect(await tablesIn(env)).toHaveLength(1);

         await deletePackage("plain");
         expect(await tablesIn(env)).toEqual([]);
         expect(await repo.listMaterializations(ENV_ID, "plain")).toEqual([]);
      });

      describe("a table the ownership check refused the package", () => {
         const OTHERS = ownedTableComment(`${ENV}/${OTHER}`);

         /** A `summary` this package never built, with `mark` or none. */
         async function plant(mark?: string): Promise<void> {
            const warehouse = await env.getMalloyConnection("warehouse");
            await warehouse.runSQL("CREATE TABLE summary AS SELECT 99 AS mine");
            if (mark) {
               await warehouse.runSQL(`COMMENT ON TABLE summary IS '${mark}'`);
            }
         }

         const refusedRun = async (packageName = PKG) => {
            const run = await build({}, packageName);
            expect(run.status).toBe("FAILED");
            expect(run.error).toContain("table_owned_elsewhere");
            return run;
         };

         for (const [holder, mark] of [
            ["an unmarked hand-made table", undefined],
            ["another package's table", OTHERS],
         ] as const) {
            it(`a package delete keeps ${holder}`, async () => {
               wireReclaim();
               await publish("1.0.0", 1, "package");
               await publish("2.0.0", 2, "package");
               await plant(mark);
               await refusedRun();
               await deletePackage();
               expect(await tablesIn(env)).toEqual(["summary"]);
            });

            it(`a delete of the last version keeps ${holder}`, async () => {
               wireReclaim();
               await publish("1.0.0", 1, "package");
               await plant(mark);
               await refusedRun();
               await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
               expect(await tablesIn(env)).toEqual(["summary"]);
            });

            it(`archiving, then deleting, one version of several keeps ${holder}`, async () => {
               await publish("1.0.0", 1, "package");
               await plant(mark);
               await refusedRun();
               await publish("2.0.0", 2, "package");
               await archive("1.0.0");
               expect(await tablesIn(env)).toEqual(["summary"]);
               await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
               await Promise.all(reclaims);
               expect(await tablesIn(env)).toEqual(["summary"]);
            });

            it(`an unversioned package's delete keeps ${holder}`, async () => {
               wireReclaim();
               writePackageFiles(
                  path.join(envPath, "plain"),
                  {
                     "model.malloy": [
                        "##! experimental.persistence",
                        'source: base is warehouse.sql("SELECT 7 AS answer")',
                        '#(materialize) name="summary"',
                        "source: summary is base -> { group_by: answer }",
                        "",
                     ].join("\n"),
                  },
                  { manifest: { name: "plain", description: "fixture" } },
               );
               await env.addPackage("plain");
               await plant(mark);
               await refusedRun("plain");
               await deletePackage("plain");
               expect(await tablesIn(env)).toEqual(["summary"]);
            });
         }

         /** A version whose tables are `sources`. */
         async function publishSources(
            version: string,
            sources: string[],
         ): Promise<void> {
            const dir = path.join(sourcesPath, `sources-${version}`);
            writePackageFiles(
               dir,
               {
                  "model.malloy": [
                     "##! experimental.persistence",
                     ...sources,
                     "",
                  ].join("\n"),
               },
               {
                  manifest: {
                     name: PKG,
                     version,
                     materialization: { scope: "package" },
                  },
               },
            );
            await env.getVersionService()!.publish(
               PKG,
               async (stagingPath) => {
                  await fs.promises.cp(dir, stagingPath, { recursive: true });
               },
               { sourceLocation: dir, promotion: "on-publish" },
            );
         }

         /** A version whose `summary` reads a stored `first`, so builds after it. */
         const publishTwoSteps = (version: string) =>
            publishSources(version, [
               'source: base is warehouse.sql("SELECT 5 AS answer")',
               '#(materialize) name="first"',
               "source: first is base -> { group_by: answer }",
               '#(materialize) name="summary"',
               "source: summary is first -> { group_by: answer }",
            ]);

         /** A run whose `summary` the warehouse fails to build, at a free name. */
         async function failedRun(): Promise<Materialization> {
            await publishSources("1.0.0", [
               `source: base is warehouse.sql("SELECT CAST(w AS INTEGER) AS answer FROM (SELECT 'x' AS w)")`,
               '#(materialize) name="summary"',
               "source: summary is base -> { group_by: answer }",
            ]);
            const run = await build();
            expect(run.status).toBe("FAILED");
            expect(
               (await repo.listMaterializationTargets(run.id)).map((t) => [
                  t.physicalTableName,
                  t.phase,
               ]),
            ).toEqual([["summary", "failed"]]);
            expect(await tablesIn(env)).toEqual([]);
            return run;
         }

         /** A run stopped while it builds `first`: `summary` never begins. */
         async function stoppedRun(): Promise<Materialization> {
            service = newService(env, () => ({
               buildOneSource: async ({ buildMetadata }) => {
                  await service.stopMaterialization(
                     ENV,
                     PKG,
                     buildMetadata!.publisherRunId!,
                  );
                  throw new Error("stopped");
               },
            }));
            const run = await build();
            expect(run.status).toBe("CANCELLED");
            expect(
               writeTargetsIn(run.metadata ?? null).map(
                  (t) => t.physicalTableName,
               ),
            ).toContain("summary");
            return run;
         }

         /** Take `summary`'s mark off, as a build whose mark write failed. */
         const unmark = async () =>
            (await env.getMalloyConnection("warehouse")).runSQL(
               "COMMENT ON TABLE summary IS NULL",
            );

         it("a package delete keeps an unmarked table a run stopped before its ownership check", async () => {
            wireReclaim();
            await publishTwoSteps("1.0.0");
            await plant();
            await stoppedRun();
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a package delete keeps an unmarked table made after a run failed to build at its name", async () => {
            wireReclaim();
            await failedRun();
            await plant();
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         /** A run whose build throws once its table is in place, marked. */
         async function failedAfterSwap(): Promise<Materialization> {
            await publishSources("1.0.0", [
               'source: base is warehouse.sql("SELECT 5 AS answer")',
               '#(materialize) name="summary"',
               "source: summary is base -> { group_by: answer }",
            ]);
            service = newService(env, (real) => ({
               buildOneSource: async (options) => {
                  await real.buildOneSource(options);
                  throw new Error("failed after the swap");
               },
            }));
            const run = await build();
            expect(run.status).toBe("FAILED");
            expect(
               (await repo.listMaterializationTargets(run.id)).map(
                  (t) => t.phase,
               ),
            ).toEqual(["failed"]);
            expect(await tablesIn(env)).toEqual(["summary"]);
            return run;
         }

         it("a package delete drops the table of a run that failed after its swap", async () => {
            wireReclaim();
            await failedAfterSwap();
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete drops a staging table named without its generation, as builds before generations named it, beside a free name", async () => {
            wireReclaim();
            const run = await failedRun();
            const [target] = writeTargetsIn(run.metadata ?? null);
            const warehouse = await env.getMalloyConnection("warehouse");
            await warehouse.runSQL(
               `CREATE TABLE "summary${stagingSuffix(target.sourceEntityId)}" AS SELECT 1 AS answer`,
            );
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete keeps an unmarked table a run stopped before it recorded its plan", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            await plant();
            const planned = spyOn(
               repo,
               "writeMaterializationTargets",
            ).mockRejectedValueOnce(new Error("the store is down"));
            const run = await build();
            planned.mockRestore();
            expect(run.status).toBe("FAILED");
            expect(run.error).toContain("the store is down");
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a retried package delete still keeps an unmarked table the first try left owed", async () => {
            wireReclaim();
            await publishTwoSteps("1.0.0");
            await plant();
            await stoppedRun();
            service = newService(env, () => ({
               // As a drop whose ownership probe could not be read.
               dropManifestEntries: async (...args) => args[5],
            }));
            await expect(deletePackage()).rejects.toThrow(
               /could not be dropped/,
            );
            service = newService(env);
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a package delete drops the table the same run built, and keeps the one it was refused", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package", { detail: true });
            await plant();
            const run = await build();
            expect(run.status).toBe("MANIFEST_FILE_READY");
            expect((await tablesIn(env)).sort()).toEqual(["detail", "summary"]);
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a package delete drops a failed run's table whose mark write failed", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            service = newService(env, failingFirstCommit);
            const run = await build();
            expect([run.status, run.manifest]).toEqual(["FAILED", null]);
            await unmark();
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete drops an unmarked table a failed run of a release without target rows recorded", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            service = newService(env, failingFirstCommit);
            const run = await build();
            await unmark();
            const { writes, ...metadata } = run.metadata ?? {};
            await repo.updateMaterialization(run.id, {
               metadata: { ...metadata, writesTargets: writes },
            });
            await db.run(
               "DELETE FROM materialization_targets WHERE materialization_id = ?",
               [run.id],
            );
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete drops an unmarked table an older run built, whatever a later run never began", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            const built = await build();
            expect(built.status).toBe("MANIFEST_FILE_READY");
            await publishTwoSteps("2.0.0");
            await stoppedRun();
            await unmark();
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         /** The names of the tables a delete warned it kept. */
         const keptWarnings = (warn: { mock: { calls: unknown[][] } }) =>
            warn.mock.calls
               .filter(([message]) =>
                  String(message).startsWith("Keeping a table a delete"),
               )
               .map(
                  ([, meta]) =>
                     (meta as { physicalTableName: string }).physicalTableName,
               )
               .sort();

         /** Whether a delete drops an unmarked table its run left in each phase. */
         const DROPS_UNMARKED: Record<MaterializationTargetPhase, boolean> = {
            planned: false,
            building: false,
            built: false,
            failed: false,
            swapping: true,
            swapped: true,
            parked: true,
         };
         const PHASES = Object.keys(
            DROPS_UNMARKED,
         ) as MaterializationTargetPhase[];
         const tableOf = (phase: string) => `t_${phase}`;
         const ANOTHER_RUN = {
            address: "f".repeat(64),
            generation: 77,
            reseed: false,
            run: "another-run",
         };

         for (const [mark, comment, isKept, warns] of [
            [
               "no mark",
               null,
               (p: MaterializationTargetPhase) => !DROPS_UNMARKED[p],
               true,
            ],
            [
               "this package's mark, stamped by another run",
               ownedTableComment(`${ENV}/${PKG}`, undefined, ANOTHER_RUN),
               () => false,
               false,
            ],
            [
               "another package's mark",
               ownedTableComment(`${ENV}/${OTHER}`, undefined, ANOTHER_RUN),
               () => true,
               false,
            ],
         ] as const) {
            it(`a package delete decides by phase a failed run's table with ${mark}`, async () => {
               wireReclaim();
               await publishSources("1.0.0", [
                  'source: base is warehouse.sql("SELECT 5 AS answer")',
                  ...PHASES.flatMap((phase) => [
                     `#(materialize) name="${tableOf(phase)}"`,
                     `source: ${tableOf(phase)} is base -> { group_by: c_${phase} is answer }`,
                  ]),
               ]);
               service = newService(env, failingFirstCommit);
               const run = await build();
               expect([run.status, run.manifest]).toEqual(["FAILED", null]);
               const warehouse = await env.getMalloyConnection("warehouse");
               for (const phase of PHASES) {
                  await warehouse.runSQL(
                     `COMMENT ON TABLE ${tableOf(phase)} IS ${comment === null ? "NULL" : `'${comment}'`}`,
                  );
                  await db.run(
                     "UPDATE materialization_targets SET phase = ? WHERE materialization_id = ? AND physical_name = ?",
                     [phase, run.id, tableOf(phase)],
                  );
               }
               expect(
                  (await repo.listMaterializationTargets(run.id))
                     .map((t) => [t.physicalTableName, t.phase])
                     .sort(),
               ).toEqual(PHASES.map((p) => [tableOf(p), p]).sort());
               const { rows } = await warehouse.runSQL(
                  "SELECT comment FROM duckdb_tables()",
               );
               expect(
                  rows.map((r) => parseBuildStampComment(r.comment)?.run),
               ).toEqual(
                  PHASES.map(() =>
                     comment === null ? undefined : ANOTHER_RUN.run,
                  ),
               );
               expect(run.id).not.toBe(ANOTHER_RUN.run);

               const warn = spyOn(logger, "warn");
               try {
                  await deletePackage();
                  const kept = PHASES.filter(isKept).map(tableOf).sort();
                  expect(await tablesIn(env)).toEqual(kept);
                  expect(keptWarnings(warn)).toEqual(warns ? kept : []);
               } finally {
                  warn.mockRestore();
               }
            });
         }

         it("a package delete drops an unmarked table a failed run had begun a delta on", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            service = newService(env, failingFirstCommit);
            const run = await build();
            await unmark();
            await db.run(
               "UPDATE materialization_targets SET phase = 'failed', delta_range = ? WHERE materialization_id = ?",
               ['{"start":1}', run.id],
            );
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete keeps an unmarked table whose name a run wrote on another connection only", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            service = newService(env, failingFirstCommit);
            const run = await build();
            await unmark();
            await db.run(
               "UPDATE materialization_targets SET statement_handles = ? WHERE materialization_id = ?",
               ['{"connectionName":"elsewhere"}', run.id],
            );
            expect(
               (await repo.listMaterializationTargets(run.id)).map((t) => [
                  t.phase,
                  t.statementHandles?.connectionName,
               ]),
            ).toEqual([["swapped", "elsewhere"]]);
            await deletePackage();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a package delete drops an unmarked table only the manifest of a run that carried it names", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            const built = await build();
            await publish("2.0.0", 1, "package", { detail: true });
            const carried = await build();
            expect(carried.status).toBe("MANIFEST_FILE_READY");
            expect(
               Object.values(carried.manifest?.entries ?? {})
                  .map((e) => e.physicalTableName)
                  .sort(),
            ).toEqual(["detail", "summary"]);
            expect(
               (await repo.listMaterializationTargets(carried.id)).map(
                  (t) => t.physicalTableName,
               ),
            ).toEqual(["detail"]);
            await repo.deleteMaterialization(built.id);
            await unmark();
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete drops an unmarked table Publisher named, whatever phase its run left it in", async () => {
            wireReclaim();
            await publishSources("1.0.0", [
               'source: base is warehouse.sql("SELECT 5 AS answer")',
               "#(materialize)",
               "source: summary is base -> { group_by: answer }",
            ]);
            service = newService(env, failingFirstCommit);
            const run = await build();
            const [table] = await tablesIn(env);
            expect(table).toMatch(/__p[0-9a-f]{8}$/);
            await (
               await env.getMalloyConnection("warehouse")
            ).runSQL(`COMMENT ON TABLE "${table}" IS NULL`);
            await db.run(
               "UPDATE materialization_targets SET phase = 'failed' WHERE materialization_id = ?",
               [run.id],
            );
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });

         it("a package delete finishes and leaves a view that holds a name a run was refused", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            const warehouse = await env.getMalloyConnection("warehouse");
            await warehouse.runSQL("CREATE VIEW summary AS SELECT 99 AS mine");
            await refusedRun();
            await deletePackage();
            expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
            const { rows } = await warehouse.runSQL(
               "SELECT view_name FROM duckdb_views() WHERE NOT internal",
            );
            expect(rows).toEqual([{ view_name: "summary" }]);
         });

         for (const where of ["the ownership probe", "the connection"]) {
            it(`a package delete finishes without a kept-table warning when ${where} finds the dataset gone`, async () => {
               wireReclaim();
               await publish("1.0.0", 1, "package");
               await plant();
               await refusedRun();
               const connection = await env.getMalloyConnection("warehouse");
               const gone = async () => {
                  throw new Error(
                     "Not found: Dataset proj:analytics was not found",
                  );
               };
               const failing =
                  where === "the connection"
                     ? spyOn(
                          env.peekVersion(PKG, "1.0.0")!,
                          "getMalloyConnection",
                       ).mockImplementation(gone)
                     : spyOn(connection, "runSQL").mockImplementation(gone);
               const warn = spyOn(logger, "warn");
               try {
                  await deletePackage();
                  expect(failing).toHaveBeenCalled();
                  expect(keptWarnings(warn)).toEqual([]);
               } finally {
                  warn.mockRestore();
                  failing.mockRestore();
               }
               expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
            });
         }

         it("a package delete keeps an unwritten table when only the ownership probe finds the dataset gone", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            await plant();
            await refusedRun();
            const connection = await env.getMalloyConnection("warehouse");
            const runSQL = connection.runSQL.bind(connection);
            let probes = 0;
            const failing = spyOn(connection, "runSQL").mockImplementation(
               async (sql, options) => {
                  if (/^\s*(DROP|COMMENT)\b/i.test(sql)) {
                     return runSQL(sql, options);
                  }
                  probes++;
                  throw new Error(
                     "Not found: Dataset proj:analytics was not found",
                  );
               },
            );
            try {
               await deletePackage();
            } finally {
               failing.mockRestore();
            }
            expect(probes).toBeGreaterThan(0);
            expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
            expect(await tablesIn(env)).toEqual(["summary"]);
         });

         it("a package delete drops a table marked as the package's that only a run which never began it records", async () => {
            wireReclaim();
            await publish("1.0.0", 1, "package");
            const built = await build();
            await publishTwoSteps("2.0.0");
            await stoppedRun();
            await repo.deleteMaterialization(built.id);
            await deletePackage();
            expect(await tablesIn(env)).toEqual([]);
         });
      });
   });

   describe("moving latest stops the other versions' package builds (SD-F9(ii))", () => {
      /** As main_server.ts wires it, onto whichever service is current. */
      const wireLatestMoved = () =>
         env.setLatestMovedHook((packageName, latest) =>
            service.abortNonLatestPackageBuilds(ENV, packageName, latest),
         );

      /**
       * A build of `version` held at its commit, still active: `release`
       * lets it go on, `aborted` reads its abort signal.
       */
      async function heldBuild(version: string) {
         let release!: () => void;
         const gate = new Promise<void>((resolve) => (release = resolve));
         let reached!: () => void;
         const atCommit = new Promise<void>((resolve) => (reached = resolve));
         service = newService(env, (real) => ({
            commitManifest: async (...args) => {
               reached();
               await gate;
               return real.commitManifest(...args);
            },
         }));
         const created = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse(version),
         });
         await atCommit;
         const controllers = (
            service as unknown as {
               lifecycle: {
                  runningAbortControllers: Map<string, AbortController>;
               };
            }
         ).lifecycle.runningAbortControllers;
         return {
            id: created.id,
            aborted: () => controllers.get(created.id)?.signal.aborted ?? true,
            release,
         };
      }

      it("a publish that promotes a new latest stops the old latest's build", async () => {
         wireLatestMoved();
         await publish("1.0.0", 1, "package");
         const held = await heldBuild("1.0.0");
         expect(held.aborted()).toBe(false);

         // On-publish promotion moves latest to 2.0.0.
         await publish("2.0.0", 2, "package");
         expect(held.aborted()).toBe(true);
         held.release();
         // Stopped at its commit: never recorded as built.
         expect((await settledRun(repo, service, held.id)).status).toBe(
            "CANCELLED",
         );
      });

      it("setting latest back stops the build of the version it moved from", async () => {
         wireLatestMoved();
         await publish("1.0.0", 1, "package");
         await publish("2.0.0", 2, "package");
         const held = await heldBuild("2.0.0");

         await env.getVersionService()!.setLatest(PKG, "1.0.0");
         expect(held.aborted()).toBe(true);
         held.release();
         expect((await settledRun(repo, service, held.id)).status).toBe(
            "CANCELLED",
         );
      });

      it("a build whose commit starts before the move's stop reaches it is still stopped: its commit finds latest moved", async () => {
         await publish("1.0.0", 1, "package");
         await publish("2.0.0", 2, "package");
         const held = await heldBuild("2.0.0");

         // No stop is sent (the hook is not wired): only the commit's own
         // check can see the move.
         await env.getVersionService()!.setLatest(PKG, "1.0.0");
         expect(held.aborted()).toBe(false);
         held.release();
         const settled = await settledRun(repo, service, held.id);
         expect(settled.status).toBe("CANCELLED");
         // The cancelled run binds nothing: the version it built answers
         // from what the store says it built, which is nothing.
         const [table] = await tablesIn(env);
         await tamper(table, 22);
         expect(await answerOf("2.0.0")).toBe(2);
      });

      for (const path of ["timeout", "throw"] as const) {
         it(`a move of latest that lands between a commit's last check and its final write still cancels the run, and rebinds its own version (load ${path})`, async () => {
            await publish("1.0.0", 1, "package");
            await publish("2.0.0", 2, "package");
            let loaded = false;
            // The load binds the run's tables into 2.0.0, then never reports
            // (it hangs past the commit's timeout) or throws: either way the
            // final write runs under the table lock alone, which a move of
            // latest does not take.
            service = newService(env, (real) => ({
               commitManifest: (
                  id,
                  entries,
                  failures,
                  metadata,
                  serve,
                  _ms,
                  guard,
               ) =>
                  real.commitManifest(
                     id,
                     entries,
                     failures,
                     metadata,
                     serve,
                     path === "timeout" ? 2_000 : undefined,
                     guard,
                  ),
               autoLoadManifest: async (
                  environment,
                  name,
                  entries,
                  versionId,
               ) => {
                  await real.autoLoadManifest(
                     environment,
                     name,
                     entries,
                     versionId,
                     async () => {},
                  );
                  loaded = true;
                  if (path === "throw") throw new Error("load failed");
                  await new Promise<never>(() => {});
               },
            }));
            // The move's registry write lands just before the final write,
            // after every check the run makes before it; no stop is sent.
            const realWrite = repo.updateMaterializationFrom.bind(repo);
            let moved = false;
            const write = spyOn(
               repo,
               "updateMaterializationFrom",
            ).mockImplementation(
               async (id, updates, fromStatuses, whileLatest) => {
                  if (updates.status === "MANIFEST_FILE_READY" && !moved) {
                     moved = true;
                     await repo.setLatestVersion(ENV_ID, PKG, "1.0.0");
                  }
                  return realWrite(id, updates, fromStatuses, whileLatest);
               },
            );
            let run: Materialization;
            try {
               run = await build({ versionId: VersionRef.parse("2.0.0") });
            } finally {
               write.mockRestore();
            }
            expect(loaded).toBe(true);
            expect(moved).toBe(true);
            expect(run.status).toBe("CANCELLED");
            // Rebound from the store, which records nothing built: the
            // version answers live, not from the table the run's load bound.
            const [table] = await tablesIn(env);
            await tamper(table, 22);
            expect(await answerOf("2.0.0")).toBe(2);
         });
      }

      for (const trigger of ["on_demand", "scheduler"] as const) {
         it(`a move of latest between a run's latest check and its record stops the run, and leaves latest's table as latest built it (${trigger})`, async () => {
            wireLatestMoved();
            await publish("1.0.0", 1, "package");
            await publish("2.0.0", 2, "package");
            await build({ versionId: VersionRef.parse("2.0.0") });
            const [table] = await tablesIn(env);
            // Told apart from a rebuild by either definition.
            await tamper(table, 22);
            await env.getVersionService()!.setLatest(PKG, "1.0.0");

            // The run reads latest (1.0.0), then latest moves back to
            // 2.0.0 before the run's record is written.
            const versions = env.getVersionService()!;
            const realLatestOf = versions.latestOf.bind(versions);
            let moved = false;
            const latestOf = spyOn(versions, "latestOf").mockImplementation(
               async (name: string) => {
                  const latest = await realLatestOf(name);
                  if (!moved) {
                     moved = true;
                     await versions.setLatest(PKG, "2.0.0");
                  }
                  return latest;
               },
            );
            let run: Materialization;
            try {
               run = await build({
                  versionId: VersionRef.parse("1.0.0"),
                  forceRefresh: true,
                  trigger,
               });
            } finally {
               latestOf.mockRestore();
            }
            expect(moved).toBe(true);
            expect(await versions.latestOf(PKG)).toBe("2.0.0");
            expect(run.status).toBe("CANCELLED");
            expect(await tablesIn(env)).toEqual([table]);
            expect(await answerOf("2.0.0")).toBe(22);
         });
      }
   });

   it("the startup pass finishes a deleted package's cleanup that a crash cut short", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await build({ versionId: VersionRef.parse("1.0.0") });
      await build({ versionId: VersionRef.parse("2.0.0") });
      // The server stops before the cleanup starts.
      env.setVersionDeletedHook(null);
      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const row = await repo.getPackageByName(ENV_ID, PKG);
            if (row) await repo.deletePackage(row.id);
         },
      });
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      expect((await tablesIn(env)).sort()).toEqual([TABLE_V1, TABLE_V2].sort());

      await restart();
      await service.reclaimer.reclaimArchivedVersions();
      expect(await tablesIn(env)).toEqual([]);
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("keeps a table it could not drop owed: it is named in a warning, its run stays naming it, and the startup pass drops it", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const v2 = await build({ versionId: VersionRef.parse("2.0.0") });

      // The delete's drop fails: every table is left.
      service = newService(env, (real) => {
         let failed = false;
         return {
            dropManifestEntries: async (...args) => {
               if (failed) return real.dropManifestEntries(...args);
               failed = true;
               return args[5];
            },
         };
      });
      const warn = spyOn(logger, "warn");
      try {
         await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
         await Promise.all(reclaims);
         const left = (warn.mock.calls as unknown as unknown[][]).filter(
            ([message]) => String(message).includes("could not drop"),
         );
         expect(left).toHaveLength(1);
         expect(JSON.stringify(left[0][1])).toContain(TABLE_V1);
      } finally {
         warn.mockRestore();
      }
      expect(await repo.getVersion(ENV_ID, PKG, "1.0.0")).toBeNull();
      // Its record stays, naming the table it still owes, so a retry finds it.
      expect(await statusOf(v1.id)).toBe("MANIFEST_FILE_READY");
      expect((await tablesIn(env)).sort()).toEqual([TABLE_V1, TABLE_V2].sort());

      await restart();
      await service.reclaimer.reclaimArchivedVersions();

      expect(await tablesIn(env)).toEqual([TABLE_V2]);
      expect(await statusOf(v1.id)).toBeNull();
      expect(await statusOf(v2.id)).toBe("MANIFEST_FILE_READY");
   });

   // A run a sweep failed (its process died mid-run) gives its tables back
   // the next time its package's build plan is derived, never at the sweep.
   describe("a swept run's tables", () => {
      /**
       * A run of `version` that built its tables and never committed, as a
       * dead process leaves it, settled by the store's open sweep on the
       * restart.
       */
      async function sweptRun(
         version: string,
         options: Parameters<
            MaterializationService["createMaterialization"]
         >[2] = {},
         {
            rowsReady = false,
         }: {
            /**
             * Killed at MANIFEST_ROWS_READY: the manifest the commit's first
             * write records is on the run. Otherwise none is, as for a run
             * killed while it built.
             */
            rowsReady?: boolean;
         } = {},
      ): Promise<Materialization> {
         let manifest: string | null = null;
         service = newService(env, (real) => ({
            ...failingFirstCommit(real),
            ...(rowsReady
               ? {
                    commitManifest: async (_id, entries) => {
                       manifest = JSON.stringify({
                          builtAt: new Date().toISOString(),
                          entries,
                          strict: false,
                       });
                       throw new Error("the process was killed");
                    },
                 }
               : {}),
         }));
         const built = await build({
            versionId: VersionRef.parse(version),
            ...options,
         });
         const earlierBoot = createRunLeasePolicy({
            bootId: "an-earlier-boot",
         });
         await db.run(
            "UPDATE materializations SET status = 'MANIFEST_ROWS_READY', manifest = ?, active_key = ?, completed_at = NULL, error = NULL, lease_owner = ?, lease_expires_at = ? WHERE id = ?",
            [
               manifest,
               `${ENV_ID}|${PKG}@${version}`,
               ownerOf(earlierBoot),
               new Date(Date.now() + 60_000).toISOString(),
               built.id,
            ],
         );
         await failInterruptedMaterializations(db);
         await restart();
         const swept = (await repo.getMaterializationById(built.id))!;
         expect([swept.status, swept.error]).toEqual([
            "FAILED",
            INTERRUPTED_RUN_ERROR,
         ]);
         return swept;
      }

      const targetsOf = async (id: string) =>
         writeTargetsIn(
            (await repo.getMaterializationById(id))?.metadata ?? null,
         ).map((t) => t.physicalTableName);

      it("are left by the sweep while no plan is derived", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0");
         expect((await tablesIn(env)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
         expect((await targetsOf(swept.id)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
      });

      it("are dropped when a load derives the plan, and the run no longer records them", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0");
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual([]);
         expect(await targetsOf(swept.id)).toEqual([]);
         expect(await statusOf(swept.id)).toBe("FAILED");
      });

      it("marks a swept run that left no target open as repaired, so no later load reads its targets", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0");
         expect(swept.metadata?.targetsRepaired).toBeUndefined();
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(
            (await repo.getMaterializationById(swept.id))?.metadata
               ?.targetsRepaired,
         ).toBe(true);
      });

      it("are dropped when another run derives the plan, and that run's own tables stay", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         await publish("2.0.0", 2, "version");
         await sweptRun("1.0.0");
         const v2 = await build({ versionId: VersionRef.parse("2.0.0") });
         expect(v2.status).toBe("MANIFEST_FILE_READY");
         expect(await tablesIn(env)).toEqual([TABLE_V2]);
      });

      it("keep a table at an author's name= when the run was killed before its manifest named it", async () => {
         // Under `scope: package` the table is the author's exact name=. A
         // run killed while it built may never have reached the ownership
         // check, so the name may hold a table it did not write.
         await publish("1.0.0", 1, "package");
         const swept = await sweptRun("1.0.0");
         expect(await tablesIn(env)).toEqual(["summary"]);
         expect(await targetsOf(swept.id)).toEqual(["summary"]);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual(["summary"]);
         // Still recorded, for a reclaim that may drop it.
         expect(await targetsOf(swept.id)).toEqual(["summary"]);
      });

      it("drop a table at an author's name= that a run killed at MANIFEST_ROWS_READY built, with no next build", async () => {
         await publish("1.0.0", 1, "package", { detail: true });
         const swept = await sweptRun("1.0.0", {}, { rowsReady: true });
         expect(Object.keys(swept.manifest?.entries ?? {})).toHaveLength(2);
         expect((await tablesIn(env)).sort()).toEqual(["detail", "summary"]);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual([]);
         expect(await targetsOf(swept.id)).toEqual([]);
         expect(
            (await repo.getMaterializationById(swept.id))?.metadata
               ?.sweptReclaimed,
         ).toBe(true);
      });

      it("leave a table a later release's ingest filled when the run was killed at MANIFEST_ROWS_READY, and drop the run's other table", async () => {
         await publish("1.0.0", 1, "package", { detail: true });
         const swept = await sweptRun("1.0.0", {}, { rowsReady: true });
         await recordAsIngested(swept.id, "summary");
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual(["summary"]);
         expect(await targetsOf(swept.id)).toEqual(["summary"]);
      });

      it("leave an ingest's table whose name ends the way Publisher's own do, and drop the run's other table", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0", {}, { rowsReady: true });
         await recordAsIngested(swept.id, TABLE_V1);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await targetsOf(swept.id)).toEqual([TABLE_V1]);
      });

      it("leave a table only the killed run's recorded write marks as an ingest's, and drop the run's other table", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0");
         await recordAsIngested(swept.id, TABLE_V1);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
         expect(await targetsOf(swept.id)).toEqual([TABLE_V1]);
      });

      it("keep the author-named table the previous good build serves, which the killed run swapped onto, and drop the one only the killed run built", async () => {
         await publish("1.0.0", 1, "package");
         const served = await build({ versionId: VersionRef.parse("1.0.0") });
         expect(served.status).toBe("MANIFEST_FILE_READY");
         // 2.0.0, now latest, keeps `summary` as 1.0.0 built it, and adds
         // `detail`, a name no committed run holds.
         await publish("2.0.0", 1, "package", { detail: true });
         const swept = await sweptRun(
            "2.0.0",
            { forceRefresh: true },
            { rowsReady: true },
         );
         expect((await targetsOf(swept.id)).sort()).toEqual([
            "detail",
            "summary",
         ]);
         expect(
            Object.values(swept.manifest?.entries ?? {})
               .map((e) => e.physicalTableName)
               .sort(),
         ).toEqual(["detail", "summary"]);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual(["summary"]);
         // Latest still answers from the table.
         await tamper("summary", 7);
         expect(await answerOf("2.0.0")).toBe(7);
         // Kept, and still recorded for a reclaim once nothing keeps it.
         expect(await targetsOf(swept.id)).toEqual(["summary"]);
      });

      it("never drop an incremental target a committed run names when a refresh into it was killed at MANIFEST_ROWS_READY", async () => {
         const warehouse = await env.getMalloyConnection("warehouse");
         await warehouse.runSQL(
            "CREATE TABLE events AS SELECT 1 AS answer, DATE '2024-01-01' AS d",
         );
         await publish("1.0.0", 1, "package", { incremental: true });
         const seeded = await build({ versionId: VersionRef.parse("1.0.0") });
         expect(seeded.status).toBe("MANIFEST_FILE_READY");
         await warehouse.runSQL(
            "INSERT INTO events VALUES (1, DATE '2024-01-02')",
         );
         // The refresh writes `summary` in place, and builds `detail`.
         await publish("2.0.0", 2, "package", {
            incremental: true,
            detail: true,
         });
         const swept = await sweptRun("2.0.0", {}, { rowsReady: true });
         expect(
            Object.values(swept.manifest?.entries ?? {})
               .map((e) => e.physicalTableName)
               .sort(),
         ).toEqual(["detail", "summary"]);
         expect((await targetsOf(swept.id)).sort()).toEqual([
            "detail",
            "summary",
         ]);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect((await tablesIn(env)).sort()).toEqual(["events", "summary"]);
         expect(await targetsOf(swept.id)).toEqual(["summary"]);
         // Latest still answers from the table.
         await tamper("summary", 7);
         expect(await answerOf("2.0.0")).toBe(7);
      });

      /**
       * A service whose reclaim drops hold the first `DROP TABLE` until
       * `release`, its swept-run deadline 50 ms; `drops` lists each
       * `DROP TABLE` issued.
       */
      function slowFirstDrop() {
         const drops: string[] = [];
         let release!: () => void;
         const gate = new Promise<void>((r) => (release = r));
         const slow = (connection: unknown) =>
            connection &&
            new Proxy(connection as object, {
               get(target, name) {
                  const value = Reflect.get(target, name) as unknown;
                  if (name !== "runSQL" || typeof value !== "function") {
                     return typeof value === "function"
                        ? value.bind(target)
                        : value;
                  }
                  return async (sql: string, ...rest: unknown[]) => {
                     if (/^DROP TABLE/i.test(sql)) {
                        drops.push(sql);
                        if (drops.length === 1) await gate;
                     }
                     return value.call(target, sql, ...rest);
                  };
               },
            });
         service = newService(env, (real) => ({
            dropManifestEntries: (...args) => {
               const connectionFor = args[7];
               args[7] = async (name: string) =>
                  slow(await connectionFor(name)) as never;
               return real.dropManifestEntries(...args);
            },
         }));
         (
            service.reclaimer as unknown as {
               deps: { sweptDropDeadlineMs?: number };
            }
         ).deps.sweptDropDeadlineMs = 50;
         const firstDropHeld = async () => {
            while (drops.length === 0) {
               await new Promise((r) => setTimeout(r, 5));
            }
            // Past the deadline.
            await new Promise((r) => setTimeout(r, 150));
         };
         return { drops, release, firstDropHeld };
      }

      const settledFlag = (promise: Promise<unknown>) => {
         const state = { settled: false };
         void promise.finally(() => (state.settled = true));
         return state;
      };

      it("start no drop past the deadline, and hold the locks until the drop running settles", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         const swept = await sweptRun("1.0.0");
         const { drops, release, firstDropHeld } = slowFirstDrop();
         const warn = spyOn(logger, "warn");
         try {
            const pass = service.reclaimSweptRunTables(ENV, PKG);
            const passed = settledFlag(pass);
            await firstDropHeld();
            expect(passed.settled).toBe(false);
            release();
            await pass;
            expect(
               (warn.mock.calls as unknown as unknown[][]).map(
                  ([, fields]) => fields,
               ),
            ).toContainEqual({ code: SWEPT_DROP_TIMED_OUT_CODE });
         } finally {
            warn.mockRestore();
         }
         // The held drop finished; the other table was never tried.
         const [dropped] = [TABLE_V1, DETAIL_V1].filter((t) =>
            drops[0].includes(t),
         );
         const other = dropped === TABLE_V1 ? DETAIL_V1 : TABLE_V1;
         expect(drops.some((sql) => sql.includes(other))).toBe(false);
         expect(await tablesIn(env)).toEqual([other]);
         expect(await targetsOf(swept.id)).toEqual([other]);
         expect(
            (await repo.getMaterializationById(swept.id))?.metadata
               ?.sweptReclaimed,
         ).toBeUndefined();
      });

      it("never take a table from a run started while a drop is held", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         await sweptRun("1.0.0");
         const { release, firstDropHeld } = slowFirstDrop();
         const pass = service.reclaimSweptRunTables(ENV, PKG);
         await firstDropHeld();
         // The run's start waits on the package's table lock.
         const rebuilt = build({ versionId: VersionRef.parse("1.0.0") });
         const started = settledFlag(rebuilt);
         await new Promise((r) => setTimeout(r, 100));
         expect(started.settled).toBe(false);
         release();
         await pass;
         expect((await rebuilt).status).toBe("MANIFEST_FILE_READY");
         expect((await tablesIn(env)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
         expect(await answerOf("1.0.0")).toBe(1);
      });

      it("keep a table a served version is still bound to", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         // 1.0.0 commits, and is served from, both tables.
         const served = await build({ versionId: VersionRef.parse("1.0.0") });
         await tamper(TABLE_V1, 7);
         // A rebuild writes the same tables, and is swept.
         const swept = await sweptRun("1.0.0", { forceRefresh: true });
         expect(await answerOf("1.0.0")).toBe(1);
         // With the committed run's record gone, only the loaded copy's
         // binding says the tables are served.
         await db.run("DELETE FROM materializations WHERE id = ?", [served.id]);
         repo = createDuckDBRepository(db);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect((await tablesIn(env)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
         expect(await answerOf("1.0.0")).toBe(1);
         // Still recorded, for the version's archive once nothing keeps
         // them; decided, so the next derivation does not ask again.
         expect((await targetsOf(swept.id)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
         expect(
            (await repo.getMaterializationById(swept.id))?.metadata
               ?.sweptReclaimed,
         ).toBe(true);
      });

      it("keep a table a live run of the package writes, and drop the rest", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         await sweptRun("1.0.0");
         // Another version's run, still going, records writing summary's
         // table.
         await db.run(
            "INSERT INTO materializations (id, environment_id, package_name, status, active_key, metadata, created_at, updated_at, version) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?)",
            [
               "live-run",
               ENV_ID,
               PKG,
               `${ENV_ID}|${PKG}@2.0.0`,
               JSON.stringify({ mode: "auto", writesTables: [TABLE_V1] }),
               new Date().toISOString(),
               new Date().toISOString(),
               "2.0.0",
            ],
         );
         repo = createDuckDBRepository(db);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect(await tablesIn(env)).toEqual([TABLE_V1]);
      });

      it("are all kept while another run of the package has not recorded what it writes", async () => {
         await publish("1.0.0", 1, "version", { detail: true });
         await sweptRun("1.0.0");
         await db.run(
            "INSERT INTO materializations (id, environment_id, package_name, status, active_key, metadata, created_at, updated_at, version) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?)",
            [
               "starting-run",
               ENV_ID,
               PKG,
               `${ENV_ID}|${PKG}@2.0.0`,
               JSON.stringify({ mode: "auto" }),
               new Date().toISOString(),
               new Date().toISOString(),
               "2.0.0",
            ],
         );
         repo = createDuckDBRepository(db);
         await service.reclaimSweptRunTables(ENV, PKG);
         expect((await tablesIn(env)).sort()).toEqual(
            [DETAIL_V1, TABLE_V1].sort(),
         );
      });
   });
});

// ---------------------------------------------------------------------------
// The production wiring: a real EnvironmentStore, its archive hook and its
// startup sweep registered exactly as main_server.ts registers them.
// ---------------------------------------------------------------------------

describe("the archive hook and the startup sweep, as main_server.ts wires them", () => {
   const ENV = "wired";
   const TABLE_V1 = versionTable(ENV, "1.0.0");
   const TABLE_V2 = versionTable(ENV, "2.0.0");

   let root: string;
   let serverRoot: string;
   let sourcesPath: string;
   /** The variables the next server starts with; a case changes them first. */
   let env: Record<string, string>;
   const restores: Array<() => void> = [];
   const opened: EnvironmentStore[] = [];

   interface Server {
      store: EnvironmentStore;
      service: MaterializationService;
      /** Every reclaimVersionTables call, and the reclaims it started. */
      calls: string[][];
      reclaims: Promise<void>[];
      /** The startup sweep, when wired. */
      sweep: Promise<void>;
   }

   /**
    * A server over `serverRoot`. With `wired`, its archive hook and startup
    * sweep are registered as main_server.ts registers them (the closures below
    * are main_server.ts's, verbatim); without, it is a process that stops before
    * any reclaim runs. reclaimVersionTables is observed, never replaced.
    */
   async function openServer({ wired = true } = {}): Promise<Server> {
      restores.push(installSettings({ env, cwd: serverRoot }).restore);
      const store = startedStore(new EnvironmentStore(serverRoot));
      opened.push(store);
      const materializationService = new MaterializationService(store);
      const calls: string[][] = [];
      const reclaims: Promise<void>[] = [];
      const reclaim =
         materializationService.reclaimer.reclaimVersionTables.bind(
            materializationService.reclaimer,
         );
      spyOn(
         materializationService.reclaimer,
         "reclaimVersionTables",
      ).mockImplementation(
         (
            ...args: Parameters<
               MaterializationService["reclaimer"]["reclaimVersionTables"]
            >
         ) => {
            calls.push([...args]);
            const started = reclaim(...args);
            reclaims.push(started);
            return started;
         },
      );
      const environmentStore = store;
      let sweep: Promise<void> = Promise.resolve();
      if (wired) {
         // Archiving a version reclaims the tables it alone owns, in the background.
         environmentStore.setVersionArchivedHook(
            (environmentName, packageName, versionId) => {
               // Counted for the memory governor until its drops settle.
               locks.detach(() =>
                  trackBackgroundWork(() =>
                     materializationService.reclaimer.reclaimVersionTables(
                        environmentName,
                        packageName,
                        versionId,
                     ),
                  ),
               );
            },
         );
         // Deleting a version stops its builds and reclaims those tables, in the
         // background, once its row is gone.
         environmentStore.setVersionDeletedHook(
            (environmentName, packageName, versionId) => {
               locks.detach(() =>
                  trackBackgroundWork(() =>
                     materializationService.reclaimer.cleanUpDeletedVersion(
                        environmentName,
                        packageName,
                        versionId,
                     ),
                  ),
               );
            },
         );
         // A publish of a version id a delete freed first reclaims what the deleted
         // version still owes, if that delete's cleanup has not run yet.
         environmentStore.setOwedReclaimHook(
            (environment, packageName, versionId) =>
               materializationService.reclaimer.reclaimOwedNow(
                  environment,
                  packageName,
                  versionId,
               ),
         );
         // A reclaim that a crash cut short is finished once the environments have
         // loaded: nothing else would start it again.
         // (main_server.ts spawns it with trackBackgroundWorkAfter, which
         // returns nothing to await; this is the same spawn, kept awaitable.)
         sweep = environmentStore.finishedInitialization.then(
            () =>
               trackBackgroundWork(() =>
                  materializationService.reclaimer.reclaimArchivedVersions(),
               ),
            () => undefined,
         );
      }
      await store.finishedInitialization;
      return {
         store,
         service: materializationService,
         calls,
         reclaims,
         sweep,
      };
   }

   async function closeServer(server: Server): Promise<void> {
      for (const environment of server.store.getLoadedEnvironments()) {
         await environment.closeAllConnections().catch(() => undefined);
      }
      await server.store.storageManager.close();
      opened.splice(opened.indexOf(server.store), 1);
   }

   async function publish(
      server: Server,
      version: string,
      answer: number,
      scope: Scope = "version",
   ) {
      const location = writePackage(sourcesPath, PKG, version, answer, scope);
      await new PackageController(
         server.store,
         testRetrieval(server.store),
      ).addPackage(ENV, {
         name: PKG,
         location,
      } as never);
   }

   async function build(
      server: Server,
      versionId: string,
   ): Promise<Materialization> {
      const created = await server.service.createMaterialization(ENV, PKG, {
         versionId: VersionRef.parse(versionId),
      });
      return settledRun(
         server.store.storageManager.getRepository(),
         server.service,
         created.id,
      );
   }

   async function archive(server: Server, version: string): Promise<void> {
      const answered = await new VersionController(server.store).updateVersion(
         ENV,
         PKG,
         version,
         { archived: true },
      );
      expect(answered.archived).toBe(true);
   }

   async function tables(server: Server): Promise<string[]> {
      return tablesIn(
         await server.store.getEnvironment(parseEnvironmentName(ENV), false),
      );
   }

   const statusOf = async (server: Server, id: string) =>
      (
         await server.store.storageManager
            .getRepository()
            .getMaterializationById(id)
      )?.status ?? null;

   beforeEach(() => {
      env = { ...ALLOW_SETUP_SQL };
      root = fs.realpathSync(
         fs.mkdtempSync(
            path.join(os.tmpdir(), "materialization-reclaim-wired-"),
         ),
      );
      serverRoot = path.join(root, "server");
      sourcesPath = path.join(root, "sources");
      fs.mkdirSync(serverRoot);
   });

   afterEach(async () => {
      for (const store of opened.splice(0)) {
         for (const environment of store.getLoadedEnvironments()) {
            await environment.closeAllConnections().catch(() => undefined);
         }
         await store.storageManager.close().catch(() => undefined);
      }
      while (restores.length) restores.pop()!();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("archiving a version of an environment created at runtime reclaims its auto-run tables", async () => {
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      await publish(server, "1.0.0", 1);
      await publish(server, "2.0.0", 2);
      const v1 = await build(server, "1.0.0");
      const v2 = await build(server, "2.0.0");
      expect(await tables(server)).toEqual([TABLE_V1, TABLE_V2]);

      await archive(server, "1.0.0");
      await Promise.all(server.reclaims);

      // Started by the archive, for this environment, package and version.
      expect(server.calls).toEqual([[ENV, PKG, "1.0.0"]]);
      expect(await tables(server)).toEqual([TABLE_V2]);
      expect(await statusOf(server, v1.id)).toBeNull();
      expect(await statusOf(server, v2.id)).toBe("MANIFEST_FILE_READY");
   });

   /** A warehouse-value row retrieval keeps for `PKG`, and the hook main_server installs to purge it. */
   async function retrievalRowsFor(server: Server) {
      const db = server.store.storageManager.getDuckDbConnection();
      await db.run(
         `INSERT INTO dimension_value_reads (environment_name, package_name, dimension_key, givens, read_key, truncated, read_values, read_at)
          VALUES (?, ?, 'k', '', 'rk', FALSE, '[["a warehouse value", 1]]', ?)`,
         [ENV, PKG, new Date().toISOString()],
      );
      const retrieval = new RetrievalService(
         server.store,
         server.store.storageManager,
      );
      const hookTxs: unknown[] = [];
      server.store.setPackageDeletedHook((environmentName, packageName, tx) => {
         hookTxs.push(tx);
         return retrieval.purge(environmentName, packageName, tx);
      });
      const rows = async () =>
         Number(
            (
               await db.get<{ n: number }>(
                  "SELECT count(*) AS n FROM dimension_value_reads WHERE package_name = ?",
                  [PKG],
               )
            )?.n,
         );
      const packageRows = async () =>
         Number(
            (
               await db.get<{ n: number }>(
                  "SELECT count(*) AS n FROM packages WHERE name = ?",
                  [PKG],
               )
            )?.n,
         );
      return { db, rows, packageRows, hookTxs };
   }

   async function removeLastVersion(server: Server) {
      const environment = await server.store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      // Straight through the version rules, as a publish the delete waited
      // for removes the package, with no controller in between.
      return environment.getVersionService()!.deleteVersion(PKG, "1.0.0");
   }

   it("removing a package with its last version purges its retrieval rows in the transaction that deletes the package row", async () => {
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      await publish(server, "1.0.0", 1);
      const { rows, packageRows, hookTxs } = await retrievalRowsFor(server);
      expect(await rows()).toBe(1);

      const deleted = await removeLastVersion(server);

      expect(deleted.packageRemoved).toBe(true);
      // Awaited and on the row's own transaction, not fired afterwards.
      expect(hookTxs).toHaveLength(1);
      expect(hookTxs[0]).toBeDefined();
      expect(await packageRows()).toBe(0);
      expect(await rows()).toBe(0);
   });

   it("leaves the retrieval rows, and runs no purge, when the package row's delete fails", async () => {
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      await publish(server, "1.0.0", 1);
      const { db, rows, packageRows, hookTxs } = await retrievalRowsFor(server);

      const failing = failNthWrite(db, 1, /^\s*DELETE FROM packages\b/i);
      await expect(removeLastVersion(server)).rejects.toThrow(
         "injected failure",
      );
      failing.restore();

      // Neither the package row nor what is keyed by it went, and nothing
      // purged on its own: the rows are still owned, and a retry removes both.
      expect(hookTxs).toEqual([]);
      expect(await packageRows()).toBe(1);
      expect(await rows()).toBe(1);
   });

   it.skipIf(process.platform === "win32")(
      "a failure between removing a package's last version row and its package row leaves both rows, and the boot after it reports no load error for the package",
      async () => {
         const server = await openServer();
         await server.sweep;
         await server.store.addEnvironment({
            name: ENV,
            connections: [WAREHOUSE],
         } as never);
         await publish(server, "1.0.0", 1);
         const db = server.store.storageManager.getDuckDbConnection();
         const rows = async (table: "versions" | "packages") =>
            Number(
               (
                  await db.get<{ n: number }>(
                     `SELECT count(*) AS n FROM ${table} WHERE ${table === "packages" ? "name" : "package_name"} = ?`,
                     [PKG],
                  )
               )?.n,
            );
         expect([await rows("versions"), await rows("packages")]).toEqual([
            1, 1,
         ]);

         // The package-row delete is the write after the version row's.
         const failing = failNthWrite(db, 1, /^\s*DELETE FROM packages\b/i);
         await expect(removeLastVersion(server)).rejects.toThrow(
            "injected failure",
         );
         failing.restore();

         // Both rows or neither: never a package row with no versions.
         expect([await rows("versions"), await rows("packages")]).toEqual([
            1, 1,
         ]);
         await closeServer(server);

         const after = await openServer();
         await after.sweep;
         const status = await after.store.getStatus();
         expect(JSON.stringify(status.loadErrors ?? [])).not.toContain(PKG);
      },
   );

   it("deleting a version through the controller drops its own tables and frees its id", async () => {
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      await publish(server, "1.0.0", 1);
      await publish(server, "2.0.0", 2);
      const v1 = await build(server, "1.0.0");
      const v2 = await build(server, "2.0.0");
      expect(await tables(server)).toEqual([TABLE_V1, TABLE_V2]);

      const answered = await new VersionController(server.store).deleteVersion(
         ENV,
         PKG,
         "1.0.0",
      );
      expect(answered.id).toBe("1.0.0");
      // The cleanup runs after the delete answers: it stops the version's
      // builds, then reclaims.
      const deadline = Date.now() + 30_000;
      while (server.calls.length === 0 && Date.now() < deadline) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await Promise.all(server.reclaims);
      expect(server.calls).toEqual([[ENV, PKG, "1.0.0"]]);
      expect(await tables(server)).toEqual([TABLE_V2]);
      expect(await statusOf(server, v1.id)).toBeNull();
      expect(await statusOf(server, v2.id)).toBe("MANIFEST_FILE_READY");
      // The id is free again: other content publishes under it.
      await publish(server, "1.0.0", 11);
      const again = await new VersionController(server.store).getVersion(
         ENV,
         PKG,
         "1.0.0",
      );
      expect(again.archived).toBe(false);
   });

   /** Wait for the cleanups a delete or archive started to be called and settle. */
   async function cleanupsSettled(
      server: Server,
      calls: number,
   ): Promise<void> {
      const deadline = Date.now() + 30_000;
      while (server.calls.length < calls && Date.now() < deadline) {
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await Promise.all(server.reclaims);
   }

   /** What a version's `summary` answers, and so which table it reads. */
   async function answerOf(server: Server, versionId: string): Promise<number> {
      const environment = await server.store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      const pkg = await environment.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(versionId),
      });
      const result = await pkg
         .getModel("model.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: summary -> { select: answer }",
         });
      const rows = (
         result as unknown as { compactResult?: { answer: number }[] }
      ).compactResult;
      return Number(rows![0].answer);
   }

   /** A table name in the shape a control plane assigns. */
   const hostTable = (version: string) =>
      `a1b2c3d4e5f6__v${version.replace(/\./g, "_")}__g001__0badc0de`;

   /**
    * Build a version as a control plane does: from buildInstructions into the
    * table it names, then bind the version to that build's manifest and make
    * it `latest`.
    */
   async function buildAsHost(
      server: Server,
      version: string,
   ): Promise<Materialization> {
      const environment = await server.store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      const versions = new VersionController(server.store);
      const plan = (
         await environment.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(version),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources).find(
         (s) => s.name === "summary",
      )!;
      const created = await server.service.createMaterialization(ENV, PKG, {
         versionId: VersionRef.parse(version),
         buildInstructions: [
            {
               sourceID: source.sourceID,
               sourceEntityId: source.sourceEntityId,
               physicalTableName: hostTable(version),
               generation: 1,
               realization: "COPY",
            },
         ] as never,
      });
      const run = await settledRun(
         server.store.storageManager.getRepository(),
         server.service,
         created.id,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const manifestFile = path.join(root, `manifest-${version}.json`);
      fs.writeFileSync(manifestFile, JSON.stringify(run.manifest));
      await versions.setManifest(ENV, PKG, version, {
         manifestLocation: manifestFile,
      });
      await versions.setLatest(ENV, PKG, { version });
      return run;
   }

   // Every way a version leaves service, for a package built standalone
   // (auto-runs) and one built as a control plane builds it
   // (buildInstructions, a bound manifest, `latest` moved explicitly), under
   // each scope. Only a standalone `scope: version` version's own tables are
   // ever dropped: an orchestrated run's tables are its caller's, and
   // `scope: package` tables are shared.
   type Mode = "standalone" | "orchestrated";
   type Action =
      | "archive a version"
      | "delete a version"
      | "delete the only version"
      | "delete the package";
   const ACTIONS: Action[] = [
      "archive a version",
      "delete a version",
      "delete the only version",
      "delete the package",
   ];
   for (const mode of ["standalone", "orchestrated"] as Mode[]) {
      for (const scope of ["version", "package"] as Scope[]) {
         for (const action of ACTIONS) {
            const drops = mode === "standalone" && scope === "version";
            it(`${mode}, scope: ${scope}: ${action} ${drops ? "drops that version's own tables" : "drops no table"}`, async () => {
               // A control plane's mode: a publish never moves `latest`.
               if (mode === "orchestrated") {
                  env.PUBLISHER_VERSION_PROMOTION = "explicit";
               }
               const server = await openServer();
               await server.sweep;
               await server.store.addEnvironment({
                  name: ENV,
                  connections: [WAREHOUSE],
               } as never);
               const versions = new VersionController(server.store);
               const published =
                  action === "delete the only version"
                     ? ["1.0.0"]
                     : ["1.0.0", "2.0.0"];
               const affected =
                  action === "delete the package" ? published : ["1.0.0"];
               const packageGone =
                  action === "delete the package" ||
                  action === "delete the only version";

               // Each version published, then built: its table and its run.
               const built = new Map<
                  string,
                  { table: string; run: Materialization }
               >();
               for (const [i, version] of published.entries()) {
                  await publish(server, version, i + 1, scope);
                  if (mode === "orchestrated") {
                     built.set(version, {
                        table: hostTable(version),
                        run: await buildAsHost(server, version),
                     });
                  } else {
                     built.set(version, {
                        table:
                           scope === "version"
                              ? versionTable(ENV, version)
                              : "summary",
                        run: await build(server, version),
                     });
                  }
               }
               const before = [
                  ...new Set([...built.values()].map((b) => b.table)),
               ].sort();
               expect(await tables(server)).toEqual(before);

               switch (action) {
                  case "archive a version":
                     await versions.updateVersion(ENV, PKG, "1.0.0", {
                        archived: true,
                     });
                     break;
                  case "delete a version":
                  case "delete the only version":
                     await versions.deleteVersion(ENV, PKG, "1.0.0");
                     break;
                  case "delete the package":
                     await new PackageController(
                        server.store,
                        testRetrieval(server.store),
                     ).deletePackage(ENV, PKG);
                     break;
               }

               // The cleanup ran for every version the action took out, so
               // a table that stays was kept, not missed.
               await cleanupsSettled(server, affected.length);
               expect(server.calls.map((call) => call[2]).sort()).toEqual(
                  affected,
               );
               const dropped = drops
                  ? affected.map((version) => built.get(version)!.table)
                  : [];
               expect(await tables(server)).toEqual(
                  before.filter((table) => !dropped.includes(table)),
               );
               for (const version of published) {
                  const reclaimed = drops && affected.includes(version);
                  expect(
                     await statusOf(server, built.get(version)!.run.id),
                  ).toBe(
                     packageGone || reclaimed ? null : "MANIFEST_FILE_READY",
                  );
               }
               if (!packageGone) {
                  // The version left in service still answers from its table.
                  expect(await answerOf(server, "2.0.0")).toBe(2);
               }
            });
         }
      }
   }

   it("an unversioned package's delete still drops nothing and starts no cleanup, as before versions", async () => {
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      // Installed in place from a location, as an earlier release with
      // versioning off left it; a publish today makes a version.
      const location = writePackage(sourcesPath, PKG, "1.0.0", 1, "package");
      const environment = await server.store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      await environment.installPackage(
         PKG,
         (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
         { update: { location } },
      );
      await server.store.addPackageToDatabase(ENV, PKG);
      // The run asks for its swept runs' tables once it has recorded, as
      // every auto-run does before it builds, where each of its own lives.
      const recorded: string[][] = [];
      // And keeps its own tables, recorded or not (an orchestrated run's
      // record names none).
      const ownWrites: string[] = [];
      const reclaimSwept = spyOn(
         server.service,
         "reclaimSweptRunTables",
      ).mockImplementation(async (_environmentName, _packageName, ownRun) => {
         const own = await server.store.storageManager
            .getRepository()
            .getMaterializationById(ownRun!.id);
         ownWrites.push(...ownRun!.writes);
         recorded.push(
            ...writeTargetsIn(own?.metadata ?? null).map((t) => [
               t.connectionName,
               t.physicalTableName,
            ]),
         );
      });
      const created = await server.service.createMaterialization(ENV, PKG, {});
      const run = await settledRun(
         server.store.storageManager.getRepository(),
         server.service,
         created.id,
      );
      reclaimSwept.mockRestore();
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(await tables(server)).toEqual(["summary"]);
      expect(recorded).toEqual([["warehouse", "summary"]]);
      expect(ownWrites).toEqual(["summary"]);

      await new PackageController(
         server.store,
         testRetrieval(server.store),
      ).deletePackage(ENV, PKG);
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(server.calls).toEqual([]);
      expect(await tables(server)).toEqual(["summary"]);
      expect(await statusOf(server, run.id)).toBeNull();
   });

   it("orchestrated, end to end: archive, delete and package delete in turn leave the tables a control plane built holding what it wrote", async () => {
      env.PUBLISHER_VERSION_PROMOTION = "explicit";
      const server = await openServer();
      await server.sweep;
      await server.store.addEnvironment({
         name: ENV,
         connections: [WAREHOUSE],
      } as never);
      const versions = new VersionController(server.store);
      await publish(server, "1.0.0", 1);
      const run1 = await buildAsHost(server, "1.0.0");
      await publish(server, "2.0.0", 2);
      const run2 = await buildAsHost(server, "2.0.0");
      const [HOST_V1, HOST_V2] = [hostTable("1.0.0"), hostTable("2.0.0")];
      expect(await tables(server)).toEqual([HOST_V1, HOST_V2]);
      // Each version serves from the table its manifest binds.
      const connection = await (
         await server.store.getEnvironment(parseEnvironmentName(ENV), false)
      ).getMalloyConnection("warehouse");
      await connection.runSQL(`UPDATE ${HOST_V1} SET answer = 101`);
      await connection.runSQL(`UPDATE ${HOST_V2} SET answer = 202`);
      expect(await answerOf(server, "1.0.0")).toBe(101);
      expect(await answerOf(server, "2.0.0")).toBe(202);

      await versions.updateVersion(ENV, PKG, "1.0.0", {
         archived: true,
      });
      await cleanupsSettled(server, 1);
      expect(await tables(server)).toEqual([HOST_V1, HOST_V2]);
      expect(await statusOf(server, run1.id)).toBe("MANIFEST_FILE_READY");

      await versions.deleteVersion(ENV, PKG, "1.0.0");
      await cleanupsSettled(server, 2);
      expect(await tables(server)).toEqual([HOST_V1, HOST_V2]);
      expect(await statusOf(server, run1.id)).toBe("MANIFEST_FILE_READY");
      expect(await answerOf(server, "2.0.0")).toBe(202);

      await new PackageController(
         server.store,
         testRetrieval(server.store),
      ).deletePackage(ENV, PKG);
      await cleanupsSettled(server, 3);
      expect(server.calls).toEqual([
         [ENV, PKG, "1.0.0"],
         [ENV, PKG, "1.0.0"],
         [ENV, PKG, "2.0.0"],
      ]);
      expect(await tables(server)).toEqual([HOST_V1, HOST_V2]);
      // Nothing rebuilt or truncated them.
      const kept = await connection.runSQL(
         `SELECT (SELECT answer FROM ${HOST_V1}) AS v1, (SELECT answer FROM ${HOST_V2}) AS v2`,
      );
      expect(kept.rows).toEqual([{ v1: 101, v2: 202 }]);
      // The package's run records went with it, as deleting a package does.
      expect(await statusOf(server, run2.id)).toBeNull();
   });

   // Skipped on Windows, where DuckDB keeps the OS handle on a file database
   // after close(), so the restarted store, in this same process, cannot open
   // the warehouse file again ("being used by another process"); the same
   // limitation as materialization_build_session.spec.ts. POSIX releases it.
   // The reclaim itself runs on Windows in the test above.
   it.skipIf(process.platform === "win32")(
      "after a restart, the startup sweep finishes a reclaim that never ran, and an environment reloaded from the database reclaims on archive",
      async () => {
         // A process that stopped between the archive's commit and its reclaim.
         const before = await openServer({ wired: false });
         await before.store.addEnvironment({
            name: ENV,
            connections: [WAREHOUSE],
         } as never);
         await publish(before, "1.0.0", 1);
         await publish(before, "2.0.0", 2);
         await publish(before, "3.0.0", 3);
         const v1 = await build(before, "1.0.0");
         const v2 = await build(before, "2.0.0");
         await archive(before, "1.0.0");
         expect(before.calls).toEqual([]);
         expect(await tables(before)).toEqual([TABLE_V1, TABLE_V2]);
         expect(await statusOf(before, v1.id)).toBe("MANIFEST_FILE_READY");
         await closeServer(before);

         const after = await openServer();
         await after.sweep;
         await Promise.all(after.reclaims);
         expect(after.calls).toEqual([[ENV, PKG, "1.0.0"]]);
         expect(await tables(after)).toEqual([TABLE_V2]);
         expect(await statusOf(after, v1.id)).toBeNull();
         expect(await statusOf(after, v2.id)).toBe("MANIFEST_FILE_READY");

         // The environment came back from the database with the hook attached.
         await archive(after, "2.0.0");
         await Promise.all(after.reclaims);
         expect(after.calls).toEqual([
            [ENV, PKG, "1.0.0"],
            [ENV, PKG, "2.0.0"],
         ]);
         expect(await tables(after)).toEqual([]);
         expect(await statusOf(after, v2.id)).toBeNull();
      },
   );

   it("main_server.ts registers that hook and that sweep on the materialization service", () => {
      // The two tests above register main_server.ts's closures on a real store;
      // this pins that main_server.ts registers them, which its module body does
      // at boot and no test can import without starting the server.
      const squash = (text: string) =>
         text
            .replace(/\r\n/g, "\n")
            .replace(/^\s*\/\/.*$/gm, "")
            .replace(/\s+/g, "")
            .replace(/,(?=[)}])/g, "");
      const server = squash(
         fs.readFileSync(
            path.resolve(import.meta.dir, "../../../boot/main_server.ts"),
            "utf8",
         ),
      );
      expect(server).toContain(
         squash(
            "const materializationService = new MaterializationService(environmentStore);",
         ),
      );
      expect(server).toContain(
         squash(`environmentStore.setVersionArchivedHook(
            (environmentName, packageName, versionId) => {
               locks.detach(() =>
                  trackBackgroundWork(() =>
                     materializationService.reclaimer.reclaimVersionTables(
                        environmentName,
                        packageName,
                        versionId,
                     ),
                  ),
               );
            },
         );`),
      );
      expect(server).toContain(
         squash(`environmentStore.setVersionDeletedHook(
            (environmentName, packageName, versionId) => {
               locks.detach(() =>
                  trackBackgroundWork(() =>
                     materializationService.reclaimer.cleanUpDeletedVersion(
                        environmentName,
                        packageName,
                        versionId,
                     ),
                  ),
               );
            },
         );`),
      );
      expect(server).toContain(
         squash(`environmentStore.setOwedReclaimHook((environment, packageName, versionId) =>
            materializationService.reclaimer.reclaimOwedNow(environment, packageName, versionId),
         );`),
      );
      expect(server).toContain(
         squash(`trackBackgroundWorkAfter(environmentStore.finishedInitialization, () =>
            materializationService.reclaimer.reclaimArchivedVersions(),
         );`),
      );
      // Each load derives the package's plan: its swept runs' tables go.
      expect(server).toContain(
         squash(`trackBackgroundWorkAfter(environmentStore.finishedInitialization, () =>
            materializationService.reclaimSweptRunTables(
               environmentName,
               pkg.getPackageName(),
            ),
         );`),
      );
   });
});
