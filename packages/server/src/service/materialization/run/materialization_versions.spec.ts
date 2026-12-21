// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../../governance/access_record";
import {
   BuildRunFailedError,
   withFailedRunManifest,
} from "./build_failure_class";
import { newestServingEntries } from "../domain/serving_line";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   BadRequestError,
   DatabaseBusyError,
   internalErrorToHttpError,
   MaterializationConflictError,
   PackageVersionError,
   ServiceUnavailableError,
} from "../../../errors";
import { MaterializationController } from "../../../controller/materialization.controller";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { Environment } from "../../environment/environment";
import type { EnvironmentStore } from "../../server_root/environment_store";
import type { FetchedManifest } from "../domain/types";
import { MaterializationScheduler } from "./materialization_scheduler";
import {
   MaterializationService,
   type RunCollaboratorOverrides,
} from "./materialization_service";
import { Package } from "../../package/package";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   SUPERSEDED_TABLES_KEY,
   ServingReader,
   WRITES_TABLES_KEY,
} from "../domain/serving_line";
import { runStoreBindingResolverFor } from "./run_history";
import { autoRunTableName } from "../../../test_helpers/readable_table_name";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { parsePackageName, VersionRef } from "../../core/identity";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";

// Materializations of published versions, end to end: real versions compiled
// from real folders, real builds into a DuckDB file every version reaches (the
// environment's `warehouse` connection, so `scope: package` tables really are
// shared), and real queries. A test tampers with a built table so that a
// version reading it answers differently from one serving live: what a query
// answers says which table, if any, that version is bound to.

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";

/** The table a `scope: version` version builds `summary` into. */
const versionTable = (version: string, packageName = PKG) =>
   autoRunTableName(ENV, packageName, "summary", {
      modelPath: "model.malloy",
      version,
      prefix: "summary",
   });
const TABLE_V1 = versionTable("1.0.0");
const TABLE_V2 = versionTable("2.0.0");

let root: string;
let envPath: string;
let sourcesPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let service: MaterializationService;
const environments: Environment[] = [];

/**
 * A package whose persisted `summary` answers `answer`. Two versions with the
 * same answer have the same definition (one content address); different
 * answers, different definitions.
 */
function writePackage(
   version: string,
   answer: number,
   scope: "version" | "package",
   schedule?: string,
): string {
   const dir = path.join(
      sourcesPath,
      `${version}-${answer}-${scope}${schedule ? "-scheduled" : ""}`,
   );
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
            materialization: { scope, ...(schedule ? { schedule } : {}) },
         },
      },
   );
   return dir;
}

async function newEnvironment(): Promise<Environment> {
   const created = await Environment.create(ENV, envPath, [
      // A DuckDB file in the environment: every version reaches the same one.
      // An environment DuckDB connection must carry setup SQL (or attached
      // databases); a no-op does.
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 1" },
      },
   ]);
   environments.push(created);
   created.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   // As EnvironmentStore.bindVersionRegistry sets it.
   created.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
   return created;
}

/**
 * A MaterializationService over `environment`, as main_server.ts wires it,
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
   return created;
}

/** The reclaims archives started, so a test can wait for them. */
let reclaims: Promise<void>[] = [];

async function publish(
   version: string,
   answer: number,
   scope: "version" | "package",
   promotion: "on-publish" | "explicit" = "on-publish",
   schedule?: string,
) {
   const location = writePackage(version, answer, scope, schedule);
   return env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion },
   );
}

/** Run a materialization to its end and return its final record. */
async function build(
   options: Parameters<MaterializationService["createMaterialization"]>[2] = {},
): Promise<Materialization> {
   const created = await service.createMaterialization(ENV, PKG, options);
   return settled(created.id);
}

/**
 * Swap in a service whose instructed build rejects with `err`;
 * `mockRestore` swaps the real one back.
 */
function rejectingBuilds(err: Error): { mockRestore: () => void } {
   service = newService(env, {
      executeInstructedBuild: () => Promise.reject(err),
   });
   return { mockRestore: () => (service = newService(env)) };
}

async function settled(id: string): Promise<Materialization> {
   const deadline = Date.now() + 60_000;
   for (;;) {
      const m = await repo.getMaterializationById(id);
      if (
         m &&
         (m.status === "MANIFEST_FILE_READY" ||
            m.status === "FAILED" ||
            m.status === "CANCELLED")
      ) {
         // A run goes on after its final status is written: it rebinds the
         // other loaded versions, then its settle hook releases its
         // version's build registration. Both are done once the service
         // stops tracking it.
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         while (running.has(id)) {
            if (Date.now() > deadline) throw new Error(`run ${id} never ended`);
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await repo.getMaterializationById(id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error(`run ${id} never settled`);
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

/** What a version's `summary` answers, and so which table it reads. */
async function answerOf(versionId?: string): Promise<number> {
   const pkg = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
   const model = pkg.getModel("model.malloy");
   expect(model).toBeDefined();
   const result = await model!.runQuery(unrecordedAudit(), {
      query: "run: summary -> { select: answer }",
   });
   const rows = (result as unknown as { compactResult?: { answer: number }[] })
      .compactResult;
   return Number(rows![0].answer);
}

async function warehouseSQL(sql: string): Promise<Record<string, unknown>[]> {
   const connection = await env.getMalloyConnection("warehouse");
   const result = await connection.runSQL(sql);
   return result.rows as Record<string, unknown>[];
}

async function warehouseTables(): Promise<string[]> {
   const rows = await warehouseSQL(
      "SELECT table_name FROM information_schema.tables ORDER BY table_name",
   );
   return rows.map((r) => String(r.table_name));
}

/** Make a built table answer `answer`, so whoever reads it is told apart. */
async function tamper(table: string, answer: number): Promise<void> {
   await warehouseSQL(`UPDATE ${table} SET answer = ${answer}`);
}

async function refusal(promise: Promise<unknown>) {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeInstanceOf(Error);
   const { status, json } = internalErrorToHttpError(error as Error, {
      log: false,
   });
   return { status, reason: (json as { reason?: string }).reason };
}

/** Hold every run at its first write until the returned release is called. */
function holdRuns(): () => void {
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   const update = repo.updateMaterialization.bind(repo);
   const spy = spyOn(repo, "updateMaterialization").mockImplementation(
      async (...args: Parameters<typeof repo.updateMaterialization>) => {
         if (args[1].startedAt !== undefined) await gate;
         return update(...args);
      },
   );
   return () => {
      spy.mockRestore();
      release();
   };
}

let restoreSettings: () => void;

beforeEach(async () => {
   // The fixtures' connections use setupSQL, which this allows.
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   ({ root, envPath, db, repo } = await openTempStorage(
      "materialization-versions-",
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
   restoreSettings();
});

describe('scope "version": each version builds and serves its own tables', () => {
   it("builds a version into tables named for it, and records the version on the run", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");

      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const v2 = await build({});

      expect([v1.status, v2.status]).toEqual([
         "MANIFEST_FILE_READY",
         "MANIFEST_FILE_READY",
      ]);
      expect([v1.version, v2.version]).toEqual(["1.0.0", "2.0.0"]);
      expect(v1.metadata).toMatchObject({
         versionId: "1.0.0",
         scope: "version",
      });
      expect(v2.metadata).toMatchObject({
         versionId: "2.0.0",
         scope: "version",
      });
      expect(
         Object.values(v1.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         ),
      ).toEqual([TABLE_V1]);
      expect(await warehouseTables()).toEqual([TABLE_V1, TABLE_V2]);
   });

   it("serves each version from its own table", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await build({ versionId: VersionRef.parse("1.0.0") });
      await build({ versionId: VersionRef.parse("2.0.0") });
      await tamper(TABLE_V1, 101);
      await tamper(TABLE_V2, 102);

      expect(await answerOf("1.0.0")).toBe(101);
      expect(await answerOf("2.0.0")).toBe(102);
   });

   it("binds each version to its own table again after a restart", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await build({ versionId: VersionRef.parse("1.0.0") });
      await build({ versionId: VersionRef.parse("2.0.0") });
      await tamper(TABLE_V1, 101);
      await tamper(TABLE_V2, 102);

      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("2.0.0")).toBe(102);
      expect(await answerOf("1.0.0")).toBe(101);
   });

   it("reuses only the version's own runs", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 1, "version"); // the same definition
      await build({ versionId: VersionRef.parse("1.0.0") });

      // Another version's run never counts as this version's reuse.
      const first = await build({ versionId: VersionRef.parse("2.0.0") });
      expect(first.metadata).toMatchObject({
         sourcesBuilt: 1,
         sourcesReused: 0,
      });
      const again = await build({ versionId: VersionRef.parse("2.0.0") });
      expect(again.metadata).toMatchObject({
         sourcesBuilt: 0,
         sourcesReused: 1,
      });
   });

   it("builds two versions at once, but one version only once at a time", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const release = holdRuns();
      try {
         const a = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         });
         const b = await service.createMaterialization(ENV, PKG, {});
         expect([a.version, b.version]).toEqual(["1.0.0", "2.0.0"]);
         const again = await service
            .createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            })
            .catch((err: unknown) => err);
         expect(again).toBeInstanceOf(MaterializationConflictError);
         expect((again as Error).message).toContain("building version 1.0.0");
         release();
         expect((await settled(a.id)).status).toBe("MANIFEST_FILE_READY");
         expect((await settled(b.id)).status).toBe("MANIFEST_FILE_READY");
      } finally {
         release();
      }
   });

   it("an auto-run claims its own tables, so no run with instructions writes one while it builds", async () => {
      // Its tables are named for the version, but a run with instructions
      // may name any table: the claim, not the naming, keeps the two apart.
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const building = new Promise<void>((resolve) => (reached = resolve));
      service = newService(env, (real) => ({
         executeInstructedBuild: async (...args) => {
            reached();
            await gate;
            return real.executeInstructedBuild(...args);
         },
      }));
      const held = { mockRestore: () => (service = newService(env)) };
      try {
         const auto = await service.createMaterialization(ENV, PKG, {});
         await building;
         expect(
            (await repo.getMaterializationById(auto.id))?.metadata?.[
               WRITES_TABLES_KEY
            ],
         ).toEqual([TABLE_V2]);

         const source = Object.values(
            (
               await env.getPackage(parsePackageName(PKG), false, {
                  versionId: VersionRef.parse("1.0.0"),
               })
            ).getBuildPlan()!.sources,
         )[0];
         const clash = await service
            .createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
               buildInstructions: [
                  {
                     sourceID: source.sourceID,
                     sourceEntityId: source.sourceEntityId,
                     physicalTableName: TABLE_V2,
                     generation: 1,
                     realization: "COPY",
                  },
               ] as never,
            })
            .then(() => undefined)
            .catch((err: unknown) => err);
         expect(clash).toBeInstanceOf(MaterializationConflictError);
         expect((clash as Error).message).toContain(auto.id);

         release();
         expect((await settled(auto.id)).status).toBe("MANIFEST_FILE_READY");
      } finally {
         held.mockRestore();
         release();
      }
   });

   it("archiving a version reclaims its own tables and runs, and nothing else", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      await build({ versionId: VersionRef.parse("2.0.0") });

      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);

      expect(await warehouseTables()).toEqual([TABLE_V2]);
      expect(await repo.getMaterializationById(v1.id)).toBeNull();
      expect(
         (await repo.listMaterializations(ENV_ID, PKG)).map((m) => m.version),
      ).toEqual(["2.0.0"]);
   });

   it("archiving a version keeps a table whose name another version's committed run names in another container", async () => {
      // On DuckDB `main.summary_t` and `<catalog>.summary_t` are one table:
      // a table's name does not say where it is, so the reclaim judges by
      // its last segment and keeps it.
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const v2 = await build({ versionId: VersionRef.parse("2.0.0") });
      const [{ db: catalog }] = await warehouseSQL(
         "SELECT current_database() AS db",
      );
      await warehouseSQL("CREATE TABLE summary_t AS SELECT 7 AS answer");
      const naming = async (
         run: Materialization,
         physicalTableName: string,
      ) => {
         const entries = run.manifest!.entries as Record<
            string,
            Record<string, unknown>
         >;
         await repo.updateMaterialization(run.id, {
            manifest: {
               ...run.manifest!,
               entries: Object.fromEntries(
                  Object.entries(entries).map(([id, e]) => [
                     id,
                     { ...e, physicalTableName },
                  ]),
               ),
            } as never,
         });
      };
      await naming(v1, "main.summary_t");
      await naming(v2, `${String(catalog)}.summary_t`);

      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);

      expect(await repo.getMaterializationById(v1.id)).toBeNull();
      expect(await warehouseTables()).toContain("summary_t");
   });

   it("two packages at one version build tables of their own, so archiving one leaves the other's", async () => {
      // Both declare `persist name="summary"` on the environment's shared
      // connection and are at 1.0.0. Named for the version alone, they built
      // one table, and archiving one package's version dropped the table the
      // other was serving.
      const OTHER = "other";
      const otherLocation = writePackage("1.0.0", 7, "version");
      await env.getVersionService()!.publish(
         OTHER,
         async (stagingPath) => {
            await fs.promises.cp(otherLocation, stagingPath, {
               recursive: true,
            });
         },
         { sourceLocation: otherLocation, promotion: "on-publish" },
      );
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await build({ versionId: VersionRef.parse("1.0.0") });
      await settled(
         (
            await service.createMaterialization(ENV, OTHER, {
               versionId: VersionRef.parse("1.0.0"),
            })
         ).id,
      );
      const otherTable = versionTable("1.0.0", OTHER);
      expect(otherTable).not.toBe(TABLE_V1);
      expect((await warehouseTables()).sort()).toEqual(
         [TABLE_V1, otherTable].sort(),
      );

      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);

      expect(await warehouseTables()).toEqual([otherTable]);
      // The other package still serves from its own table.
      await tamper(otherTable, 77);
      const other = await env.getPackage(parsePackageName(OTHER), false);
      const result = await other
         .getModel("model.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: summary -> { select: answer }",
         });
      expect(
         (result as unknown as { compactResult: { answer: number }[] })
            .compactResult[0].answer,
      ).toBe(77);
   });

   it("an unarchived version serves live until it is built again", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await build({ versionId: VersionRef.parse("1.0.0") });
      await tamper(TABLE_V1, 101);
      expect(await answerOf("1.0.0")).toBe(101);

      const versions = env.getVersionService()!;
      await versions.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);
      await versions.setArchived(PKG, "1.0.0", false);

      expect(await answerOf("1.0.0")).toBe(1);
      await build({ versionId: VersionRef.parse("1.0.0") });
      await tamper(TABLE_V1, 111);
      expect(await answerOf("1.0.0")).toBe(111);
   });

   it("never archives a version while it builds, and never builds an archived one", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const versions = env.getVersionService()!;
      const release = holdRuns();
      let run: Materialization;
      try {
         run = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         });
         expect(
            await refusal(versions.setArchived(PKG, "1.0.0", true)),
         ).toEqual({ status: 409, reason: "VERSION_BUILDING" });
      } finally {
         release();
      }
      expect((await settled(run.id)).status).toBe("MANIFEST_FILE_READY");

      // Settled: the archive goes through, and a run of it is refused.
      await versions.setArchived(PKG, "1.0.0", true);
      expect(
         await refusal(
            service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ),
      ).toEqual({ status: 410, reason: "VERSION_ARCHIVED" });
   });

   it("an archive that lands while a run waits for the version's lock wins: the run is refused", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const versions = env.getVersionService()!;
      // Hold the archive's write, which it makes holding the version's lock;
      // the run queues behind that lock.
      let unlock!: () => void;
      const gate = new Promise<void>((resolve) => (unlock = resolve));
      let reached!: () => void;
      const writing = new Promise<void>((resolve) => (reached = resolve));
      const write = repo.setVersionArchived.bind(repo);
      const spy = spyOn(repo, "setVersionArchived").mockImplementation(
         async (...args: Parameters<typeof repo.setVersionArchived>) => {
            reached();
            await gate;
            return write(...args);
         },
      );
      let isQueued = false;
      let queued!: () => void;
      const waiting = new Promise<void>((resolve) => (queued = resolve));
      const lock = versions.withVersionLock.bind(versions);
      let lockSpy: ReturnType<typeof spyOn> | undefined;
      let refused: ReturnType<typeof refusal>;
      try {
         const archiving = versions.setArchived(PKG, "1.0.0", true);
         await writing;
         // The archive holds the lock, so the next to ask for it is the run.
         // The write is let go only once the run waits there, so the refusal
         // is the run's check under the lock, not its first look at the
         // version.
         lockSpy = spyOn(versions, "withVersionLock").mockImplementation(((
            packageName,
            versionId,
            fn,
         ) => {
            const held = lock(packageName, versionId, fn);
            isQueued = true;
            queued();
            return held;
         }) as typeof versions.withVersionLock);
         // Caught from the start: the refusal can land while the archive is
         // still finishing.
         refused = refusal(
            service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         );
         // A run that settles without queuing fails here, not by timing out.
         await Promise.race([
            waiting,
            refused.then(() => {
               if (!isQueued) {
                  throw new Error(
                     "run settled before queuing on the version lock",
                  );
               }
            }),
         ]);
         unlock();
         await archiving;
      } finally {
         unlock();
         lockSpy?.mockRestore();
         spy.mockRestore();
      }
      expect(await refused).toEqual({
         status: 410,
         reason: "VERSION_ARCHIVED",
      });
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("keeps a table it could not drop owed: its record stays naming it, and the next sweep drops it", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const connection = await env.getMalloyConnection("warehouse");
      const runSQL = connection.runSQL.bind(connection);
      const failing = spyOn(connection, "runSQL").mockImplementation(
         async (sql: string, ...rest: unknown[]) => {
            if (sql.startsWith("DROP TABLE")) throw new Error("warehouse down");
            return runSQL(sql, ...(rest as []));
         },
      );
      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);
      failing.mockRestore();

      // Owed, not forgotten: the record stays, so the table is retried.
      expect(await repo.getMaterializationById(v1.id)).not.toBeNull();
      expect(await warehouseTables()).toContain(TABLE_V1);

      await service.reclaimer.reclaimArchivedVersions();
      expect(await warehouseTables()).not.toContain(TABLE_V1);
      expect(await repo.getMaterializationById(v1.id)).toBeNull();
   });
});

describe('scope "package": the versions share the package\'s tables', () => {
   it("refuses an auto-run of a version that is not latest, and builds latest's into the shared table", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");

      expect(
         await refusal(
            service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ),
      ).toEqual({ status: 409, reason: "VERSION_NOT_LATEST" });
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);

      const latest = await build({});
      expect(latest.version).toBe("2.0.0");
      expect(latest.metadata).toMatchObject({
         versionId: "2.0.0",
         scope: "package",
      });
      expect(await warehouseTables()).toEqual(["summary"]);
   });

   it("under explicit promotion, builds a version before anything is latest", async () => {
      // Publish, build, check, then promote: with no `latest` nothing serves
      // the shared table yet, so the version's auto-run is not refused.
      await publish("1.0.0", 1, "package", "explicit");
      expect(await env.getVersionService()!.latestOf(PKG)).toBeNull();
      const built = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(built.status).toBe("MANIFEST_FILE_READY");
      expect(built.version).toBe("1.0.0");
      await tamper("summary", 101);

      await env.getVersionService()!.setLatest(PKG, "1.0.0");
      expect(await answerOf()).toBe(101);
   });

   it("an older version never serves rows latest's definition built", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);

      // Latest moves to a changed definition, and rebuilds the shared table.
      await publish("2.0.0", 2, "package");
      expect(await answerOf("1.0.0")).toBe(101);
      await build({});
      await tamper("summary", 202);

      expect(await answerOf("2.0.0")).toBe(202);
      // 1.0.0's definition did not build what is in `summary` now: live.
      expect(await answerOf("1.0.0")).toBe(1);

      // A restart binds the same way.
      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("1.0.0")).toBe(1);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("while latest rebuilds the shared tables, every other version serves them live", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      await publish("2.0.0", 2, "package");
      expect(await answerOf("1.0.0")).toBe(101);

      // Hold latest's run once it has said what it rebuilds, before it builds.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let reached!: () => void;
      const building = new Promise<void>((resolve) => (reached = resolve));
      service = newService(env, (real) => ({
         executeInstructedBuild: async (...args) => {
            reached();
            await gate;
            return real.executeInstructedBuild(...args);
         },
      }));
      const spy = { mockRestore: () => (service = newService(env)) };
      try {
         const run = await service.createMaterialization(ENV, PKG, {});
         await building;
         // `summary` is being rebuilt from 2.0.0's definition: not read.
         expect(await answerOf("1.0.0")).toBe(1);
         release();
         expect((await settled(run.id)).status).toBe("MANIFEST_FILE_READY");
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("a version that read the store before a run started, and loaded after it, is settled once it is findable", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      await publish("2.0.0", 2, "package");

      // A restart, and a load of 1.0.0 that reads the store (binding the
      // table 1.0.0 built) but becomes findable only after latest's run has
      // rebuilt that table and rebound every version it found loaded.
      env = await newEnvironment();
      service = newService(env);
      const resolve = (
         env as unknown as {
            runStoreBindingResolver: (
               p: string,
               r: ServingReader,
            ) => Promise<unknown>;
         }
      ).runStoreBindingResolver;
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let held = false;
      let reached!: () => void;
      const reading = new Promise<void>((resolve) => (reached = resolve));
      env.setRunStoreBindingResolver(async (packageName, reader) => {
         const entries = await resolve(packageName, reader);
         if (!held) {
            held = true;
            reached();
            await gate;
         }
         return entries as never;
      });
      const loading = env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      // The only load running is 1.0.0's: the first store read is its.
      await reading;
      await build({});
      await tamper("summary", 202);
      release();
      await loading;

      // `summary` now holds rows 2.0.0's definition built: 1.0.0 serves live.
      const deadline = Date.now() + 5_000;
      while ((await answerOf("1.0.0")) !== 1 && Date.now() < deadline) {
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(await answerOf("1.0.0")).toBe(1);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("a version with the same definition as latest shares latest's table", async () => {
      await publish("1.0.0", 2, "package");
      await publish("2.0.0", 2, "package");
      await build({});
      await tamper("summary", 202);
      expect(await answerOf("1.0.0")).toBe(202);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("a run that builds nothing records whether retrying it could help, beside its other metadata", async () => {
      await publish("1.0.0", 1, "package");
      const failWith = async (err: Error) => {
         const failing = rejectingBuilds(err);
         const failed = await build({ forceRefresh: true });
         failing.mockRestore();
         expect(failed.status).toBe("FAILED");
         // Merged, not replaced: the run's own metadata survives.
         expect(failed.metadata?.writesTables).toEqual(["summary"]);
         return failed.metadata?.errorRetryable;
      };
      // Every source failed deterministically: a retry fails the same way.
      expect(
         await failWith(
            new BuildRunFailedError("Binder Error: no column x", false),
         ),
      ).toBe(false);
      // The build session ran out of memory: retryable.
      expect(
         await failWith(
            new Error("Out of Memory Error: could not allocate block"),
         ),
      ).toBe(true);
      // Unrecognized: omitted, so the consumer keeps its own judgment.
      expect(await failWith(new Error("something odd"))).toBeUndefined();
   });

   it("F-17: a run that builds nothing records each source's failure on its FAILED manifest, which is never bound", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);
      const failing = rejectingBuilds(
         withFailedRunManifest(
            new BuildRunFailedError(
               "summary: Binder Error: no column x",
               false,
            ),
            {
               failures: {
                  bsummary: {
                     sourceEntityId: "bsummary",
                     sourceName: "summary",
                     reason: "Binder Error: no column x",
                     retryable: false,
                  },
               },
            },
         ),
      );
      const failed = await build({ forceRefresh: true });
      failing.mockRestore();
      expect(failed.status).toBe("FAILED");
      expect(failed.error).toBe("summary: Binder Error: no column x");
      expect(failed.metadata?.errorRetryable).toBe(false);
      expect(failed.manifest?.entries).toEqual({});
      expect(failed.manifest?.builtAt).toBeUndefined();
      expect(failed.manifest?.failures).toEqual({
         bsummary: {
            sourceEntityId: "bsummary",
            sourceName: "summary",
            reason: "Binder Error: no column x",
            retryable: false,
         },
      });
      // Still answered by the run before it, from the store too.
      expect(await answerOf("1.0.0")).toBe(101);
      expect(
         Object.keys(
            newestServingEntries(
               (await repo.listMaterializations(ENV_ID, PKG)) ?? [],
               {},
            ),
         ).length,
      ).toBeGreaterThan(0);
   });

   it("a run that fails after it starts rebuilding leaves the shared tables unbound for every other definition", async () => {
      await publish("1.0.0", 1, "package");
      const first = await build({});
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);
      await publish("2.0.0", 2, "package"); // another definition

      const failing = rejectingBuilds(
         new Error("warehouse went away mid-build"),
      );
      const failed = await build({ forceRefresh: true });
      failing.mockRestore();
      expect(failed.status).toBe("FAILED");
      expect(failed.metadata?.writesTables).toEqual(["summary"]);
      expect(
         (await repo.getMaterializationById(first.id))?.metadata?.[
            SUPERSEDED_TABLES_KEY
         ],
      ).toEqual(["summary"]);

      // `summary` may hold 2.0.0's rows now: 1.0.0 no longer reads it.
      expect(await answerOf("1.0.0")).toBe(1);

      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("1.0.0")).toBe(1);
      expect(await answerOf("2.0.0")).toBe(2);

      // The next run that commits settles it.
      await build({ forceRefresh: true });
      await tamper("summary", 222);
      expect(await answerOf("2.0.0")).toBe(222);
      expect(await answerOf("1.0.0")).toBe(1);
   });

   it("a rebuild from the same definition leaves a version that shares it bound", async () => {
      await publish("1.0.0", 1, "package");
      const first = await build({});
      await publish("2.0.0", 1, "package"); // the same definition
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);

      // Even one that fails: the table holds that definition's rows either way.
      const failing = rejectingBuilds(
         new Error("warehouse went away mid-build"),
      );
      expect((await build({ forceRefresh: true })).status).toBe("FAILED");
      failing.mockRestore();
      expect(
         (await repo.getMaterializationById(first.id))?.metadata?.[
            SUPERSEDED_TABLES_KEY
         ],
      ).toBeUndefined();
      expect(await answerOf("1.0.0")).toBe(101);
   });

   it("deleting the run that rebuilt a shared table never brings back an older version's binding to it", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await publish("2.0.0", 2, "package");
      const latestRun = await build({});
      await tamper("summary", 202);
      expect(await answerOf("1.0.0")).toBe(1);

      // `summary` still holds what 2.0.0's definition built; 1.0.0's run
      // still names it.
      await service.deleteMaterialization(ENV, PKG, latestRun.id);
      expect(await answerOf("1.0.0")).toBe(1);

      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("1.0.0")).toBe(1);
   });

   it("deleting a run that failed mid-rebuild never brings back an older version's binding", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await publish("2.0.0", 2, "package");
      const failing = rejectingBuilds(
         new Error("warehouse went away mid-build"),
      );
      const failed = await build({});
      failing.mockRestore();
      expect(failed.status).toBe("FAILED");
      // Say it got as far as rebuilding `summary` from 2.0.0's definition.
      await tamper("summary", 202);

      await service.deleteMaterialization(ENV, PKG, failed.id);
      expect(await answerOf("1.0.0")).toBe(1);
      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("1.0.0")).toBe(1);
   });

   it("a version that cannot be rebound before a rebuild is unloaded, and reads live once it loads again", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);
      await publish("2.0.0", 2, "package");

      const v1 = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const failing = spyOn(v1, "reloadAllModels").mockRejectedValue(
         new Error("worker pool unavailable"),
      );
      await build({});
      failing.mockRestore();
      await tamper("summary", 202);

      expect(env.getVersionService()!.cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(await answerOf("1.0.0")).toBe(1);
   });

   it("a version a transient error stops rebinding before a rebuild is unloaded too, never kept on a table the run rewrites", async () => {
      await publish("1.0.0", 1, "package");
      await build({});
      await tamper("summary", 101);
      expect(await answerOf("1.0.0")).toBe(101);
      await publish("2.0.0", 2, "package");

      const v1 = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      // The database out of sessions: transient, which elsewhere keeps a
      // version on its previous binding. Not here: the run rewrites it.
      const failing = spyOn(v1, "reloadAllModels").mockRejectedValue(
         Object.assign(new Error("sorry, too many clients already"), {
            code: "53300",
         }),
      );
      await build({});
      failing.mockRestore();
      await tamper("summary", 202);

      expect(env.getVersionService()!.cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(await answerOf("1.0.0")).toBe(1);
   });

   it("a run of another version with instructions never becomes what latest reads", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      await build({});
      await tamper("summary", 202);
      expect(await answerOf("2.0.0")).toBe(202);

      // 1.0.0's own build, into a table its caller names, committing last.
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      await build({
         versionId: VersionRef.parse("1.0.0"),
         buildInstructions: [
            {
               sourceID: source.sourceID,
               sourceEntityId: source.sourceEntityId,
               physicalTableName: "summary_v1_host",
               generation: 1,
               realization: "COPY",
            },
         ] as never,
      });

      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("2.0.0")).toBe(202);
   });

   it("never lets two runs write one table at once, nor a run with instructions write the shared tables", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      await build({});
      const instruct = async (versionId: string, physicalTableName: string) => {
         const plan = (
            await env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse(versionId),
            })
         ).getBuildPlan()!;
         const source = Object.values(plan.sources)[0];
         return service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse(versionId),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: source.sourceEntityId,
                  physicalTableName,
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         });
      };

      const shared = await instruct("1.0.0", "summary")
         .then(() => undefined)
         .catch((err: unknown) => err);
      expect(shared).toBeInstanceOf(MaterializationConflictError);

      const release = holdRuns();
      try {
         const first = await instruct("1.0.0", "host_table");
         const second = await instruct("2.0.0", "host_table")
            .then(() => undefined)
            .catch((err: unknown) => err);
         expect(second).toBeInstanceOf(MaterializationConflictError);
         expect((second as Error).message).toContain(first.id);
         release();
         expect((await settled(first.id)).status).toBe("MANIFEST_FILE_READY");
      } finally {
         release();
      }
      // Once it has settled, the table is free again.
      const later = await instruct("2.0.0", "host_table");
      expect((await settled(later.id)).status).toBe("MANIFEST_FILE_READY");
   });

   it("a version bound to a host manifest is left to the host by every rebind", async () => {
      // The host's manifest names no tables: a version bound to it serves live.
      const fetchManifest = spyOn(
         Environment.prototype as unknown as {
            fetchManifestEntriesWithTimeout: () => Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockResolvedValue({ tableNameManifest: {}, extractEntries: {} });
      try {
         const location = writePackage("1.0.0", 1, "package");
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            {
               sourceLocation: location,
               promotion: "on-publish",
               manifestLocation: "gs://bucket/manifest.json",
            },
         );
         await publish("2.0.0", 1, "package"); // the same definition
         await build({});
         await tamper("summary", 111);
         expect(await answerOf("2.0.0")).toBe(111);
         // Neither the post-build rebind nor a restart's load binds it from the
         // local store.
         expect(await answerOf("1.0.0")).toBe(1);
         env = await newEnvironment();
         service = newService(env);
         expect(await answerOf("1.0.0")).toBe(1);
         expect(await answerOf("2.0.0")).toBe(111);
      } finally {
         fetchManifest.mockRestore();
      }
   });

   it("counts the runs from before the first versioned publish among the shared tables", async () => {
      // The package, unversioned, built into `summary`; then versioned.
      const tree = writePackage("0.0.0", 0, "package");
      fs.cpSync(tree, path.join(envPath, PKG), { recursive: true });
      const legacy = await settled(
         (await service.createMaterialization(ENV, PKG, {})).id,
      );
      expect([legacy.status, legacy.version]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      const refused = await service
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: source.sourceEntityId,
                  physicalTableName: "summary",
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         })
         .catch((err: unknown) => err);
      expect(refused).toBeInstanceOf(MaterializationConflictError);
   });

   it("a run with instructions makes its version the host's, which serves live, whoever rebuilds its table", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      const instruct = async (versionId: string) => {
         const plan = (
            await env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse(versionId),
            })
         ).getBuildPlan()!;
         const source = Object.values(plan.sources)[0];
         return build({
            versionId: VersionRef.parse(versionId),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: source.sourceEntityId,
                  physicalTableName: "host_t",
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         });
      };
      expect((await instruct("2.0.0")).status).toBe("MANIFEST_FILE_READY");
      env = await newEnvironment();
      service = newService(env);
      await tamper("host_t", 202);
      // The host built 2.0.0, so it owns it: with no manifest bound it
      // serves live, never the table its run left in the store.
      expect(await answerOf("2.0.0")).toBe(2);

      // 1.0.0's caller names the same table, from 1.0.0's definition: 2.0.0
      // still serves live, at once and after a restart.
      expect((await instruct("1.0.0")).status).toBe("MANIFEST_FILE_READY");
      expect(await answerOf("2.0.0")).toBe(2);
      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("2.0.0")).toBe(2);
   });

   it("a run with instructions that rebuilds another version's table leaves that version serving live", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      // 2.0.0 builds and serves a table of its own.
      const auto = await build({ versionId: VersionRef.parse("2.0.0") });
      expect(auto.status).toBe("MANIFEST_FILE_READY");
      const table = Object.values(
         (
            auto.manifest as {
               entries: Record<string, { physicalTableName: string }>;
            }
         ).entries,
      )[0].physicalTableName;
      await tamper(table, 202);
      expect(await answerOf("2.0.0")).toBe(202);

      // 1.0.0's caller names that table, from 1.0.0's definition: 2.0.0,
      // loaded and bound to it, serves live at once, and after a restart.
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      const instructed = await build({
         versionId: VersionRef.parse("1.0.0"),
         buildInstructions: [
            {
               sourceID: source.sourceID,
               sourceEntityId: source.sourceEntityId,
               physicalTableName: table,
               generation: 1,
               realization: "COPY",
            },
         ] as never,
      });
      expect(instructed.status).toBe("MANIFEST_FILE_READY");
      expect(await answerOf("2.0.0")).toBe(2);
      env = await newEnvironment();
      service = newService(env);
      expect(await answerOf("2.0.0")).toBe(2);
   });

   it("reads two spellings of one table as one table", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      await build({});
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      const instruct = (physicalTableName: string) =>
         service
            .createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
               buildInstructions: [
                  {
                     sourceID: source.sourceID,
                     sourceEntityId: source.sourceEntityId,
                     physicalTableName,
                     generation: 1,
                     realization: "COPY",
                  },
               ] as never,
            })
            .catch((err: unknown) => err);
      // DuckDB reads both as the shared `summary`.
      for (const name of ["SUMMARY", "main.summary", '"summary"']) {
         expect(await instruct(name)).toBeInstanceOf(
            MaterializationConflictError,
         );
      }
   });

   it("refuses one table named twice in one run's instructions", async () => {
      await publish("1.0.0", 1, "package");
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      const instruction = {
         sourceID: source.sourceID,
         sourceEntityId: source.sourceEntityId,
         realization: "COPY",
      };
      const refused = await service
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
            buildInstructions: [
               { ...instruction, physicalTableName: "twice" },
               { ...instruction, physicalTableName: "TWICE" },
            ] as never,
         })
         .catch((err: unknown) => err);
      expect(refused).toBeInstanceOf(BadRequestError);
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("defers unloading a version whose rebind fails while a build of it runs, and retries a busy one", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const cache = env.getVersionService()!.cache;

      // Busy twice, then fine: still loaded.
      let calls = 0;
      expect(
         await env.rebindVersionFromStore(PKG, "1.0.0", async () => {
            calls += 1;
            if (calls < 3) throw new ServiceUnavailableError("busy");
            return {};
         }),
      ).toBe(false);
      expect([calls, cache.isLoaded(PKG, "1.0.0")]).toEqual([3, true]);

      // A busy database is not retried here: the load already retried its
      // refused reads, and a busy reload of a serving version keeps serving,
      // so one that reaches the rebind has nothing to keep.
      calls = 0;
      expect(
         await env.rebindVersionFromStore(PKG, "1.0.0", async () => {
            calls += 1;
            throw new DatabaseBusyError(
               "warehouse",
               "sorry, too many clients already",
            );
         }),
      ).toBe(true);
      expect(calls).toBe(1);
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });

      // A failure while a build of it runs: out of service at once (the
      // next read loads it afresh), while the copy the build holds keeps its
      // connections until the build settles.
      const held = cache.peek(PKG, "1.0.0")!;
      // Released through the connection drain, which closes it later.
      const retire = spyOn(
         env as unknown as {
            retireConnectionGeneration: (
               label: string,
               close: () => unknown,
            ) => void;
         },
         "retireConnectionGeneration",
      );
      const release = env.registerVersionBuild(PKG, "1.0.0");
      expect(
         await env.rebindVersionFromStore(PKG, "1.0.0", async () => {
            throw new Error("store unreachable");
         }),
      ).toBe(true);
      expect(cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(await answerOf("1.0.0")).toBe(1);
      expect(cache.peek(PKG, "1.0.0")).not.toBe(held);
      const retiredFor = () =>
         retire.mock.calls.filter(([label]) => label.includes("version 1.0.0"));
      expect(retiredFor()).toEqual([]);
      release();
      expect(retiredFor()).toHaveLength(1);
      retire.mockRestore();
   });

   it("waits out a busy rebind without holding the version's lock", async () => {
      await publish("1.0.0", 1, "package");
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      let failed!: () => void;
      const firstFailure = new Promise<void>((resolve) => (failed = resolve));
      let calls = 0;
      const rebinding = env.rebindVersionFromStore(PKG, "1.0.0", async () => {
         calls += 1;
         if (calls === 1) {
            failed();
            throw new ServiceUnavailableError("busy");
         }
         return {};
      });
      await firstFailure;
      await new Promise((resolve) => setTimeout(resolve, 20));
      // The retry waits at least 500ms; the lock is free meanwhile.
      const started = Date.now();
      await env
         .getVersionService()!
         .withVersionLock(PKG, "1.0.0", async () => {});
      expect(Date.now() - started).toBeLessThan(300);
      expect(await rebinding).toBe(false);
      expect(calls).toBe(2);
   });

   it("one auto-run per package, while a run with instructions builds a version beside it", async () => {
      await publish("1.0.0", 1, "package");
      await publish("2.0.0", 2, "package");
      const plan = (
         await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         })
      ).getBuildPlan()!;
      const source = Object.values(plan.sources)[0];
      const release = holdRuns();
      try {
         const auto = await service.createMaterialization(ENV, PKG, {});
         expect(
            await refusal(service.createMaterialization(ENV, PKG, {})),
         ).toEqual({ status: 409, reason: "MATERIALIZATION_CONFLICT" });
         const instructed = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: source.sourceEntityId,
                  physicalTableName: "summary_host_v1",
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         });
         expect([auto.version, instructed.version]).toEqual(["2.0.0", "1.0.0"]);
         release();
         expect((await settled(auto.id)).status).toBe("MANIFEST_FILE_READY");
         expect((await settled(instructed.id)).status).toBe(
            "MANIFEST_FILE_READY",
         );
      } finally {
         release();
      }
      expect(await warehouseTables()).toEqual(["summary", "summary_host_v1"]);
   });

   it("archiving a version reclaims nothing: its tables are the package's", async () => {
      await publish("1.0.0", 1, "package");
      const run = await build({});
      await publish("2.0.0", 1, "package");
      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);
      expect(await warehouseTables()).toEqual(["summary"]);
      expect((await repo.getMaterializationById(run.id))?.status).toBe(
         "MANIFEST_FILE_READY",
      );
   });
});

/** What a read of the bound manifest makes. */
const manifestRead = (): FetchedManifest => ({
   tableNameManifest: {},
   extractEntries: {},
   digest: "d1",
});

describe("memory pressure's unload of an idle version", () => {
   it("pins a version a registered build holds, extract-only and before its first write included", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const old = () =>
         env.versionUnloadCandidates().find((c) => c.versionId === "1.0.0")!;
      expect(old()).toMatchObject({ mayBeLatest: false, pinned: false });
      // Registered at a run's start (any build: a stored table or an extract),
      // before anything is written.
      const release = env.registerVersionBuild(PKG, "1.0.0");
      expect(old().pinned).toBe(true);
      release();
      expect(old().pinned).toBe(false);
   });

   it("expects no sandbox of a copy that reads only the environment's connections", async () => {
      await publish("1.0.0", 1, "version");
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      // Loaded, and its models read `warehouse` alone: no sandbox was built,
      // so none is counted as about to open.
      expect(env.loadedPackageCopiesWithUnopenedSandbox()).toBe(0);
   });

   it("pins a version that serves stored tables from its own in-memory sandbox", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const mz = pkg.materialization();
      const bound = spyOn(
         mz.binding,
         "hasBoundTableNameManifest",
      ).mockReturnValue(true);
      const connections = spyOn(mz.plan, "connectionNames");
      const old = () =>
         env.versionUnloadCandidates().find((c) => c.versionId === "1.0.0")!;
      try {
         // Built into the package's own `duckdb` sandbox: an unload loses it.
         connections.mockReturnValue(new Set(["duckdb"]));
         expect(old().pinned).toBe(true);
         // Built into an environment connection's file: it survives.
         connections.mockReturnValue(new Set(["warehouse"]));
         expect(old().pinned).toBe(false);
      } finally {
         bound.mockRestore();
         connections.mockRestore();
      }
   });

   it("rebinds a version bound from a credentialed read from the manifest it recorded, after a memory unload, with no fetch", async () => {
      const location = writePackage("1.0.0", 1, "version");
      const manifestLocation = "https://h.example.test/m.json";
      let reads = 0;
      const { loaded: published } = await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         {
            sourceLocation: location,
            promotion: "on-publish",
            manifestLocation,
            manifestPreread: {
               location: manifestLocation,
               read: async () => {
                  reads++;
                  return manifestRead();
               },
            },
         },
      );
      expect(reads).toBe(1);
      const located = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      );
      try {
         env.unloadVersionForMemory(PKG, "1.0.0");
         const reloaded = await env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         });
         // A new copy: the unload took effect, so the bind below is a rebind.
         expect(reloaded).not.toBe(published);
         // Bound again, though the location it names holds no credential now: a
         // fetch of it would fail, and the copy would serve live.
         expect(reloaded.getManifestLocation()).toBe(manifestLocation);
         expect(env.boundManifestSnapshot(reloaded)).toBeDefined();
         expect(reads).toBe(1);
         expect(located).not.toHaveBeenCalled();
      } finally {
         located.mockRestore();
      }
   });

   /** Whether the version's last-bound manifest is recorded. */
   const recorded = () =>
      (
         env as unknown as { lastBoundManifests: Map<string, unknown> }
      ).lastBoundManifests.has(`${PKG}@1.0.0`);

   it("records no manifest for a publish that rolled back", async () => {
      const location = writePackage("1.0.0", 1, "version");
      const manifestLocation = "https://h.example.test/m.json";
      await expect(
         env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
            {
               sourceLocation: location,
               promotion: "on-publish",
               manifestLocation,
               manifestPreread: {
                  location: manifestLocation,
                  read: async () => manifestRead(),
               },
               validate: () => {
                  throw new Error("refused");
               },
            },
         ),
      ).rejects.toThrow("refused");
      expect(recorded()).toBe(false);
   });

   it("forgets the manifest it recorded when the version is deleted", async () => {
      const location = writePackage("1.0.0", 1, "version");
      const manifestLocation = "https://h.example.test/m.json";
      const versions = env.getVersionService()!;
      await versions.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         {
            sourceLocation: location,
            promotion: "on-publish",
            manifestLocation,
            manifestPreread: {
               location: manifestLocation,
               read: async () => manifestRead(),
            },
         },
      );
      expect(recorded()).toBe(true);
      await publish("2.0.0", 2, "version");
      await versions.deleteVersion(PKG, "1.0.0");
      expect(recorded()).toBe(false);
   });

   it("keeps every version a write named latest since the last registry read unloadable", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const versions = env.getVersionService()!;
      // Two moves of latest whose after-commit steps could finish in either
      // order: until the registry is read again, both may be latest.
      await versions.setLatest(PKG, "1.0.0");
      await versions.setLatest(PKG, "2.0.0");
      expect(versions.mayBeLatest(PKG, "1.0.0")).toBe(true);
      expect(versions.mayBeLatest(PKG, "2.0.0")).toBe(true);
   });

   it("takes a version a build registered since the pick out of service only after that build", async () => {
      await publish("1.0.0", 1, "version");
      await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const cache = env.getVersionService()!.cache;
      const retire = spyOn(
         env as unknown as {
            retireConnectionGeneration: (
               label: string,
               close: () => unknown,
            ) => void;
         },
         "retireConnectionGeneration",
      );
      const retiredFor = () =>
         retire.mock.calls.filter(([label]) => label.includes("version 1.0.0"));
      const release = env.registerVersionBuild(PKG, "1.0.0");
      env.unloadVersionForMemory(PKG, "1.0.0");
      expect(cache.isLoaded(PKG, "1.0.0")).toBe(false);
      expect(retiredFor()).toEqual([]);
      release();
      expect(retiredFor()).toHaveLength(1);
      retire.mockRestore();
   });
});

describe("naming a version on the materialization routes", () => {
   it("lists one version's runs, with those from before the first versioned publish", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });
      const v2 = await build({});
      const legacy = await repo.createMaterialization(
         ENV_ID,
         PKG,
         "CANCELLED",
         { mode: "auto" },
      );

      const ids = async (versionId?: unknown) =>
         (
            await service.listMaterializations(ENV, PKG, {
               versionId: VersionRef.parse(versionId),
            })
         )
            .map((m) => m.id)
            .sort();
      expect(await ids("1.0.0")).toEqual([v1.id, legacy.id].sort());
      expect(await ids()).toEqual([v2.id, legacy.id].sort());
      expect(await ids("")).toEqual([v2.id, legacy.id].sort());
   });

   it("finds a run by id whichever version built it, and refuses one of another named version", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      const v1 = await build({ versionId: VersionRef.parse("1.0.0") });

      expect((await service.getMaterialization(ENV, PKG, v1.id)).id).toBe(
         v1.id,
      );
      expect(
         (
            await service.getMaterialization(
               ENV,
               PKG,
               v1.id,
               VersionRef.parse("1.0.0"),
            )
         ).id,
      ).toBe(v1.id);
      expect(
         await refusal(
            service.getMaterialization(
               ENV,
               PKG,
               v1.id,
               VersionRef.parse("2.0.0"),
            ),
         ),
      ).toEqual({ status: 404, reason: undefined });
      expect(
         await refusal(
            service.deleteMaterialization(ENV, PKG, v1.id, {
               versionId: VersionRef.parse("2.0.0"),
            }),
         ),
      ).toEqual({ status: 404, reason: undefined });
      expect(await repo.getMaterializationById(v1.id)).not.toBeNull();
   });

   it("answers a bad, unknown or archived version the way every read does", async () => {
      await publish("1.0.0", 1, "version");
      await publish("2.0.0", 2, "version");
      await env.getVersionService()!.setArchived(PKG, "1.0.0", true);
      for (const [versionId, expected] of [
         ["not-a-version", { status: 400, reason: "VERSION_ID_INVALID" }],
         ["9.9.9", { status: 404, reason: "VERSION_NOT_FOUND" }],
         ["1.0.0", { status: 410, reason: "VERSION_ARCHIVED" }],
      ] as const) {
         expect(
            await refusal(
               service.listMaterializations(ENV, PKG, {
                  versionId: VersionRef.parse(versionId),
               }),
            ),
         ).toEqual(expected);
         expect(
            await refusal(
               service.createMaterialization(ENV, PKG, {
                  versionId: VersionRef.parse(versionId),
               }),
            ),
         ).toEqual(expected);
         expect(
            await refusal(
               service.getMaterialization(
                  ENV,
                  PKG,
                  "x",
                  VersionRef.parse(versionId),
               ),
            ),
         ).toEqual(expected);
      }
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("lists every run of a versioned package that has no latest yet", async () => {
      await publish("1.0.0", 1, "version", "explicit");
      const run = await build({ versionId: VersionRef.parse("1.0.0") });
      expect(
         (await service.listMaterializations(ENV, PKG)).map((m) => m.id),
      ).toEqual([run.id]);
   });

   it("refuses a versionId on a package that has no versions", async () => {
      expect(
         await refusal(
            service.listMaterializations(ENV, "unversioned", {
               versionId: VersionRef.parse("1.0.0"),
            }),
         ),
      ).toEqual({ status: 404, reason: "VERSION_NOT_FOUND" });
   });

   it("refuses a create body whose versionId is not text", async () => {
      const controller = new MaterializationController(service);
      for (const versionId of [1, ["1.0.0"], { v: 1 }, true]) {
         const error = await controller
            .createMaterialization(ENV, PKG, { versionId })
            .catch((err: unknown) => err);
         expect(error).toBeInstanceOf(PackageVersionError);
         expect((error as PackageVersionError).reason).toBe(
            "VERSION_ID_INVALID",
         );
      }
   });
});

describe("a package with no versions", () => {
   it("records no version and holds the package's slot, as before", async () => {
      const dir = writePackage("1.0.0", 7, "package");
      fs.cpSync(dir, path.join(envPath, "plain"), { recursive: true });
      const created = await service.createMaterialization(ENV, "plain", {});
      const run = await settled(created.id);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(run.version).toBeNull();
      expect(run.metadata).not.toHaveProperty("versionId");
      expect(run.metadata).not.toHaveProperty("scope");
      expect(
         Object.values(run.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         ),
      ).toEqual(["summary"]);
      await tamper("summary", 70);
      const pkg = await env.getPackage(parsePackageName("plain"), false);
      expect(pkg).toBeInstanceOf(Package);
      const result = await pkg
         .getModel("model.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: summary -> { select: answer }",
         });
      expect(
         (result as unknown as { compactResult: { answer: number }[] })
            .compactResult[0].answer,
      ).toBe(70);
   });
});

describe("a package's first versioned publish, while reads of its unversioned copy are held", () => {
   /** Hold the next compile; `reached` resolves once it is held. */
   function holdNextCompile() {
      let release!: () => void;
      let reached!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const atGate = new Promise<void>((resolve) => (reached = resolve));
      const create = Package.create.bind(Package);
      const spy = spyOn(Package, "create").mockImplementationOnce(
         async (...args: Parameters<typeof Package.create>) => {
            reached();
            await gate;
            return create(...args);
         },
      );
      return { release, reached: atGate, restore: () => spy.mockRestore() };
   }

   const within = <T>(promise: Promise<T>, ms: number) =>
      Promise.race([
         promise.then(() => "settled" as const),
         new Promise<"stuck">((resolve) =>
            setTimeout(() => resolve("stuck"), ms),
         ),
      ]);

   it("never waits on itself: its compile, store binding and load hook run, and a run and a read held behind it settle after", async () => {
      // The package, unversioned, built into the shared `summary` by a run
      // from before versions, so the version's load binds from the store.
      const tree = writePackage("0.0.0", 1, "package");
      fs.cpSync(tree, path.join(envPath, PKG), { recursive: true });
      const legacy = await build({});
      expect([legacy.status, legacy.version]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      await tamper("summary", 11);
      expect(await answerOf()).toBe(11);

      // A load hook that reads the package (as an index refresh would), and a
      // run of the unversioned package waiting to start.
      const hookReads: Promise<number>[] = [];
      env.setPackageLoadedHook(() => {
         hookReads.push(answerOf());
      });
      const releaseRuns = holdRuns();
      const waitingRun = await service.createMaterialization(ENV, PKG, {});

      const compile = holdNextCompile();
      try {
         const publishing = publish("1.0.0", 1, "package");
         await compile.reached;
         // Inside the publish: the run goes on to read the package, and so
         // does a request. Both meet the held unversioned copy.
         releaseRuns();
         let readSettled = false;
         const reading = answerOf().finally(() => (readSettled = true));
         await new Promise((resolve) => setTimeout(resolve, 50));
         // Held behind the publish, not served from the copy in memory.
         expect(readSettled).toBe(false);
         compile.release();
         expect(await within(publishing, 30_000)).toBe("settled");
         expect((await publishing).version.versionId).toBe("1.0.0");
         // The version binds the table its definition built before versions.
         expect(await reading).toBe(11);
      } finally {
         compile.release();
         compile.restore();
         env.setPackageLoadedHook(null);
      }
      expect(await within(Promise.all(hookReads), 30_000)).toBe("settled");
      expect(await Promise.all(hookReads)).toEqual(hookReads.map(() => 11));
      const run = await settled(waitingRun.id);
      expect(["MANIFEST_FILE_READY", "FAILED", "CANCELLED"]).toContain(
         run.status,
      );
   });
});

describe("the scheduler, per published version", () => {
   function scheduler(): MaterializationScheduler {
      const store = {
         getLoadedEnvironments: () => [env],
      } as unknown as EnvironmentStore;
      return new MaterializationScheduler(store, service, {
         tickIntervalMs: 60_000,
         maxFiresPerTick: 10,
      });
   }

   async function scheduledRuns(): Promise<Materialization[]> {
      const runs = (await repo.listMaterializations(ENV_ID, PKG)).filter(
         (m) => m.metadata?.trigger === "scheduler",
      );
      return Promise.all(runs.map((m) => settled(m.id)));
   }

   it("loads a version that is due, and builds it into its own tables", async () => {
      await publish("1.0.0", 1, "version", "on-publish", "* * * * *");
      await publish("2.0.0", 2, "version", "on-publish", "* * * * *");
      // A restart: nothing is loaded.
      env = await newEnvironment();
      service = newService(env);
      const sched = scheduler();
      const now = Date.now();

      await sched.tick(now);
      expect(await scheduledRuns()).toEqual([]);
      expect(env.getLoadedVersionIds(PKG)).toEqual([]);

      await sched.tick(now + 120_000);
      const runs = await scheduledRuns();
      expect(runs.map((m) => [m.version, m.status]).sort()).toEqual([
         ["1.0.0", "MANIFEST_FILE_READY"],
         ["2.0.0", "MANIFEST_FILE_READY"],
      ]);
      expect(env.getLoadedVersionIds(PKG).sort()).toEqual(["1.0.0", "2.0.0"]);
      expect(await warehouseTables()).toEqual([TABLE_V1, TABLE_V2]);
   });

   it("fires a scope-package schedule for latest after latest is moved back, and the run builds", async () => {
      await publish("1.0.0", 1, "package", "on-publish", "* * * * *");
      await publish("2.0.0", 2, "package", "on-publish", "* * * * *");
      // Rolled back: 2.0.0 is newer, but 1.0.0 is what serves the shared
      // tables, and the only version a package-scoped auto-run may build.
      await env.getVersionService()!.setLatest(PKG, "1.0.0");
      const sched = scheduler();
      const now = Date.now();

      await sched.tick(now);
      await sched.tick(now + 120_000);
      const runs = await scheduledRuns();
      expect(runs.map((m) => [m.version, m.status])).toEqual([
         ["1.0.0", "MANIFEST_FILE_READY"],
      ]);
   });

   it("hears every move of latest, after it is written: each promoting publish and a PUT …/latest", async () => {
      const moves: string[] = [];
      env.setLatestMovedHook(async (packageName, versionId) => {
         moves.push(`${packageName}@${versionId}`);
      });
      try {
         await publish("1.0.0", 1, "package");
         await publish("2.0.0", 2, "package");
         // Explicit: published, not promoted.
         await publish("3.0.0", 3, "package", "explicit");
         await env.getVersionService()!.setLatest(PKG, "1.0.0");
         // The event runs once the move is written.
         for (let i = 0; i < 20 && moves.length < 3; i++) {
            await new Promise((resolve) => setImmediate(resolve));
         }
         expect(moves).toEqual([
            `${PKG}@1.0.0`,
            `${PKG}@2.0.0`,
            `${PKG}@1.0.0`,
         ]);
      } finally {
         env.setLatestMovedHook(null);
      }
   });

   it("never fires an archived version, and fires it again once unarchived", async () => {
      await publish("1.0.0", 1, "version", "on-publish", "* * * * *");
      await publish("2.0.0", 2, "version");
      const versions = env.getVersionService()!;
      await versions.setArchived(PKG, "1.0.0", true);
      await Promise.all(reclaims);
      const sched = scheduler();
      const now = Date.now();
      const attempts = spyOn(service, "createMaterialization");

      await sched.tick(now);
      await sched.tick(now + 120_000);
      // Not even tried: it is out of the sweep.
      expect(attempts).not.toHaveBeenCalled();
      expect(await scheduledRuns()).toEqual([]);

      await versions.setArchived(PKG, "1.0.0", false);
      await sched.tick(now + 120_001);
      await sched.tick(now + 240_000);
      expect((await scheduledRuns()).map((m) => m.version)).toEqual(["1.0.0"]);
   });
});

describe("a run's own version, after its manifest commits", () => {
   /** The version's loaded copy, read as a query would. */
   async function loaded(versionId: string): Promise<Package> {
      return env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(versionId),
      });
   }

   /**
    * Count the version's reloads during `run`, and note its served revision
    * as the run reaches MANIFEST_FILE_READY and once it has ended.
    */
   async function watch(
      pkg: Package,
      run: () => Promise<Materialization>,
   ): Promise<{
      run: Materialization;
      reloads: number;
      atReady: string | undefined;
      after: string;
   }> {
      const reloads = spyOn(pkg, "reloadAllModels");
      let atReady: string | undefined;
      const update = repo.updateMaterializationFrom.bind(repo);
      const ready = spyOn(repo, "updateMaterializationFrom").mockImplementation(
         async (...args: Parameters<typeof repo.updateMaterializationFrom>) => {
            const updated = await update(...args);
            if (args[1].status === "MANIFEST_FILE_READY") {
               atReady = pkg.getServedRevision();
            }
            return updated;
         },
      );
      try {
         const done = await run();
         return {
            run: done,
            reloads: reloads.mock.calls.length,
            atReady,
            after: pkg.getServedRevision(),
         };
      } finally {
         ready.mockRestore();
         reloads.mockRestore();
      }
   }

   for (const scope of ["version", "package"] as const) {
      it(`is reloaded once, by its own load, and serves the same revision after (scope "${scope}")`, async () => {
         await publish("1.0.0", 1, scope);
         expect(await answerOf("1.0.0")).toBe(1);
         const pkg = await loaded("1.0.0");

         const first = await watch(pkg, () =>
            build({ versionId: VersionRef.parse("1.0.0") }),
         );
         expect(first.run.status).toBe("MANIFEST_FILE_READY");
         expect(first.run.metadata).toMatchObject({ autoLoad: "loaded" });
         expect(first.reloads).toBe(1);
         expect(first.atReady).toBeDefined();
         expect(first.after).toBe(first.atReady!);

         // A rebuild of the same tables: once again.
         const again = await watch(pkg, () =>
            build({
               versionId: VersionRef.parse("1.0.0"),
               forceRefresh: true,
            }),
         );
         expect(again.run.status).toBe("MANIFEST_FILE_READY");
         expect(again.reloads).toBe(1);
         expect(again.after).toBe(again.atReady!);

         // The answer is the built table's.
         const table = scope === "version" ? TABLE_V1 : "summary";
         await tamper(table, 101);
         expect(await answerOf("1.0.0")).toBe(101);
         expect(await loaded("1.0.0")).toBe(pkg);
      });
   }

   it("is rebound when the store moved since its own load", async () => {
      await publish("1.0.0", 1, "version");
      expect(await answerOf("1.0.0")).toBe(1);
      const built = await build({ versionId: VersionRef.parse("1.0.0") });
      const pkg = await loaded("1.0.0");
      const revision = pkg.getServedRevision();

      // Another process commits newer entries for the version: its table moved.
      await warehouseSQL("CREATE TABLE moved_summary AS SELECT 303 AS answer");
      const entries = Object.fromEntries(
         Object.entries(built.manifest!.entries ?? {}).map(([id, entry]) => [
            id,
            { ...entry, physicalTableName: "moved_summary" },
         ]),
      );
      await repo.updateMaterialization(built.id, {
         manifest: { ...built.manifest!, entries },
      });

      const reloads = spyOn(pkg, "reloadAllModels");
      try {
         await (
            service as unknown as {
               committer: {
                  rebindOwnVersionIfMoved(
                     environmentName: string,
                     packageName: string,
                     versionId: string,
                  ): Promise<void>;
               };
            }
         ).committer.rebindOwnVersionIfMoved(ENV, PKG, "1.0.0");
         expect(reloads.mock.calls.length).toBe(1);
      } finally {
         reloads.mockRestore();
      }
      expect(pkg.getServedRevision()).not.toBe(revision);
      expect(await answerOf("1.0.0")).toBe(303);
   });
});

describe("what a run's load binds, read back from the store", () => {
   it("reads as unmoved in the store's key order and shape, and moved when a table differs", async () => {
      // So a rebind binds the stored tier.
      const storageOn = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      });
      try {
         await readBack();
      } finally {
         storageOn.restore();
      }
   });

   async function readBack(): Promise<void> {
      await publish("1.0.0", 1, "version");
      expect(await answerOf("1.0.0")).toBe(1);
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const keyUniqueness = {
         keyColumn: "answer",
         unique: true,
         parentKeys: { base: true },
      };
      const stored = {
         sourceEntityId: "rollup",
         physicalTableName: "rollup_table",
         connectionName: "warehouse",
         storageDestinationName: "lake",
      };
      await env.loadRunManifest({
         packageName: PKG,
         versionId: "1.0.0",
         database: {},
         // As the committer passes them: every entry, the stored one with its key check.
         extracts: { rollup: { ...stored, keyUniqueness } as never },
         commit: async () => {},
      });
      const reloads = spyOn(pkg, "reloadAllModels");
      const bind = spyOn(pkg.materialization(), "bindCompiled");
      const storageBinds = () =>
         bind.mock.calls.filter(([update]) => update.extracts !== undefined)
            .length;
      try {
         // The store gives the same entry back with its keys in another order.
         const reversed = (o: object) =>
            Object.fromEntries(Object.entries(o).reverse());
         const readBack = {
            rollup: {
               ...reversed(stored),
               keyUniqueness: reversed({
                  ...keyUniqueness,
                  parentKeys: { base: true },
               }),
            } as never,
         };
         await env.rebindVersionFromStore(PKG, "1.0.0", async () => readBack, {
            onlyIfMoved: true,
         });
         expect([reloads.mock.calls.length, storageBinds()]).toEqual([0, 0]);

         // Another table at the same address: moved, so bound.
         await env.rebindVersionFromStore(
            PKG,
            "1.0.0",
            async () => ({
               rollup: { ...stored, physicalTableName: "rollup_table_2" },
            }),
            { onlyIfMoved: true },
         );
         expect(storageBinds()).toBe(1);
      } finally {
         reloads.mockRestore();
         bind.mockRestore();
      }
   }
});
