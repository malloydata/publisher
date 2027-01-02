// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../../governance/access_record";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { Environment } from "../../environment/environment";
import type { EnvironmentStore } from "../../server_root/environment_store";
import { MaterializationScheduler } from "./materialization_scheduler";
import {
   MaterializationService,
   type RunCollaboratorOverrides,
} from "./materialization_service";
import { splitManifestEntries } from "../run/manifest_loader";
import { heldModel } from "../../../test_helpers/spec_environment";
import { installSettings } from "../../../test_helpers/settings_env";
import { runStoreBindingResolverFor } from "./run_history";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { parsePackageName, VersionRef } from "../../core/identity";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";

// Two versions of one package that declare different `materialization.scope`s:
// neither names, serves, reuses, builds or drops a table of the other, in
// either order, with either of them `latest` or neither, across a restart.
// Real versions, real builds into one DuckDB file, real queries. A built table
// is tampered with, so what a query answers says which table it reads.

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";

type Scope = "version" | "package";
const V1 = "1.0.0";
const V2 = "2.0.0";
/** What a tampered table of each version answers. */
const MARK: Record<string, number> = { [V1]: 101, [V2]: 202 };

let root: string;
let envPath: string;
let sourcesPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let service: MaterializationService;
const environments: Environment[] = [];

/**
 * A model that stores a source under an exact `name=`, one under a readable
 * name, a named query and a rollup. Every one answers `answer`: two versions
 * with one answer share a definition, with two they do not.
 */
const modelAnswering = (answer: number): string => `##! experimental.persistence
source: base is warehouse.sql("SELECT ${answer} AS answer, 'a' AS category")
#(materialize) name="summary"
source: summary is base -> { group_by: answer }
#(materialize)
source: detail is base -> { group_by: answer, category }
#(materialize)
query: top is base -> { group_by: answer, category; limit: 5 }
source: facts is base extend {
  #(rollup) grain=["category"]
  measure: total is answer.sum()
}
`;

function writePackage(
   version: string,
   model: string,
   scope: Scope,
   schedule?: string,
): string {
   const dir = path.join(sourcesPath, version);
   writePackageFiles(
      dir,
      { "model.malloy": model },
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
   environment.setVersionDeletedHook((packageName, versionId) => {
      reclaims.push(
         created.reclaimer.cleanUpDeletedVersion(ENV, packageName, versionId),
      );
   });
   environment.setLatestMovedHook(async (packageName, versionId) => {
      created.abortNonLatestPackageBuilds(ENV, packageName, versionId);
   });
   return created;
}

/** The reclaims archives started, so a test can wait for them. */
let reclaims: Promise<void>[] = [];

async function publish(
   version: string,
   model: number | string,
   scope: Scope,
   promotion: "on-publish" | "explicit" = "on-publish",
   schedule?: string,
) {
   const text = typeof model === "number" ? modelAnswering(model) : model;
   const location = writePackage(version, text, scope, schedule);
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

const QUERIES = [
   "run: summary -> { select: answer }",
   "run: detail -> { select: answer }",
   "run: top",
   "run: facts -> { group_by: category; aggregate: answer is total }",
];

/** What each stored thing of a version answers, and so which table it reads. */
async function answersOf(versionId: string): Promise<number[]> {
   const pkg = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });
   const answers: number[] = [];
   for (const query of QUERIES) {
      const result = await (await heldModel(pkg, "model.malloy"))!.runQuery(
         unrecordedAudit(),
         { query },
      );
      const rows = (
         result as unknown as { compactResult?: { answer: number }[] }
      ).compactResult;
      answers.push(Number(rows![0].answer));
   }
   return answers;
}
const all = (n: number) => QUERIES.map(() => n);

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

const tablesOf = (run: Materialization): string[] =>
   Object.values(run.manifest?.entries ?? {})
      .map((e) => e.physicalTableName)
      .sort();

/** Make every table `run` built answer its version's mark. */
async function mark(run: Materialization): Promise<void> {
   for (const table of tablesOf(run)) {
      const columns = await warehouseSQL(
         `SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '${table}'`,
      );
      for (const c of columns) {
         if (String(c.data_type).startsWith("VARCHAR")) continue;
         await warehouseSQL(
            `UPDATE "${table}" SET "${c.column_name}" = ${MARK[run.version!]}`,
         );
      }
   }
}

/** A new process: nothing loaded, the startup reclaim run. */
async function restart(): Promise<void> {
   env = await newEnvironment();
   service = newService(env);
   await service.reclaimer.reclaimArchivedVersions();
}

const buildVersion = (version: string, forceRefresh = false) =>
   build({ versionId: VersionRef.parse(version), forceRefresh });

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

describe("versions that declare different scopes", () => {
   afterEach(() => mock.restore());

   // Every group meets both orders of the scopes, and its cases differ in the
   // definitions and in `latest`, so each value is met without their product.
   type Definition = "one definition" | "two definitions";
   type Latest = "the newer latest" | "no latest";
   const PACKAGE_FIRST = ["package", "version"] as const;
   const VERSION_FIRST = ["version", "package"] as const;
   type Order = typeof PACKAGE_FIRST | typeof VERSION_FIRST;

   /** Two versions published and built, and what their tables answer. */
   function pair([s1, s2]: Order, definition: Definition, latest: Latest) {
      const label = `${V1} "${s1}", ${V2} "${s2}", ${definition}, ${latest}`;
      const a1 = 1;
      const a2 = definition === "one definition" ? 1 : 2;
      const live: Record<string, number> = { [V1]: a1, [V2]: a2 };

      /** Both published and built, each version's tables marked. */
      async function bothBuilt() {
         const promotion = latest === "no latest" ? "explicit" : "on-publish";
         await publish(V1, a1, s1, promotion);
         const r1 = await buildVersion(V1);
         await publish(V2, a2, s2, promotion);
         const r2 = await buildVersion(V2);
         expect([r1.status, r2.status]).toEqual([
            "MANIFEST_FILE_READY",
            "MANIFEST_FILE_READY",
         ]);
         expect([tablesOf(r1).length, tablesOf(r2).length]).toEqual([4, 4]);
         await mark(r1);
         await mark(r2);
         return { r1, r2 };
      }
      const both = async () => [await answersOf(V1), await answersOf(V2)];
      const marks = [all(MARK[V1]), all(MARK[V2])];

      return { s1, s2, label, latest, live, bothBuilt, both, marks };
   }

   for (const { label, bothBuilt, both, marks } of [
      pair(PACKAGE_FIRST, "one definition", "the newer latest"),
      pair(VERSION_FIRST, "one definition", "no latest"),
   ]) {
      it(`${label}: tables of their own, kept over a restart and every move of latest`, async () => {
         const { r1, r2 } = await bothBuilt();
         const tables = [...tablesOf(r1), ...tablesOf(r2)].sort();
         expect(new Set(tables).size).toBe(8);
         expect((await warehouseTables()).sort()).toEqual(tables);
         expect(await both()).toEqual(marks);
         await restart();
         expect(await both()).toEqual(marks);
         for (const to of [V1, V2, V1]) {
            await env.getVersionService()!.setLatest(PKG, to);
            expect(await both()).toEqual(marks);
            await restart();
            expect(await both()).toEqual(marks);
         }
         expect((await warehouseTables()).sort()).toEqual(tables);
      });
   }

   for (const [{ label, latest, live, bothBuilt }, rebuilt] of [
      [pair(PACKAGE_FIRST, "two definitions", "the newer latest"), V2],
      [pair(VERSION_FIRST, "one definition", "no latest"), V1],
   ] as const) {
      it(`${label}: a rebuild of ${rebuilt} writes only its own tables`, async () => {
         const { r1, r2 } = await bothBuilt();
         if (latest !== "no latest") {
            await env.getVersionService()!.setLatest(PKG, rebuilt);
         }
         const run = await buildVersion(rebuilt, true);
         expect(run.status).toBe("MANIFEST_FILE_READY");
         expect(tablesOf(run)).toEqual(tablesOf(rebuilt === V1 ? r1 : r2));
         const other = rebuilt === V1 ? V2 : V1;
         expect(await answersOf(rebuilt)).toEqual(all(live[rebuilt]));
         expect(await answersOf(other)).toEqual(all(MARK[other]));
         await restart();
         expect(await answersOf(rebuilt)).toEqual(all(live[rebuilt]));
         expect(await answersOf(other)).toEqual(all(MARK[other]));
         expect((await warehouseTables()).length).toBe(8);
      });
   }

   for (const [{ s1, s2, label, latest, live, bothBuilt }, gone, how] of [
      [pair(PACKAGE_FIRST, "two definitions", "no latest"), V1, "archiving"],
      [pair(PACKAGE_FIRST, "one definition", "no latest"), V2, "archiving"],
      [
         pair(VERSION_FIRST, "one definition", "the newer latest"),
         V2,
         "deleting",
      ],
   ] as const) {
      it(`${label}: ${how} ${gone} drops no table of the other`, async () => {
         const { r1, r2 } = await bothBuilt();
         const versions = env.getVersionService()!;
         const other = gone === V1 ? V2 : V1;
         if (latest !== "no latest") {
            await versions.setLatest(PKG, other);
         }
         if (how === "archiving") {
            await versions.setArchived(PKG, gone, true);
         } else {
            await versions.deleteVersion(PKG, gone);
         }
         await Promise.all(reclaims);
         const [mine, theirs] = gone === V1 ? [r1, r2] : [r2, r1];
         const goneScope = gone === V1 ? s1 : s2;
         const kept = [
            ...tablesOf(theirs),
            ...(goneScope === "package" ? tablesOf(mine) : []),
         ].sort();
         expect((await warehouseTables()).sort()).toEqual(kept);
         expect(await answersOf(other)).toEqual(all(MARK[other]));
         await restart();
         expect(await answersOf(other)).toEqual(all(MARK[other]));
         expect((await warehouseTables()).sort()).toEqual(kept);
         if (how === "archiving") {
            await env.getVersionService()!.setArchived(PKG, gone, false);
            expect(await answersOf(gone)).toEqual(
               all(goneScope === "package" ? MARK[gone] : live[gone]),
            );
            expect(await answersOf(other)).toEqual(all(MARK[other]));
         }
      });
   }

   for (const [[s1, s2], built, idle] of [
      [PACKAGE_FIRST, V1, V2],
      [VERSION_FIRST, V1, V2],
   ] as const) {
      it(`${V1} "${s1}", ${V2} "${s2}", one definition, only ${built} built: ${idle} reads live, then builds and never reuses`, async () => {
         await publish(V1, 1, s1, "explicit");
         await publish(V2, 1, s2, "explicit");
         await mark(await buildVersion(built));
         expect(await answersOf(idle)).toEqual(all(1));
         await restart();
         expect(await answersOf(idle)).toEqual(all(1));
         const run = await buildVersion(idle);
         expect(tablesOf(run).length).toBe(4);
         expect(await answersOf(idle)).toEqual(all(1));
         await mark(run);
         expect(await answersOf(idle)).toEqual(all(MARK[idle]));
         expect(await answersOf(built)).toEqual(all(MARK[built]));
      });
   }

   it(`${V1} published again as "version" after a "package" one of that id was deleted: it reads none of the tables its predecessor shared, and drops none`, async () => {
      await publish(V1, 1, "package");
      const shared = await buildVersion(V1);
      await mark(shared);
      await publish(V2, 1, "package");
      await env.getVersionService()!.deleteVersion(PKG, V1);
      await Promise.all(reclaims);
      expect(await answersOf(V2)).toEqual(all(MARK[V1]));

      await publish(V1, 1, "version", "explicit");
      expect(await answersOf(V1)).toEqual(all(1));
      await restart();
      expect(await answersOf(V1)).toEqual(all(1));

      const own = await buildVersion(V1);
      expect(own.status).toBe("MANIFEST_FILE_READY");
      const tables = [...tablesOf(shared), ...tablesOf(own)].sort();
      expect(new Set(tables).size).toBe(8);
      expect((await warehouseTables()).sort()).toEqual(tables);
      expect(await answersOf(V1)).toEqual(all(1));
      expect(await answersOf(V2)).toEqual(all(MARK[V1]));

      await env.getVersionService()!.setArchived(PKG, V1, true);
      await Promise.all(reclaims);
      await restart();
      expect((await warehouseTables()).sort()).toEqual(tablesOf(shared));
      expect(await answersOf(V2)).toEqual(all(MARK[V1]));
   });

   it(`${V1} published again as "package" after a "version" one of that id was deleted: it reads the package's tables`, async () => {
      await publish(V1, 1, "version");
      await mark(await buildVersion(V1));
      await publish(V2, 1, "package");
      const shared = await buildVersion(V2);
      await mark(shared);
      await env.getVersionService()!.deleteVersion(PKG, V1);
      await Promise.all(reclaims);
      await publish(V1, 1, "package", "explicit");
      for (const again of [false, true]) {
         if (again) await restart();
         expect(await answersOf(V1)).toEqual(all(MARK[V2]));
         expect(await answersOf(V2)).toEqual(all(MARK[V2]));
      }
      expect((await warehouseTables()).sort()).toEqual(tablesOf(shared));
   });

   for (const [[s1, s2], hosted] of [
      [PACKAGE_FIRST, V1],
      [VERSION_FIRST, V1],
   ] as const) {
      it(`${V1} "${s1}", ${V2} "${s2}", a host builds and binds ${hosted}: the other's builds, archive and delete leave its tables`, async () => {
         const own = hosted === V1 ? V2 : V1;
         await publish(V1, 1, s1, "explicit");
         await publish(V2, 1, s2, "explicit");
         const ownRun = await buildVersion(own);
         await mark(ownRun);
         const plan = (
            await env.getPackage(parsePackageName(PKG), false, {
               versionId: VersionRef.parse(hosted),
            })
         ).getBuildPlan()!;
         const source = Object.values(plan.sources).find(
            (s) => s.name === "summary",
         )!;
         const hostRun = await build({
            versionId: VersionRef.parse(hosted),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: source.sourceEntityId,
                  physicalTableName: "host_summary",
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         });
         expect(hostRun.status).toBe("MANIFEST_FILE_READY");
         await mark(hostRun);
         const fetchManifest = spyOn(
            Environment.prototype as unknown as {
               fetchManifestEntriesWithTimeout: () => Promise<unknown>;
            },
            "fetchManifestEntriesWithTimeout",
         ).mockResolvedValue(
            splitManifestEntries(
               hostRun.manifest!.entries!,
               "gs://bucket/m.json",
            ),
         );
         const versions = env.getVersionService()!;
         await versions.setManifest(PKG, hosted, "gs://bucket/m.json");
         const bound = [MARK[hosted], 1, 1, 1];
         expect(await answersOf(hosted)).toEqual(bound);
         // The host's run never becomes what the other version reads.
         expect(await answersOf(own)).toEqual(all(MARK[own]));
         await restart();
         expect(await answersOf(hosted)).toEqual(bound);
         expect(await answersOf(own)).toEqual(all(MARK[own]));
         await buildVersion(own, true);
         expect(await answersOf(hosted)).toEqual(bound);
         await env.getVersionService()!.setArchived(PKG, own, true);
         await Promise.all(reclaims);
         expect(await answersOf(hosted)).toEqual(bound);
         await env.getVersionService()!.deleteVersion(PKG, own);
         await Promise.all(reclaims);
         await restart();
         expect(await answersOf(hosted)).toEqual(bound);
         expect(fetchManifest).toHaveBeenCalled();
      });
   }

   for (const [[s1, s2], building, from] of [
      [PACKAGE_FIRST, V2, "it"],
      [VERSION_FIRST, V1, "no latest"],
      // The one the move stops: the package-scoped version stops being latest.
      [PACKAGE_FIRST, V1, "it"],
   ] as const) {
      it(`${V1} "${s1}", ${V2} "${s2}": latest moves from ${from === "it" ? building : from} to the other while ${building} builds`, async () => {
         const other = building === V1 ? V2 : V1;
         const scope = building === V1 ? s1 : s2;
         await publish(V1, 1, s1, "explicit");
         await publish(V2, 2, s2, "explicit");
         const live: Record<string, number> = { [V1]: 1, [V2]: 2 };
         const first = await buildVersion(building);
         const theirs = await buildVersion(other);
         await mark(first);
         await mark(theirs);
         if (from === "it") {
            await env.getVersionService()!.setLatest(PKG, building);
         }
         // Held once it has said what it rebuilds, before it builds.
         let release!: () => void;
         const gate = new Promise<void>((resolve) => (release = resolve));
         let reached!: () => void;
         const held = new Promise<void>((resolve) => (reached = resolve));
         service = newService(env, (real) => ({
            executeInstructedBuild: async (...args) => {
               reached();
               await gate;
               return real.executeInstructedBuild(...args);
            },
         }));
         const run = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse(building),
            forceRefresh: true,
         });
         await held;
         await env.getVersionService()!.setLatest(PKG, other);
         expect(await answersOf(other)).toEqual(all(MARK[other]));
         release();
         // The move stops a build of the package's shared tables only.
         expect((await settled(run.id)).status).toBe(
            scope === "package" ? "CANCELLED" : "MANIFEST_FILE_READY",
         );
         for (const again of [false, true]) {
            if (again) await restart();
            expect(await answersOf(other)).toEqual(all(MARK[other]));
            // Rebuilt, or live, or still the table it had: its own rows.
            for (const answer of await answersOf(building)) {
               expect([live[building], MARK[building]]).toContain(answer);
            }
         }
         const present = await warehouseTables();
         for (const table of tablesOf(theirs)) {
            expect(present).toContain(table);
         }
      });
   }

   for (const [[s1, s2], latest] of [
      [PACKAGE_FIRST, V2],
      [VERSION_FIRST, null],
   ] as const) {
      it(`${V1} "${s1}", ${V2} "${s2}", latest ${latest}: each schedule and auto-run builds the right version's tables`, async () => {
         await publish(V1, 1, s1, "explicit", "* * * * *");
         await publish(V2, 2, s2, "explicit", "* * * * *");
         const versions = env.getVersionService()!;
         if (latest !== null) await versions.setLatest(PKG, latest);
         // One start for both passes. The cold pass arms from the first
         // pass's runs, which are later than it, so its first tick is never
         // past a minute they crossed (that tick would rightly catch up, and
         // the second would fire again).
         const now = Date.now();
         for (const cold of [false, true]) {
            if (cold) await restart();
            const before = new Set(
               (await repo.listMaterializations(ENV_ID, PKG)).map((m) => m.id),
            );
            const store = { getLoadedEnvironments: () => [env] };
            const sched = new MaterializationScheduler(
               store as unknown as EnvironmentStore,
               service,
               { tickIntervalMs: 60_000, maxFiresPerTick: 10 },
            );
            await sched.tick(now);
            // A run still building would hold back the second tick's, and
            // hide a due time that fires twice.
            for (const m of await repo.listMaterializations(ENV_ID, PKG)) {
               if (!before.has(m.id)) await settled(m.id);
            }
            await sched.tick(now + 600_000);
            const runs = await Promise.all(
               (await repo.listMaterializations(ENV_ID, PKG))
                  .filter((m) => !before.has(m.id))
                  .map((m) => settled(m.id)),
            );
            const packaged = s1 === "package" ? V1 : V2;
            const versioned = s1 === "package" ? V2 : V1;
            // The package's schedule follows latest, or with none the
            // newest version; a version-scoped one is its own.
            const fires = [
               versioned,
               ...((latest ?? V2) === packaged ? [packaged] : []),
            ].sort();
            expect(runs.map((m) => m.version!).sort()).toEqual(fires);
            for (const run of runs) await mark(run);
            for (const run of runs) {
               expect(tablesOf(run).length).toBe(4);
               expect(await answersOf(run.version!)).toEqual(
                  all(MARK[run.version!]),
               );
            }
         }
         // An auto-run asked for by hand: refused only for the
         // package-scoped version that is not latest.
         for (const [version, scope] of [
            [V1, s1],
            [V2, s2],
         ] as const) {
            const run = buildVersion(version, true).then(
               (m) => m.status,
               (e) => (e as { reason?: string }).reason,
            );
            expect(await run).toBe(
               scope === "package" && latest !== null && latest !== version
                  ? "VERSION_NOT_LATEST"
                  : "MANIFEST_FILE_READY",
            );
         }
      });
   }

   // Three versions that store the same rows behind a gate each reads
   // differently: 1.0.0 and 3.0.0 are package-scoped and share one table,
   // 2.0.0 has its own. Every caller of every version is answered as that
   // version answers live, whoever built the table it reads.
   const V3 = "3.0.0";
   const GATED: [string, Scope][] = [
      [V1, "package"],
      [V2, "version"],
      [V3, "package"],
   ];
   const CALLERS = [["x"], ["y"], ["z"], ["x", "z"], ["nobody"], []];

   const gatedModel = (
      gate: string,
   ): string => `##! experimental { persistence givens }
given: GROUPS :: string[]
source: base is warehouse.table('gated_rows')
${gate}
#(materialize)
source: gated is base -> { group_by: one, two, three; aggregate: total is n.sum() }
${gate}
source: live is base -> { group_by: one, two, three; aggregate: total is n.sum() }
`;

   /** What a caller gets: the rows, or the refusal's name and status. */
   async function ask(version: string, source: string, groups: string[]) {
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(version),
      });
      try {
         const result = await (await heldModel(pkg, "model.malloy"))!.runQuery(
            unrecordedAudit(),
            {
               query: `run: ${source} -> { select: *; order_by: one, two, three }`,
               givens: { GROUPS: groups },
            },
         );
         const rows = (
            result as unknown as {
               compactResult: Record<string, string | number>[];
            }
         ).compactResult;
         return {
            keys: rows.map((r) => `${r.one}${r.two}${r.three}`),
            totals: [...new Set(rows.map((r) => Number(r.total)))],
         };
      } catch (error) {
         return { refused: (error as Error).name };
      }
   }

   /** Column `i` of the row must be in the caller's groups. */
   const rowsWhere = (i: number, groups: string[]) =>
      ["xxx", "xyz", "yzx", "zxy"].filter((key) => groups.includes(key[i]));

   for (const [kind, gates, expected] of [
      [
         "gated",
         [
            "#(authorize) 'x' in $GROUPS",
            "#(authorize) 'y' in $GROUPS",
            "#(authorize) 'z' in $GROUPS",
         ],
         (i: number, groups: string[]) =>
            groups.includes("xyz"[i])
               ? { keys: ["xxx", "xyz", "yzx", "zxy"] }
               : { refused: "AccessDeniedError" },
      ],
      [
         "filtered",
         [
            "#(access_filter) one in $GROUPS",
            "#(access_filter) two in $GROUPS",
            "#(access_filter) three in $GROUPS",
         ],
         (i: number, groups: string[]) => ({ keys: rowsWhere(i, groups) }),
      ],
   ] as const) {
      it(`a ${kind} source: each caller gets what live gives, whichever version built the table`, async () => {
         // A table: a stored one does not answer a row filter over SQL.
         await warehouseSQL(
            "CREATE TABLE gated_rows AS SELECT * FROM (VALUES ('x', 'y', 'z', 1), " +
               "('y', 'z', 'x', 2), ('z', 'x', 'y', 3), ('x', 'x', 'x', 4)) AS t(one, two, three, n)",
         );
         for (const [i, [version, scope]] of GATED.entries()) {
            await publish(version, gatedModel(gates[i]), scope, "explicit");
         }
         /** Every caller of every version; `from` is the table's mark, or null for live. */
         async function everyCaller(from: (number | null)[]) {
            for (const [i, [version]] of GATED.entries()) {
               for (const groups of CALLERS) {
                  const { totals, ...stored } = await ask(
                     version,
                     "gated",
                     groups,
                  );
                  const { totals: liveTotals, ...live } = await ask(
                     version,
                     "live",
                     groups,
                  );
                  const at = `${version} ${groups}`;
                  expect([at, stored]).toEqual([at, live]);
                  expect([at, stored as unknown]).toEqual([
                     at,
                     expected(i, groups),
                  ]);
                  // Which table answered the rows it did get.
                  expect([at, totals]).toEqual([
                     at,
                     totals?.length && from[i] !== null
                        ? [from[i]]
                        : liveTotals,
                  ]);
               }
            }
         }
         const markWith = async (run: Materialization, mark: number) => {
            expect(run.status).toBe("MANIFEST_FILE_READY");
            const [table, ...more] = tablesOf(run);
            expect(more).toEqual([]);
            await warehouseSQL(`UPDATE "${table}" SET total = ${mark}`);
            return table;
         };

         await everyCaller([null, null, null]);
         const first = await markWith(await buildVersion(V1), 101);
         await everyCaller([101, null, 101]);
         const own = await markWith(await buildVersion(V2), 202);
         expect(own).not.toBe(first);
         await everyCaller([101, 202, 101]);
         const again = await markWith(await buildVersion(V3, true), 303);
         expect(again).toBe(first);
         await everyCaller([303, 202, 303]);
         await restart();
         await everyCaller([303, 202, 303]);
         await env.getVersionService()!.setLatest(PKG, V2);
         await everyCaller([303, 202, 303]);
      });
   }
});
