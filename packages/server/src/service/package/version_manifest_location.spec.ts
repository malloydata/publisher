// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version's `manifestLocation` is the build manifest its
 * registry row names, through every bind: its publisher.json is immutable
 * content and never says. Two things read it:
 *
 * - `boundManifestOf`, so a publish or `setManifest` naming the manifest a
 *   version already serves binds nothing again;
 * - the local-store paths, so a version bound to a host manifest is never
 *   overlaid with this server's own run-store entries.
 *
 * A version a host has bound is the host's from then on (its row's
 * `hostOwned`): cleared, reloaded or restarted, it serves live until the host
 * binds it again, never what this server's own run store holds. A version no
 * host bound binds its own store on a clear.
 *
 * Driven on real versions in a real Environment, over a DuckDB registry.
 */
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type {
   ManifestEntry,
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../storage/duckdb/schema";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { Environment, type VersionHolder } from "../environment/environment";
import type { HeldVersions } from "../start/held_versions";
import type { EnvironmentStore } from "../server_root/environment_store";
import { MaterializationService } from "../materialization/run/materialization_service";
import {
   internalErrorToHttpError,
   ManifestBindFailedError,
   MaterializationConflictError,
} from "../../errors";
import { parsePackageName, VersionRef } from "../core/identity";
import { runStoreBindingResolverFor } from "../materialization";
import { QueryPrivileges } from "../query/model_query_request";
import type { Package } from "./package";
import express from "express";
import request from "supertest";
import { registerVersionRoutes } from "../../routes/versions";
import { VersionController } from "../../controller/version.controller";
import { fakeOf } from "../../test_helpers/store_fakes";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../server_root/environment_ports";
import { ManifestUnusableError } from "../materialization/run/manifest_loader";
import { versionSlotOf } from "../../test_helpers/version_slot_state";
import { LEGACY_HOST } from "../versions/version_owner";
import { rebindTo } from "../../test_helpers/spec_environment";
import { heldModel } from "../../test_helpers/spec_environment";

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
/** What this server's own run store answers for the package. */
let localStore: Record<string, ManifestEntry>;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "version-manifest-location-")),
   );
   envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   repo = createDuckDBRepository(db);
   localStore = {};
   env = await bootEnvironment();
});

/**
 * An Environment over the test's registry and folder, as a server boots one:
 * a second call is a restart, which reads every version from its row.
 */
async function bootEnvironment(): Promise<Environment> {
   const env = await Environment.create(ENV, envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   env.setRunStoreBindingResolver(async () => localStore);
   return env;
}

afterEach(async () => {
   await env.closeAllConnections().catch(() => undefined);
   await db.close();
   fs.rmSync(root, { recursive: true, force: true });
});

const versions = () => env.getVersionService()!;

function source(version: string): string {
   const dir = path.join(root, "sources", version);
   writePackageFiles(
      dir,
      { "m.malloy": MODEL },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

function publish(version: string, manifestLocation?: string) {
   const location = source(version);
   return versions().publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      {
         sourceLocation: location,
         promotion: "on-publish",
         ...(manifestLocation ? { manifestLocation } : {}),
      },
   );
}

const loadedVersion = (versionId: string): Promise<Package> =>
   env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(versionId),
   });

const rowOf = async (versionId: string) =>
   (await versions().getVersion(PKG, versionId)).manifestPath;

/** `summary`'s total `n`: 1 live, else the `n` of the table it is bound to. */
async function total(pkg: Package): Promise<number> {
   const res = await (await heldModel(now(pkg), "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: "run: summary -> { aggregate: t is n.sum() }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

/** The copy that answers for the version of `pkg` now: each bind makes another one. */
const now = (pkg: Package): Package =>
   (pkg.getVersionId() === undefined
      ? env.peekPackage(pkg.getPackageName())
      : env.peekVersion(PKG, pkg.getVersionId()!)) ?? pkg;

/**
 * `host` (42) and `local` (7) in the version's own DuckDB, and the version bound
 * again: it was bound before they were there.
 */
async function storeTables(pkg: Package): Promise<void> {
   const duckdb = await now(pkg)
      .getMalloyConfig()
      .connections.lookupConnection("duckdb");
   await duckdb.runSQL(
      `CREATE OR REPLACE TABLE summary_host AS SELECT 1 AS a, 42::BIGINT AS n`,
   );
   await duckdb.runSQL(
      `CREATE OR REPLACE TABLE summary_local AS SELECT 1 AS a, 7::BIGINT AS n`,
   );
   if (pkg.getVersionId() !== undefined) await rebound(pkg);
   const { binding } = now(pkg).materialization();
   expect(binding.hasUnreadDatabaseTables()).toBe(false);
}

/** Binds the version of `pkg` again to what its row and its store say. */
async function rebound(pkg: Package): Promise<void> {
   const { versionHolder } = env as unknown as { versionHolder: VersionHolder };
   const error = await versionHolder.rebind({
      environmentName: ENV,
      packageName: PKG,
      versionId: pkg.getVersionId()!,
   });
   if (error) throw error;
}

/** Each summary table's columns, as its build records them (host_manifest.ts). */
const SUMMARY_TYPES = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

const entryFor = (
   id: string,
   physicalTableName: string,
   dataAsOf?: string,
): ManifestEntry =>
   withNativeSchema(
      {
         sourceEntityId: id,
         sourceName: "summary",
         physicalTableName,
         connectionName: "duckdb",
         ...(dataAsOf ? { dataAsOf } : {}),
      },
      SUMMARY_TYPES,
   ) as ManifestEntry;

/**
 * Publish `version` live and return `summary`'s source entity id in it (a
 * version names its own).
 */
async function publishLive(version: string): Promise<string> {
   await publish(version);
   const id = Object.values(
      (await loadedVersion(version)).getBuildPlan()?.sources ?? {},
   )[0]?.sourceEntityId;
   expect(id).toBeString();
   return id!;
}

/** Drop the version from memory, so the next read loads it from its row. */
async function loadAfresh(version: string): Promise<Package> {
   const before = await loadedVersion(version);
   env.unloadVersionForMemory(PKG, version);
   const after = await loadedVersion(version);
   expect(after).not.toBe(before);
   return after;
}

/** A host manifest binding `summary` to `table`, written to `name`. */
function writeManifest(
   name: string,
   id: string,
   table: string,
   dataAsOf?: string,
): string {
   const file = path.join(root, name);
   fs.writeFileSync(
      file,
      JSON.stringify({
         builtAt: new Date().toISOString(),
         strict: false,
         entries: { [id]: entryFor(id, table, dataAsOf) },
      }),
   );
   return file;
}

const tableOf = (pkg: Package, id: string) =>
   now(pkg).materialization().binding.getBuildManifestEntries()?.[id]
      ?.tableName;

/** A MaterializationService over `env`, as main_server.ts wires it. */
function materializationService(): MaterializationService {
   const store = {
      storageManager: { getRepository: () => repo },
      getEnvironment: async () => env,
      getLoadedEnvironments: () => [env],
   } as unknown as EnvironmentStore;
   return new MaterializationService(store);
}

/** A run, once it has ended and its service stopped tracking it. */
async function settled(
   service: MaterializationService,
   id: string,
): Promise<Materialization> {
   const deadline = Date.now() + 60_000;
   const running = (
      service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   for (;;) {
      const m = await repo.getMaterializationById(id);
      if (
         m &&
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status) &&
         !running.has(id)
      ) {
         return m;
      }
      if (Date.now() > deadline) throw new Error(`run ${id} never settled`);
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

/** A host's instructed run of `version`, building `summary` into `table`, once settled. */
async function instructedRun(
   version: string,
   id: string,
   table: string,
): Promise<Materialization> {
   const pkg = await loadedVersion(version);
   const source = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) => s.sourceEntityId === id,
   )!;
   const service = materializationService();
   return settled(
      service,
      (
         await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse(version),
            buildInstructions: [
               {
                  sourceID: source.sourceID,
                  sourceEntityId: id,
                  physicalTableName: table,
                  generation: 1,
                  realization: "COPY",
               },
            ] as never,
         })
      ).id,
   );
}

type Rebinder = {
   bindManifest(pkg: Package, uri: string): Promise<void>;
   bindVersionManifest(pkg: Package, uri: string | null): Promise<void>;
};
const internals = () => env as unknown as Rebinder;

describe("a version's manifestLocation is its registry row's", () => {
   it("after a load, a table-changing rebind, a freshness-only rebind and an identical rebind", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      // A load, compiled over the row's manifest and bound to it.
      const pkg = await loadAfresh("1.0.0");
      expect(await rowOf("1.0.0")).toBe(host);
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(now(pkg).getManifestLocation()).toBe(host);

      // A table-changing rebind recompiles the models.
      const other = writeManifest("other.json", id, "summary_local");
      await versions().setManifest(PKG, "1.0.0", other);
      expect(await rowOf("1.0.0")).toBe(other);
      expect(tableOf(pkg, id)).toBe('"summary_local"');
      expect(now(pkg).getManifestLocation()).toBe(other);

      // A freshness-only rebind binds without a compile.
      const fresher = writeManifest(
         "fresher.json",
         id,
         "summary_local",
         "2026-11-02T00:00:00Z",
      );
      await versions().setManifest(PKG, "1.0.0", fresher);
      expect(await rowOf("1.0.0")).toBe(fresher);
      expect(now(pkg).getManifestLocation()).toBe(fresher);

      // The identical manifest again.
      await internals().bindManifest(pkg, fresher);
      expect(now(pkg).getManifestLocation()).toBe(fresher);
      expect(await rowOf("1.0.0")).toBe(fresher);
   });

   it("is never overlaid from the local run store when bound to a host manifest", async () => {
      const id = await publishLive("1.0.0");
      // This server's own runs hold an entry for the same source.
      localStore = { [id]: entryFor(id, "summary_local") };
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const resolver = spyOn(
         env as unknown as {
            runStoreBindingResolver: () => Promise<unknown>;
         },
         "runStoreBindingResolver",
      );

      // A load bound to the host manifest.
      const pkg = await loadAfresh("1.0.0");
      await storeTables(pkg);
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(await total(pkg)).toBe(42);

      // A freshness-only rebind, then a rebind from the store.
      const fresher = writeManifest(
         "fresher.json",
         id,
         "summary_host",
         "2026-11-02T00:00:00Z",
      );
      await versions().setManifest(PKG, "1.0.0", fresher);
      await rebindTo(env, PKG, "1.0.0", async () => localStore);
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(await total(pkg)).toBe(42);
      // The host-bound version never asked the local store.
      expect(resolver).not.toHaveBeenCalled();
   });

   it("does not serve a run's tables when a host manifest is bound while it builds", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      const service = materializationService();
      // The manifest is bound after the run is created, before it loads.
      const internal = env as unknown as {
         loadRunManifest: Environment["loadRunManifest"];
      };
      const original = internal.loadRunManifest.bind(env);
      spyOn(internal, "loadRunManifest").mockImplementation(async (params) => {
         await versions().setManifest(PKG, "1.0.0", host);
         return original(params);
      });
      const run = await settled(
         service,
         (
            await service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            })
         ).id,
      );
      // Built and committed, but not served, as a load that did not take.
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const built = (run.manifest as { entries?: Record<string, unknown> })
         ?.entries;
      expect(Object.keys(built ?? {})).toContain(id);
      expect(run.metadata?.autoLoad).toBe("failed");
      expect(String(run.metadata?.autoLoadError)).toContain("host manifest");

      // What the version serves is the host's.
      const pkg = await loadedVersion("1.0.0");
      await storeTables(pkg);
      expect(now(pkg).getManifestLocation()).toBe(host);
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(await total(pkg)).toBe(42);
   });

   it("serves live once a host clears its manifest, never the local store, through a reload and a restart", async () => {
      const id = await publishLive("1.0.0");
      // This server's own store holds a table for the source.
      localStore = { [id]: entryFor(id, "summary_local") };
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const pkg = await loadedVersion("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(42);
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(true);

      await versions().setManifest(PKG, "1.0.0", null);
      expect(now(pkg).getManifestLocation()).toBeNull();
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);
      // Reported as not bound, as a version with nothing bound is, and the
      // row names no manifest but keeps the mark.
      expect(now(pkg).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "unbound",
         manifestEntryCount: 0,
         boundManifestUri: null,
      });
      expect(await versions().getVersion(PKG, "1.0.0")).toMatchObject({
         manifestPath: null,
         hostOwned: true,
      });

      // The host drops the tables it retired: nothing reads them.
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL("DROP TABLE summary_local");
      await duckdb.runSQL("DROP TABLE summary_host");
      expect(await total(pkg)).toBe(1);

      const resolver = spyOn(
         env as unknown as {
            runStoreBindingResolver: () => Promise<unknown>;
         },
         "runStoreBindingResolver",
      );
      // A rebind from the store leaves it live.
      await rebindTo(env, PKG, "1.0.0", async () => localStore);
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);

      // A reload: loaded afresh from its row, it stays live.
      const reloaded = await loadAfresh("1.0.0");
      expect(now(reloaded).getManifestLocation()).toBeNull();
      expect(tableOf(reloaded, id)).toBeUndefined();
      expect(reloaded.materialization().binding.hasUnreadDatabaseTables()).toBe(
         false,
      );
      expect(await total(reloaded)).toBe(1);
      expect(now(reloaded).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "unbound",
         boundManifestUri: null,
      });
      expect(resolver).not.toHaveBeenCalled();

      // A restart: a new Environment reads the mark from the row.
      await env.closeAllConnections();
      env = await bootEnvironment();
      const restarted = await loadedVersion("1.0.0");
      expect(now(restarted).getManifestLocation()).toBeNull();
      expect(tableOf(restarted, id)).toBeUndefined();
      expect(await total(restarted)).toBe(1);
      expect(now(restarted).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "unbound",
         boundManifestUri: null,
      });

      // Until the host binds it again.
      await storeTables(restarted);
      await versions().setManifest(PKG, "1.0.0", host);
      expect(tableOf(restarted, id)).toBe('"summary_host"');
      expect(await total(restarted)).toBe(42);
   });

   it("reports not bound once a host clears an empty manifest", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const empty = path.join(root, "empty.json");
      fs.writeFileSync(
         empty,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );
      await versions().setManifest(PKG, "1.0.0", empty);
      const pkg = await loadedVersion("1.0.0");
      expect(now(pkg).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestUri: empty,
      });

      await versions().setManifest(PKG, "1.0.0", null);
      expect(now(pkg).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "unbound",
         manifestEntryCount: 0,
         boundManifestUri: null,
      });
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);
   });

   it("forgets a host's mark with its package: the same id published again binds the local store", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const owned = await loadedVersion("1.0.0");
      expect(env.isHostOwned(owned)).toBe(true);

      // The manifest it bound, which a lazy load of a host-owned version
      // falls back to when the fetch fails.
      const lastBound = (
         env as unknown as { lastBoundManifests: Map<string, unknown> }
      ).lastBoundManifests;
      const ofPackage = () =>
         [...lastBound.keys()].filter((k) => k.startsWith(`${PKG}@`));
      expect(ofPackage()).not.toEqual([]);

      await env.deletePackage(PKG, {
         removeRecords: async () => {
            const e = await repo.getEnvironmentByName(ENV);
            const p = await repo.getPackageByName(e!.id, PKG);
            return repo.deletePackage(p!.id);
         },
      });
      // Gone with the mark: a version published again under the id never
      // falls back to the deleted package's manifest.
      expect(ofPackage()).toEqual([]);

      // Published again under the same id: standalone, not the host's.
      const again = await publishLive("1.0.0");
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(false);
      localStore = { [again]: entryFor(again, "summary_local") };
      const pkg = await loadAfresh("1.0.0");
      expect(env.isHostOwned(pkg)).toBe(false);
      await storeTables(pkg);
      expect(tableOf(pkg, again)).toBe('"summary_local"');
      expect(await total(pkg)).toBe(7);
   });

   it("binds the local store on a clear when no host bound it", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const pkg = await loadAfresh("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(7);

      await versions().setManifest(PKG, "1.0.0", null);
      expect(await versions().getVersion(PKG, "1.0.0")).toMatchObject({
         manifestPath: null,
         hostOwned: false,
      });
      expect(tableOf(pkg, id)).toBe('"summary_local"');
      expect(await total(pkg)).toBe(7);
   });

   it("is bound from the local run store when bound to no manifest", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const pkg = await loadAfresh("1.0.0");
      await storeTables(pkg);
      expect(now(pkg).getManifestLocation()).toBeNull();
      expect(await total(pkg)).toBe(7);
   });

   it("clears with a setManifest to none, serving live", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const pkg = await loadedVersion("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(42);

      await versions().setManifest(PKG, "1.0.0", null);
      expect(await rowOf("1.0.0")).toBeNull();
      expect(now(pkg).getManifestLocation()).toBeNull();
      expect(
         now(pkg).materialization().binding.getBuildManifestEntries() ?? {},
      ).toEqual({});
      expect(await total(pkg)).toBe(1);
      // And a load afresh stays live.
      const reloaded = await loadAfresh("1.0.0");
      expect(now(reloaded).getManifestLocation()).toBeNull();
      // Not unread: nothing is bound.
      await storeTables(reloaded);
      expect(await total(reloaded)).toBe(1);
   });
});

describe("a host manifest that still carries retired values", () => {
   // A host's stored entries, echoed back by a control plane that predates
   // 0.25.0: the freshness trio, keys no entry has, with any value (a stored
   // table's freshness is its declaration's alone, so these are neither read
   // nor refused), and an entry under the removed `origin: "preaggregate"`,
   // an origin nothing reads: it still binds by its address, as its plan
   // says (tier_vocabulary.spec.ts pins that it is no longer a rollup).
   const RETIRED: Record<string, unknown>[] = [
      { freshnessWindowSeconds: 3600, freshnessFallback: "refuse" },
      { freshnessFallback: "bogus", freshnessMaxSeconds: null },
      { freshnessWindowSeconds: "3600", freshnessMaxSeconds: -1 },
      { freshnessFallback: 7, freshnessWindowSeconds: null },
   ];

   function writeRetired(
      name: string,
      id: string,
      table: string,
      retired: Record<string, unknown>,
   ): string {
      const file = path.join(root, name);
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [id]: { ...entryFor(id, table), ...retired },
               "rollup-stored-by-an-older-release": {
                  ...entryFor(
                     "rollup-stored-by-an-older-release",
                     "summary_rollup",
                  ),
                  sourceName: "summary__rollup",
                  origin: "preaggregate",
                  ...retired,
               },
            },
         }),
      );
      return file;
   }

   async function bindOverHttp(location: string) {
      const store = fakeOf<PackageLookup & ConfigFreezeReader>({
         publisherConfigIsFrozen: false,
         getEnvironment: async () => env,
      });
      const app = express();
      app.use(express.json());
      registerVersionRoutes(
         app,
         "/api/v0/environments/:environmentName/packages/:packageName",
         new VersionController(store),
      );
      return request(app)
         .put(
            `/api/v0/environments/${ENV}/packages/${PKG}/versions/1.0.0/manifest`,
         )
         .send({ manifestLocation: location });
   }

   it("binds through PUT …/manifest, a publish and a load, and serves the host's table", async () => {
      const id = await publishLive("1.0.0");
      const duckdb = await (await loadedVersion("1.0.0"))
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE summary_host AS SELECT 1 AS a, 42::BIGINT AS n`,
      );
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE summary_local AS SELECT 1 AS a, 7::BIGINT AS n`,
      );
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE summary_rollup AS SELECT 1 AS a, 1::BIGINT AS n`,
      );
      for (const [i, retired] of RETIRED.entries()) {
         const label = JSON.stringify(retired);
         // The manifest bind route.
         const put = writeRetired(`put-${i}.json`, id, "summary_host", retired);
         const answer = await bindOverHttp(put);
         expect([label, answer.status]).toEqual([label, 200]);
         let pkg = await loadedVersion("1.0.0");
         expect([label, tableOf(pkg, id)]).toEqual([label, '"summary_host"']);
         expect(await total(pkg)).toBe(42);
         // A placement: a publish that names the manifest.
         const placed = writeRetired(
            `publish-${i}.json`,
            id,
            "summary_local",
            retired,
         );
         await publish("1.0.0", placed);
         pkg = await loadedVersion("1.0.0");
         expect([label, tableOf(pkg, id)]).toEqual([label, '"summary_local"']);
         // A load that reads the row's manifest.
         pkg = await loadAfresh("1.0.0");
         expect([label, now(pkg).getManifestLocation()]).toEqual([
            label,
            placed,
         ]);
         expect(await total(pkg)).toBe(7);
      }
   });
});

describe("a local run of a host-bound package or version", () => {
   it("is refused with a 409 for a version bound to a host manifest, before anything is built", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const refused = await materializationService()
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         })
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(MaterializationConflictError);
      expect(internalErrorToHttpError(refused as Error).status).toBe(409);
      expect(internalErrorToHttpError(refused as Error).json.reason).toBe(
         "MATERIALIZATION_CONFLICT",
      );
      expect((refused as Error).message).toContain(
         "a local run would build tables it cannot serve",
      );
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("refuses instructions that name one table twice with a 400, BUILD_INSTRUCTIONS_INVALID", async () => {
      const id = await publishLive("1.0.0");
      const pkg = await loadedVersion("1.0.0");
      const source = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.sourceEntityId === id,
      )!;
      const instruction = {
         sourceID: source.sourceID,
         sourceEntityId: id,
         physicalTableName: "summary_twice",
         generation: 1,
         realization: "COPY",
      };
      const refused = await materializationService()
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
            buildInstructions: [instruction, instruction] as never,
         })
         .then(
            () => new Error("not refused"),
            (error: unknown) => error as Error,
         );
      expect(refused.message).toContain("more than once");
      expect(internalErrorToHttpError(refused).json).toMatchObject({
         code: 400,
         reason: "BUILD_INSTRUCTIONS_INVALID",
      });
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("is refused with a 409 for an unversioned package bound to a host manifest", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      writePackageFiles(
         path.join(root, "env", "solo"),
         { "m.malloy": MODEL },
         { manifest: { name: "solo", manifestLocation: host } },
      );
      const refused = await materializationService()
         .createMaterialization(ENV, "solo", {})
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(MaterializationConflictError);
      expect(internalErrorToHttpError(refused as Error).status).toBe(409);
      expect(internalErrorToHttpError(refused as Error).json.reason).toBe(
         "MATERIALIZATION_CONFLICT",
      );
      expect((refused as Error).message).toContain("Package solo is bound");
   });

   it("builds a host's instructed run of a cleared host-owned version, and serves it live, through a restart", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      await versions().setManifest(PKG, "1.0.0", null);

      // Accepted (it has buildInstructions), built, and not served: an
      // instructed run never loads its own tables.
      const run = await instructedRun("1.0.0", id, "summary_built");
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const pkg = await loadedVersion("1.0.0");
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);

      // The store now holds the run's table; a restart still serves live.
      localStore = { [id]: entryFor(id, "summary_built") };
      await env.closeAllConnections();
      env = await bootEnvironment();
      const restarted = await loadedVersion("1.0.0");
      expect(tableOf(restarted, id)).toBeUndefined();
      expect(await total(restarted)).toBe(1);
   });

   it("builds a host's instructed run of a version still bound to a host manifest, which keeps serving the host's table, through a restart", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const pkg = await loadedVersion("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(42);

      const run = await instructedRun("1.0.0", id, "summary_built");
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(await total(pkg)).toBe(42);

      localStore = { [id]: entryFor(id, "summary_built") };
      await env.closeAllConnections();
      env = await bootEnvironment();
      const restarted = await loadedVersion("1.0.0");
      await storeTables(restarted);
      expect(tableOf(restarted, id)).toBe('"summary_host"');
      expect(await total(restarted)).toBe(42);
   });

   it("makes a version a host built host-owned, though no host bound it", async () => {
      const id = await publishLive("1.0.0");
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(false);
      const run = await instructedRun("1.0.0", id, "summary_built");
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(true);

      // Its build is in the store; a clear serves live, never it, and a
      // local run is refused.
      localStore = { [id]: entryFor(id, "summary_built") };
      const pkg = await loadedVersion("1.0.0");
      await versions().setManifest(PKG, "1.0.0", null);
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);
      const refused = await materializationService()
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         })
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(MaterializationConflictError);
   });

   it("takes a loaded version serving its local store live when a host's instructed run of it commits", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const pkg = await loadAfresh("1.0.0");
      await storeTables(pkg);
      expect(tableOf(pkg, id)).toBe('"summary_local"');
      expect(await total(pkg)).toBe(7);

      const run = await instructedRun("1.0.0", id, "summary_built");
      expect(run.status).toBe("MANIFEST_FILE_READY");
      // The same loaded copy: live, and reported so.
      expect(await loadedVersion("1.0.0")).toBe(pkg);
      expect(env.isHostOwned(pkg)).toBe(true);
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);
      expect(now(pkg).getOperationalFields()).toMatchObject({
         manifestBindingStatus: "unbound",
         boundManifestUri: null,
      });
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(true);
      // A rebind from the store, which now holds the run's table, leaves it.
      localStore = { [id]: entryFor(id, "summary_built") };
      await rebindTo(env, PKG, "1.0.0", async () => localStore);
      expect(tableOf(pkg, id)).toBeUndefined();
      expect(await total(pkg)).toBe(1);
   });

   it("does not make a version host-owned when its manifest never binds", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const pkg = await loadAfresh("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(7);

      // A mistyped manifest: its fetch fails, so it is refused and nothing
      // of it is applied, the name it gave included.
      const refused = await versions()
         .setManifest(PKG, "1.0.0", path.join(root, "no-such-manifest.json"))
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(ManifestBindFailedError);
      expect(internalErrorToHttpError(refused as Error).json).toMatchObject({
         code: 400,
         reason: "MANIFEST_UNAVAILABLE",
      });
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(false);
      expect(await rowOf("1.0.0")).toBeNull();
      expect(env.isHostOwned(pkg)).toBe(false);
      expect(tableOf(pkg, id)).toBe('"summary_local"');
      expect(await total(pkg)).toBe(7);

      // Cleared, it is the standalone version it was: its store serves.
      await versions().setManifest(PKG, "1.0.0", null);
      expect(env.isHostOwned(pkg)).toBe(false);
      expect(tableOf(pkg, id)).toBe('"summary_local"');
      expect(await total(pkg)).toBe(7);
   });

   it("does not count a run of an unloaded host-owned version as loaded", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      await versions().setManifest(PKG, "1.0.0", null);
      versions().cache.evict(PKG, "1.0.0");
      const outcome = await env.loadRunManifest({
         packageName: PKG,
         versionId: "1.0.0",
         database: {},
         extracts: {},
         commit: async () => undefined,
      });
      expect(outcome).toMatchObject({
         loaded: false,
         step: "bind",
         hostOwned: true,
      });
   });

   it("is refused with a 409 once a host has bound the version, after it clears the manifest too", async () => {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      await versions().setManifest(PKG, "1.0.0", null);
      const refused = await materializationService()
         .createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse("1.0.0"),
         })
         .catch((error: unknown) => error);
      expect(refused).toBeInstanceOf(MaterializationConflictError);
      expect(internalErrorToHttpError(refused as Error).status).toBe(409);
      expect(internalErrorToHttpError(refused as Error).json.reason).toBe(
         "MATERIALIZATION_CONFLICT",
      );
      expect((refused as Error).message).toContain(
         "has been bound or built by a host",
      );
      expect(await repo.listMaterializations(ENV_ID, PKG)).toEqual([]);
   });

   it("runs, and serves what it built, for a version no host bound", async () => {
      const id = await publishLive("1.0.0");
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      const service = materializationService();
      const run = await settled(
         service,
         (
            await service.createMaterialization(ENV, PKG, {
               versionId: VersionRef.parse("1.0.0"),
            })
         ).id,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(run.metadata?.autoLoad).toBe("loaded");
      const pkg = await loadedVersion("1.0.0");
      expect(tableOf(pkg, id)).toBeString();
   });

   it("serves what the local store holds as soon as an unversioned package's manifest is cleared, where it restores from the store", async () => {
      env.restoreUnversionedBindingsFromLocalStore(true);
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      writePackageFiles(
         path.join(root, "env", "solo"),
         { "m.malloy": MODEL },
         { manifest: { name: "solo", manifestLocation: host } },
      );
      const solo = await env.getPackage(parsePackageName("solo"), false);
      const soloId = Object.values(solo.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId as string;
      localStore = { [soloId]: entryFor(soloId, "summary_local") };
      // Not unread: its host table is another definition's: no source here reads it.
      await storeTables(solo);
      expect(solo.getManifestLocation()).toBe(host);

      await env.updatePackage("solo", { name: "solo", manifestLocation: null });
      expect(env.peekPackage("solo")!.getManifestLocation()).toBeNull();
      expect(tableOf(solo, soloId)).toBe('"summary_local"');
      expect(await total(solo)).toBe(7);
   });

   it("goes live when an unversioned package's manifest is cleared, where it does not restore from the store", async () => {
      // An environment created at runtime: unversioned packages serve live
      // until a build binds them, a clear included.
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      writePackageFiles(
         path.join(root, "env", "solo"),
         { "m.malloy": MODEL },
         { manifest: { name: "solo", manifestLocation: host } },
      );
      const solo = await env.getPackage(parsePackageName("solo"), false);
      const soloId = Object.values(solo.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId as string;
      localStore = { [soloId]: entryFor(soloId, "summary_local") };
      const resolver = spyOn(
         env as unknown as {
            runStoreBindingResolver: () => Promise<unknown>;
         },
         "runStoreBindingResolver",
      );
      // Not unread: its host table is another definition's: no source here reads it.
      await storeTables(solo);

      await env.updatePackage("solo", { name: "solo", manifestLocation: null });
      expect(env.peekPackage("solo")!.getManifestLocation()).toBeNull();
      expect(tableOf(solo, soloId)).toBeUndefined();
      expect(await total(solo)).toBe(1);
      expect(resolver).not.toHaveBeenCalled();
   });
});

describe("a host-owned version whose manifest fetch fails at load", () => {
   type Fetcher = {
      fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
   };
   const unavailable = () =>
      Object.assign(new Error("Service Unavailable"), { code: 503 });

   /** The fetch throws `error` this many times, then reads the store. */
   function failFetches(times: number, error: () => unknown) {
      const fetcher = env as unknown as Fetcher;
      const real = fetcher.fetchManifestEntriesWithTimeout.bind(env);
      let left = times;
      return spyOn(
         fetcher,
         "fetchManifestEntriesWithTimeout",
      ).mockImplementation(async (location: string) => {
         if (left > 0) {
            left--;
            throw error();
         }
         return real(location);
      });
   }

   /** 1.0.0 bound to a host manifest, its table read: what it serves. */
   async function hostBound(): Promise<{
      id: string;
      host: string;
   }> {
      const id = await publishLive("1.0.0");
      const host = writeManifest("host.json", id, "summary_host");
      await versions().setManifest(PKG, "1.0.0", host);
      const pkg = await loadedVersion("1.0.0");
      await storeTables(pkg);
      expect(await total(pkg)).toBe(42);
      return { id, host };
   }

   it("serves live, bind_failed, when a start cannot read the manifest, and binds once the store answers", async () => {
      const { id } = await hostBound();
      // A restart: this server has bound nothing yet.
      await env.closeAllConnections();
      env = await bootEnvironment();
      const fetch = failFetches(1, unavailable);
      try {
         const restarted = await loadedVersion("1.0.0");
         expect(
            now(restarted).getOperationalFields().manifestBindingStatus,
         ).toBe("bind_failed");
         // The store answers again.
         await rebound(restarted);
         expect(tableOf(restarted, id)).toBe('"summary_host"');
         // A restart's DuckDB starts empty: its tables, once read, serve.
         await storeTables(restarted);
         expect(await total(restarted)).toBe(42);
      } finally {
         fetch.mockRestore();
      }
   });

   it("reads a manifest again that a bind could not read, soon, and serves the last one until then", async () => {
      const { id } = await hostBound();
      const { versionHolder } = env as unknown as {
         versionHolder: HeldVersions;
      };
      const boundTable = async () => tableOf(await loadedVersion("1.0.0"), id);
      // Its host writes another table into it, and a bind that no request asks for cannot read it.
      writeManifest("host.json", id, "summary_next");
      const fetch = failFetches(2, unavailable);
      let stop = () => {};
      try {
         await rebound(await loadedVersion("1.0.0"));
         expect(await boundTable()).toBe('"summary_host"');
         // A round never ends here: only the waits for a manifest do.
         stop = versionHolder.bindEvery(3_600_000, 5);
         const until = Date.now() + 10_000;
         while (
            (await boundTable()) !== '"summary_next"' &&
            Date.now() < until
         ) {
            await Bun.sleep(10);
         }
         expect(await boundTable()).toBe('"summary_next"');
         expect(fetch).toHaveBeenCalledTimes(3);
         // It lacks nothing now, and is not read again.
         await Bun.sleep(100);
         expect(fetch).toHaveBeenCalledTimes(3);
      } finally {
         stop();
         fetch.mockRestore();
      }
   });

   it("reads the manifest again after the store refused the read (403), as access can be given back", async () => {
      const { id } = await hostBound();
      const refused = () =>
         Object.assign(new Error("Forbidden"), { code: 403 });
      // A host that names another one is told, and what is bound stays.
      const atBind = failFetches(Number.POSITIVE_INFINITY, refused);
      try {
         const error = await versions()
            .setManifest(PKG, "1.0.0", writeManifest("other.json", id, "other"))
            .catch((thrown: unknown) => thrown);
         expect(error).toBeInstanceOf(ManifestBindFailedError);
         expect(internalErrorToHttpError(error as Error).json).toMatchObject({
            code: 400,
            reason: "MANIFEST_UNAVAILABLE",
         });
      } finally {
         atBind.mockRestore();
      }
      expect(await total(await loadedVersion("1.0.0"))).toBe(42);
      await env.closeAllConnections();
      env = await bootEnvironment();
      const atStart = failFetches(1, refused);
      try {
         const restarted = await loadedVersion("1.0.0");
         expect(
            now(restarted).getOperationalFields().manifestBindingStatus,
         ).toBe("bind_failed");
         await rebound(restarted);
         expect(tableOf(restarted, id)).toBe('"summary_host"');
      } finally {
         atStart.mockRestore();
      }
   });

   it("never stands in for a location that holds no manifest", async () => {
      const { id } = await hostBound();
      await env.closeAllConnections();
      env = await bootEnvironment();
      const fetch = failFetches(
         Number.POSITIVE_INFINITY,
         () => new ManifestUnusableError("not_found", "No build manifest"),
      );
      try {
         const reloaded = await loadedVersion("1.0.0");
         expect(tableOf(reloaded, id)).toBeUndefined();
         expect(
            now(reloaded).getOperationalFields().manifestBindingStatus,
         ).toBe("bind_failed");
         expect(await total(reloaded)).toBe(1);
      } finally {
         fetch.mockRestore();
      }
   });

   it("a manifest rewritten in place is refused, not answered with its old bytes", async () => {
      const { id, host } = await hostBound();
      // The host rewrites its manifest in place with a new build, and the
      // version is not resident when the host binds it, as the store blips.
      writeManifest("host.json", id, "summary_local");
      versions().cache.evict(PKG, "1.0.0");
      const fetch = failFetches(Number.POSITIVE_INFINITY, unavailable);
      try {
         await expect(
            versions().setManifest(PKG, "1.0.0", host),
         ).rejects.toBeInstanceOf(ManifestBindFailedError);
      } finally {
         fetch.mockRestore();
      }
   });

   it("keeps nothing to fall back to for a version once it is archived", async () => {
      const { id } = await hostBound();
      // Not latest, so it can be archived.
      await publishLive("2.0.0");
      await versions().setArchived(PKG, "1.0.0", true);
      const fetch = failFetches(Number.POSITIVE_INFINITY, unavailable);
      try {
         await versions().setArchived(PKG, "1.0.0", false);
         const reloaded = await loadedVersion("1.0.0");
         expect(tableOf(reloaded, id)).toBeUndefined();
         expect(
            now(reloaded).getOperationalFields().manifestBindingStatus,
         ).toBe("bind_failed");
      } finally {
         fetch.mockRestore();
      }
   });

   it("has nothing to fall back to once the host cleared its manifest", async () => {
      const { id, host } = await hostBound();
      await versions().setManifest(PKG, "1.0.0", null);
      // The host names the same location again, as the store goes down.
      const fetch = failFetches(Number.POSITIVE_INFINITY, unavailable);
      try {
         await versions()
            .setManifest(PKG, "1.0.0", host)
            .catch(() => {});
         const reloaded = await loadAfresh("1.0.0");
         expect(tableOf(reloaded, id)).toBeUndefined();
         expect(await total(reloaded)).toBe(1);
      } finally {
         fetch.mockRestore();
      }
   });
});

describe("the registry row's host mark", () => {
   it("fails a host's instructed run whose host mark cannot be written, so a restart never binds the run store for it", async () => {
      const id = await publishLive("1.0.0");
      const failing = spyOn(repo, "markVersionHostOwned").mockImplementation(
         async () => {
            throw new Error("store write failed (injected)");
         },
      );
      let run: Materialization;
      try {
         run = await instructedRun("1.0.0", id, "summary_built");
      } finally {
         failing.mockRestore();
      }
      // Never committed with the row unmarked.
      expect(run.status).toBe("FAILED");
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(false);
      // Run again with the store writable: committed, and the row marked.
      const again = await instructedRun("1.0.0", id, "summary_built");
      expect(again.status).toBe("MANIFEST_FILE_READY");
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(true);
      // A restart serves live, never the run store's table.
      localStore = { [id]: entryFor(id, "summary_built") };
      await env.closeAllConnections();
      env = await bootEnvironment();
      expect(tableOf(await loadedVersion("1.0.0"), id)).toBeUndefined();
   });

   it("keeps a version a host adopted in memory only, its row write failed, off this server's run store until the row says so", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      // A host's bind now fails when its mark cannot be written, so the
      // disagreement is left as a load's mark whose row write failed leaves
      // it: the host's in memory, the row standalone.
      versionSlotOf(env, PKG, "1.0.0").owner = LEGACY_HOST;
      // Row and memory disagree: the row never took the mark.
      const row = await versions().getVersion(PKG, "1.0.0");
      expect(row.hostOwned).toBe(false);
      expect(env.isVersionHostOwned(row)).toBe(true);
      // Not loaded: a run of it is not counted as served.
      versions().cache.evict(PKG, "1.0.0");
      const outcome = await env.loadRunManifest({
         packageName: PKG,
         versionId: "1.0.0",
         database: {},
         extracts: {},
         commit: async () => undefined,
      });
      expect(outcome).toMatchObject({ loaded: false, hostOwned: true });
      // Its next load serves live, never the run store's table.
      const loaded = await loadedVersion("1.0.0");
      expect(tableOf(loaded, id)).toBeUndefined();
      expect(env.isHostOwned(loaded)).toBe(true);
   });

   for (const resident of [true, false]) {
      it(`fails a re-publish naming a manifest whose host mark cannot be written, a copy ${resident ? "loaded" : "not loaded"}, leaving nothing of it`, async () => {
         const id = await publishLive("1.0.0");
         if (!resident) versions().cache.evict(PKG, "1.0.0");
         const failing = spyOn(repo, "bindVersion").mockImplementation(
            async () => {
               throw new Error("store write failed (injected)");
            },
         );
         let refused: unknown;
         try {
            refused = await publish(
               "1.0.0",
               writeManifest("host.json", id, "summary_host"),
            ).catch((error: unknown) => error);
         } finally {
            failing.mockRestore();
         }
         expect(refused).toBeInstanceOf(Error);
         // The write failed, not the manifest: the message says which.
         expect((refused as Error).message).toContain(
            "could not record that a host owns",
         );
         expect((refused as Error).message).not.toContain("could not be bound");
         const row = await versions().getVersion(PKG, "1.0.0");
         expect(row.manifestPath).toBeNull();
         expect(row.hostOwned).toBe(false);
         const after = await loadedVersion("1.0.0");
         expect(env.isHostOwned(after)).toBe(false);
         expect(tableOf(after, id)).toBeUndefined();
      });
   }

   it("fails a re-publish naming a manifest whose host mark cannot be written, keeping a loaded copy on its own store's tables", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      const served = await loadedVersion("1.0.0");
      await storeTables(served);
      expect(tableOf(served, id)).toBe('"summary_local"');
      const failing = spyOn(repo, "bindVersion").mockImplementation(
         async () => {
            throw new Error("store write failed (injected)");
         },
      );
      let refused: unknown;
      try {
         refused = await publish(
            "1.0.0",
            writeManifest("host.json", id, "summary_host"),
         ).catch((error: unknown) => error);
      } finally {
         failing.mockRestore();
      }
      expect(refused).toBeInstanceOf(Error);
      expect((refused as Error).message).toContain(
         "could not record that a host owns",
      );
      // The copy serves what it served: its own store's table, not live.
      const after = await loadedVersion("1.0.0");
      expect(after.getManifestLocation()).toBeNull();
      expect(env.isHostOwned(after)).toBe(false);
      expect(tableOf(after, id)).toBe('"summary_local"');
   });

   it("fails a host's bind whose host mark cannot be written, leaving the version as it was, and binds at the next one", async () => {
      const id = await publishLive("1.0.0");
      localStore = { [id]: entryFor(id, "summary_local") };
      // Served from its own store before the bind, as a standalone version
      // whose store holds a table is: the bind may load its copy apart and
      // leave the one served untouched, so this is what it must keep.
      await storeTables(await loadedVersion("1.0.0"));
      expect(tableOf(await loadedVersion("1.0.0"), id)).toBe('"summary_local"');
      const failing = spyOn(repo, "bindVersion").mockImplementation(
         async () => {
            throw new Error("store write failed (injected)");
         },
      );
      let refused: unknown;
      try {
         refused = await versions()
            .setManifest(
               PKG,
               "1.0.0",
               writeManifest("host.json", id, "summary_host"),
            )
            .catch((error: unknown) => error);
      } finally {
         failing.mockRestore();
      }
      // The request fails, and nothing of the bind stands: the row names no
      // manifest and no host, and the copy, not host-owned in memory either,
      // is put back on what a standalone version binds: its own store.
      expect(refused).toBeInstanceOf(Error);
      expect((refused as Error).message).toContain("store write failed");
      expect((refused as Error).message).toContain(
         "could not record that a host owns",
      );
      const row = await versions().getVersion(PKG, "1.0.0");
      expect(row.hostOwned).toBe(false);
      expect(row.manifestPath).toBeNull();
      const after = await loadedVersion("1.0.0");
      expect(env.isHostOwned(after)).toBe(false);
      expect(env.isVersionHostOwned(row)).toBe(false);
      expect(tableOf(after, id)).toBe('"summary_local"');
      // The next bind writes it.
      await versions().setManifest(
         PKG,
         "1.0.0",
         writeManifest("host2.json", id, "summary_host2"),
      );
      expect((await versions().getVersion(PKG, "1.0.0")).hostOwned).toBe(true);
      // Cleared and restarted: the host's, so live, never the run store.
      await versions().setManifest(PKG, "1.0.0", null);
      await env.closeAllConnections();
      env = await bootEnvironment();
      expect(tableOf(await loadedVersion("1.0.0"), id)).toBeUndefined();
   });
});

describe("a stored table a host's bound manifest leaves out", () => {
   /** The `/status` findings of `load-table-entry-missing` for version 1.0.0. */
   const entryMissing = () =>
      env
         .inputFindingsForStatus()
         .filter((v) => v.versionId === "1.0.0")
         .flatMap((v) => v.findings)
         .filter((f) => f.code === "load-table-entry-missing");

   it("is a /status finding naming the source and its address in host-only fields, cleared by a bind that includes it", async () => {
      const id = await publishLive("1.0.0");
      // Standalone, the run store binds what it has built: no finding.
      expect(entryMissing()).toEqual([]);

      const empty = path.join(root, "empty.json");
      fs.writeFileSync(
         empty,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );
      await versions().setManifest(PKG, "1.0.0", empty);
      const [finding, ...rest] = entryMissing();
      expect(rest).toEqual([]);
      expect(finding).toMatchObject({
         scope: "source",
         severity: "warn",
         manifestEntry: {
            sourceName: "summary",
            sourceEntityId: id,
            connectionName: "duckdb",
         },
      });
      // The caller's form names nothing but in the host-only field.
      expect(finding.detail).toBeUndefined();
      expect(finding.location).toBeUndefined();
      expect(`${finding.message} ${finding.why}`).not.toContain("summary");
      expect(`${finding.message} ${finding.why}`).not.toContain(id);
      // Read again, it is the same finding, found at the same time.
      expect(entryMissing()).toEqual([finding]);

      // A later bind whose manifest includes the entry clears it.
      const pkg = await loadedVersion("1.0.0");
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE summary_host AS SELECT 1 AS a, 42::BIGINT AS n`,
      );
      await versions().setManifest(
         PKG,
         "1.0.0",
         writeManifest("host.json", id, "summary_host"),
      );
      expect(tableOf(pkg, id)).toBe('"summary_host"');
      expect(entryMissing()).toEqual([]);
   });

   /** An empty host manifest, written to `name`. */
   function emptyManifest(name: string): string {
      const file = path.join(root, name);
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );
      return file;
   }

   it("clears when the host unbinds the manifest", async () => {
      await publishLive("1.0.0");
      await versions().setManifest(PKG, "1.0.0", emptyManifest("empty.json"));
      expect(entryMissing()).toHaveLength(1);
      await versions().setManifest(PKG, "1.0.0", null);
      expect(entryMissing()).toEqual([]);
   });

   it("keeps its first detectedAt on /status across binds", async () => {
      await publishLive("1.0.0");
      await versions().setManifest(PKG, "1.0.0", emptyManifest("empty.json"));
      const before = await loadedVersion("1.0.0");
      const [first] = entryMissing();
      await new Promise((resolve) => setTimeout(resolve, 20));
      await rebound(before);
      expect(entryMissing()).toEqual([first]);
   });

   /** The `/status` `load-table-entry-declined` findings, across versions. */
   const declinedFindings = () =>
      env
         .inputFindingsForStatus()
         .flatMap((v) => v.findings)
         .filter((f) => f.code === "load-table-entry-declined");

   it("is load-table-entry-declined for an entry the manifest's split leaves out: an unusable name, or none", async () => {
      const id = await publishLive("1.0.0");
      for (const [name, table, reason] of [
         ["unusable.json", "bad\\name", "unusable_name"],
         ["nameless.json", "", "no_table_name"],
      ] as const) {
         const file = path.join(root, name);
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: { [id]: entryFor(id, table) },
            }),
         );
         await versions().setManifest(PKG, "1.0.0", file);
         expect([reason, entryMissing()]).toEqual([reason, []]);
         const declined = declinedFindings();
         expect([reason, declined.length]).toEqual([reason, 1]);
         expect(declined[0].manifestEntry).toMatchObject({
            sourceEntityId: id,
            declineReason: reason,
         });
      }
      // A manifest with no entry for it is missing again, not declined.
      await versions().setManifest(PKG, "1.0.0", emptyManifest("empty.json"));
      expect(declinedFindings()).toEqual([]);
      expect(entryMissing()).toHaveLength(1);
   });

   it("is load-table-entry-declined, with its reason, for an entry the manifest holds and the bind declines", async () => {
      const id = await publishLive("1.0.0");
      const file = path.join(root, "other-connection.json");
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {
               [id]: {
                  ...entryFor(id, "summary_host"),
                  connectionName: "other",
               },
            },
         }),
      );
      await versions().setManifest(PKG, "1.0.0", file);
      expect(entryMissing()).toEqual([]);
      const declined = env
         .inputFindingsForStatus()
         .flatMap((v) => v.findings)
         .filter((f) => f.code === "load-table-entry-declined");
      expect(declined).toHaveLength(1);
      expect(declined[0]).toMatchObject({
         severity: "warn",
         manifestEntry: {
            sourceName: "summary",
            sourceEntityId: id,
            declineReason: "connection_mismatch",
         },
      });
      expect(`${declined[0].message} ${declined[0].why}`).not.toContain(
         "summary",
      );
   });
});
