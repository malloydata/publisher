// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host's rebind of the manifest a version already serves, with nothing
 * moved since, reads no table and commits nothing, and answers as a full
 * bind would (`Environment.bindManifest`). What "the same manifest" is
 * ({@link manifestBindKey}): its location, the version, and every entry it
 * holds; a difference in any binds in full. When the bound state may skip
 * is `materialization/manifest_rebind_unchanged.spec.ts`.
 *
 * Driven on a real version in a real Environment, over a DuckDB registry, as
 * `PUT …/versions/{version}/manifest` reaches it (`VersionService.setManifest`).
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type {
   ManifestEntry,
   ResourceRepository,
} from "../storage/DatabaseInterface";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../storage/duckdb/schema";
import { withNativeSchema } from "../test_helpers/host_manifest";
import { writePackageFiles } from "../test_helpers/temp_package";
import { Environment, manifestBindKey } from "./environment";
import { parsePackageName, VersionRef } from "./identity";
import type { Package } from "./package";

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#@ persist name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const SUMMARY_TYPES = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

describe("manifestBindKey", () => {
   const entry = { physicalTableName: "t", dataAsOf: "2026-12-01T00:00:00Z" };
   const key = (
      over: {
         location?: string;
         versionId?: string | undefined;
         database?: Record<string, unknown>;
         storage?: Record<string, unknown>;
      } = {},
   ) =>
      manifestBindKey(
         over.location ?? "gs://b/m.json",
         "versionId" in over ? over.versionId : "1.0.0",
         over.database ?? { a: entry },
         over.storage ?? { s: { ...entry, x: 1 } },
      );

   it("is the same for the same location, version and entries, whatever their key order", () => {
      expect(key()).toBe(key());
      expect(
         key({
            database: {
               a: { dataAsOf: entry.dataAsOf, physicalTableName: "t" },
            },
         }),
      ).toBe(key());
   });

   it("differs by location", () => {
      expect(key({ location: "gs://b/other.json" })).not.toBe(key());
   });

   it("differs by version, and an unversioned package is a version of its own", () => {
      expect(key({ versionId: "1.0.1" })).not.toBe(key());
      expect(key({ versionId: undefined })).not.toBe(key());
   });

   it("differs by any field of any entry, on either tier", () => {
      expect(
         key({ database: { a: { ...entry, dataAsOf: "later" } } }),
      ).not.toBe(key());
      expect(key({ storage: { s: { ...entry, x: 2 } } })).not.toBe(key());
   });

   it("differs by the configuration of a storage destination the entries name", () => {
      const lake = (catalog: string) => ({
         lake: { name: "lake", type: "ducklake", catalog },
      });
      const withLake = (catalog: string) =>
         manifestBindKey(
            "gs://b/m.json",
            "1.0.0",
            { a: entry },
            { s: { ...entry, storageDestinationName: "lake" } },
            lake(catalog),
         );
      expect(withLake("a")).toBe(withLake("a"));
      expect(withLake("b")).not.toBe(withLake("a"));
      expect(
         manifestBindKey(
            "gs://b/m.json",
            "1.0.0",
            { a: entry },
            { s: { ...entry, storageDestinationName: "lake" } },
            { lake: null },
         ),
      ).not.toBe(withLake("a"));
   });

   it("differs by an entry added, removed, or moved to the other tier", () => {
      expect(key({ database: { a: entry, b: entry } })).not.toBe(key());
      expect(key({ database: {} })).not.toBe(key());
      expect(
         key({ database: {}, storage: { s: { ...entry, x: 1 }, a: entry } }),
      ).not.toBe(key());
   });
});

describe("a host's rebind of the manifest a version serves", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;

   beforeEach(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "manifest-rebind-unchanged-")),
      );
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      db = new DuckDBConnection(":memory:");
      await db.initialize();
      await initializeSchema(db);
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
         [ENV_ID, ENV, envPath],
      );
      repo = createDuckDBRepository(db);
      env = await Environment.create(ENV, envPath, []);
      env.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
      });
      env.setStorageBindingResolver(async () => ({}));
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await db.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   const versions = () => env.getVersionService()!;
   const loaded = (): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });

   /** Publish 1.0.0 live, with `summary_host` in its DuckDB; `summary`'s entity id. */
   async function publish(): Promise<string> {
      const dir = path.join(root, "sources", "1.0.0");
      writePackageFiles(
         dir,
         { "m.malloy": MODEL },
         { manifest: { name: PKG, version: "1.0.0" } },
      );
      await versions().publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(dir, stagingPath, { recursive: true });
         },
         { sourceLocation: dir, promotion: "on-publish" },
      );
      const pkg = await loaded();
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_host AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      return Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!
         .sourceEntityId!;
   }

   /** A host manifest binding `summary` to `summary_host`, written to `name`. */
   function writeManifest(name: string, id: string, dataAsOf: string): string {
      const file = path.join(root, name);
      fs.writeFileSync(
         file,
         JSON.stringify({
            builtAt: "2026-12-01T00:00:00.000Z",
            strict: false,
            entries: {
               [id]: withNativeSchema(
                  {
                     sourceEntityId: id,
                     sourceName: "summary",
                     physicalTableName: "summary_host",
                     connectionName: "duckdb",
                     dataAsOf,
                  },
                  SUMMARY_TYPES,
               ) as ManifestEntry,
            },
         }),
      );
      return file;
   }

   /**
    * Bind `location`, then count each later rebind's table reads, commits
    * and full binds (each records its manifest; a skipped rebind records
    * none). A rebind of unchanged database entries already read and
    * committed nothing (`Package.reloadAllModels`); a `storage=` entry's
    * reads are what a skip saves (environment.ts).
    */
   async function boundTo(location: string) {
      await versions().setManifest(PKG, "1.0.0", location);
      const pkg = await loaded();
      expect(pkg.materialization().bindingState()).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestUri: location,
      });
      expect(pkg.materialization().hasUnreadDatabaseTables()).toBe(false);
      const mz = pkg.materialization();
      const reads = spyOn(mz, "readDatabaseColumns");
      const storageReads = spyOn(mz, "readStorageColumns");
      const commits = spyOn(mz, "bindCompiled");
      const fullBinds = spyOn(mz, "recordManifestBound");
      return { pkg, reads, storageReads, commits, fullBinds };
   }

   it("reads and commits nothing, and answers as the bind before it", async () => {
      const id = await publish();
      const host = writeManifest("host.json", id, "2026-12-01T00:00:00Z");
      const { pkg, reads, storageReads, commits, fullBinds } =
         await boundTo(host);
      const before = JSON.stringify(await env.describePackage(pkg));

      const again = await versions().setManifest(PKG, "1.0.0", host);

      expect(again).toBe(pkg);
      expect(fullBinds).toHaveBeenCalledTimes(0);
      expect(reads).toHaveBeenCalledTimes(0);
      expect(storageReads).toHaveBeenCalledTimes(0);
      expect(commits).toHaveBeenCalledTimes(0);
      expect(JSON.stringify(await env.describePackage(again))).toBe(before);
      expect(pkg.materialization().bindingState()).toMatchObject({
         manifestBindingStatus: "bound",
         boundManifestUri: host,
      });
   });

   it("binds in full when the manifest at the same location holds other entries", async () => {
      const id = await publish();
      const host = writeManifest("host.json", id, "2026-12-01T00:00:00Z");
      const { reads, commits, fullBinds } = await boundTo(host);
      writeManifest("host.json", id, "2026-12-01T01:00:00Z");

      await versions().setManifest(PKG, "1.0.0", host);

      expect(fullBinds).toHaveBeenCalledTimes(1);
      expect(reads).toHaveBeenCalledTimes(1);
      expect(commits).toHaveBeenCalledTimes(1);
   });

   it("binds in full when the same entries are at another location", async () => {
      const id = await publish();
      const host = writeManifest("host.json", id, "2026-12-01T00:00:00Z");
      const { pkg, fullBinds } = await boundTo(host);
      const other = writeManifest("other.json", id, "2026-12-01T00:00:00Z");

      await versions().setManifest(PKG, "1.0.0", other);

      expect(fullBinds).toHaveBeenCalledTimes(1);
      expect(pkg.materialization().bindingState().boundManifestUri).toBe(other);
   });

   it("binds in full, reading the upstream again, while a source is kept serving over an unread upstream", async () => {
      const id = await publish();
      const host = writeManifest("host.json", id, "2026-12-01T00:00:00Z");
      const { pkg, fullBinds } = await boundTo(host);
      // As a refresh that could not read `summary`'s upstream leaves it
      // (`Package.withdrawChangedUpstreams`, keepUnread).
      const internals = pkg as unknown as {
         setKeptUnread(
            names: Map<string, string>,
            hold: boolean,
            lastError: string | undefined,
         ): void;
      };
      internals.setKeptUnread(new Map([[id, "summary"]]), false, "busy");
      expect(pkg.keptUnreadSources()).toEqual(["summary"]);
      const rereads = spyOn(pkg, "rereadWithdrawnUpstreams");
      try {
         await versions().setManifest(PKG, "1.0.0", host);
         expect(fullBinds).toHaveBeenCalledTimes(1);
         expect(rereads).toHaveBeenCalled();
      } finally {
         internals.setKeptUnread(new Map(), false, undefined);
      }
   });

   it("binds in full when the bound state moved since, then skips again", async () => {
      const id = await publish();
      const host = writeManifest("host.json", id, "2026-12-01T00:00:00Z");
      const { pkg, fullBinds } = await boundTo(host);
      pkg.materialization().forgetKeyUniqueness([id]);

      await versions().setManifest(PKG, "1.0.0", host);
      expect(fullBinds).toHaveBeenCalledTimes(1);

      await versions().setManifest(PKG, "1.0.0", host);
      expect(fullBinds).toHaveBeenCalledTimes(1);
   });
});
