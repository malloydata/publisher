// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version that serves, rebound from the store while its database is busy,
 * through `Environment.rebindVersionFromStore` as a `scope: package` run's
 * rebind reaches it. The rebind's reload finds the database busy: the version
 * keeps serving, reported stale, and is not taken out of service (a busy
 * reload used to throw a 503, which the rebind retried and then evicted the
 * version on, so the next read loaded it again against the same busy
 * database).
 *
 * And a load the busy database stops is counted under its own status on
 * `malloy_package_load_duration`, `database_busy`, not as a pool outage.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DatabaseBusyError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { parsePackageName, VersionRef } from "../../src/service/identity";
import { QueryPrivileges } from "../../src/service/model_query_request";
import type { Package } from "../../src/service/package";
import type {
   ManifestEntry,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { resetInstrumentsForTesting } from "../../src/telemetry";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { withNativeSchema } from "../../src/test_helpers/host_manifest";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../src/test_helpers/metrics_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "pkg";
const BUSY = "canceling statement due to statement timeout";

// `base` reads a table, so every compile of the model asks the database for
// its schema; `summary` is persisted, so a store entry binds it and a rebind
// reloads the models.
const MODEL = `##! experimental.persistence
source: base is duckdb.table('t.csv')

#@ persist name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

describe("a rebind that finds its database busy", () => {
   let restoreSettings: () => void;
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let localStore: Record<string, ManifestEntry> = {};
   let harness: MetricsHarness;

   /** Every schema read of a connection like `conn` answers busy while on. */
   let busy = false;
   let restoreFetch: (() => void) | undefined;
   const answerBusyLike = (conn: object) => {
      const proto = Object.getPrototypeOf(conn) as {
         fetchSchemaForTables: (
            tables: Record<string, string>,
            options: unknown,
         ) => Promise<unknown>;
      };
      const own = Object.getOwnPropertyDescriptor(
         proto,
         "fetchSchemaForTables",
      );
      const read = proto.fetchSchemaForTables;
      proto.fetchSchemaForTables = async function (
         this: { schemaCache?: object },
         tables,
         options,
      ) {
         if (!busy) return read.call(this, tables, options);
         // Read every time, never from a schema cache.
         this.schemaCache = {};
         return {
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, BUSY]),
            ),
         };
      };
      restoreFetch = () => {
         if (own) Object.defineProperty(proto, "fetchSchemaForTables", own);
         else
            delete (proto as { fetchSchemaForTables?: unknown })
               .fetchSchemaForTables;
      };
   };

   const versions = () => env.getVersionService()!;

   const publish = (version: string) => {
      const location = path.join(root, "sources", version);
      writePackageFiles(
         location,
         { "m.malloy": MODEL, "t.csv": "a\n1\n2\n" },
         { manifest: { name: PKG, version } },
      );
      return versions().publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         { sourceLocation: location, promotion: "on-publish" },
      );
   };

   const loadedVersion = (versionId: string): Promise<Package> =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse(versionId),
      });

   /** `summary`'s total `n`: 2 live, else the `n` of the table it is bound to. */
   const total = async (pkg: Package): Promise<number> => {
      const res = await pkg
         .getModel("m.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query: "run: summary -> { aggregate: t is n.sum() }" },
            QueryPrivileges.of({ bypassFilters: true }),
         );
      return Number((res.compactResult as unknown as { t: number }[])[0].t);
   };

   const entryFor = (id: string, physicalTableName: string): ManifestEntry =>
      withNativeSchema(
         {
            sourceEntityId: id,
            sourceName: "summary",
            physicalTableName,
            connectionName: "duckdb",
         },
         [
            { name: "a", type: "BIGINT" },
            { name: "n", type: "BIGINT" },
         ],
      ) as ManifestEntry;

   beforeAll(async () => {
      restoreSettings = installSettings({
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
      }).restore;
      await freshLoadPool();
      harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "busy-rebind-")),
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
         ensurePackageRecord: async (packageName, description) => {
            if (await repo.getPackageByName(ENV_ID, packageName)) return false;
            await repo.createPackage({
               environmentId: ENV_ID,
               name: packageName,
               description,
               manifestPath: "",
            });
            return true;
         },
         removePackageRecord: async (packageName) => {
            const row = await repo.getPackageByName(ENV_ID, packageName);
            if (row) await repo.deletePackage(row.id);
         },
      });
      env.setStorageBindingResolver(async () => localStore);
   }, 120_000);

   afterAll(async () => {
      busy = false;
      restoreFetch?.();
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close().catch(() => undefined);
      if (root) fs.rmSync(root, { recursive: true, force: true });
      await harness?.shutdown();
      resetInstrumentsForTesting();
      restoreSettings?.();
      await freshLoadPool();
   });

   it("keeps serving the version, reported stale, and does not take it out of service", async () => {
      await publish("1.0.0");
      const pkg = await loadedVersion("1.0.0");
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId;
      expect(id).toBeString();
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_v1 AS SELECT 1::BIGINT AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_v2 AS SELECT 1::BIGINT AS a, 7::BIGINT AS n",
      );
      localStore = { [id!]: entryFor(id!, "summary_v1") };
      expect(
         await env.rebindVersionFromStore(PKG, "1.0.0", async () => localStore),
      ).toBe(false);
      expect(await total(pkg)).toBe(42);

      answerBusyLike(duckdb);
      busy = true;
      localStore = { [id!]: entryFor(id!, "summary_v2") };
      const failed = await env.rebindVersionFromStore(
         PKG,
         "1.0.0",
         async () => localStore,
      );
      busy = false;

      expect(failed).toBe(false);
      // Still the version in service, not one loaded again after an eviction.
      expect(await loadedVersion("1.0.0")).toBe(pkg);
      expect(pkg.getKeptModelStaleness()?.message).toContain("m.malloy");
      expect(await total(pkg)).toBeGreaterThan(0);
   }, 120_000);

   it("counts a load the busy database stops as status database_busy", async () => {
      busy = true;
      const error = await publish("1.0.1").then(
         () => undefined,
         (err: unknown) => err,
      );
      busy = false;
      expect(error).toBeInstanceOf(DatabaseBusyError);
      const busyLoads = await harness.collectHistogram(
         "malloy_package_load_duration",
         { status: "database_busy" },
      );
      expect(busyLoads.count).toBe(1);
      const poolOutages = await harness.collectHistogram(
         "malloy_package_load_duration",
         { status: "pool_unavailable" },
      );
      expect(poolOutages.count).toBe(0);
   }, 120_000);
});
