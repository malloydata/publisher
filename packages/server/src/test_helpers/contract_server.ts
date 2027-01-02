// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One published version over a `warehouse` DuckDB the spec can change under
 * it: a real environment with its store, so the version keeps the contract its
 * publish captured, loads again from it, and builds its stored tables.
 */

import { unloadVersion } from "./unload_version";
import type { DuckDBConnection as WarehouseConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import type { components } from "../api";
import { parsePackageName, VersionRef } from "../service/core/identity";
import { Environment } from "../service/environment/environment";
import type { VersionContract } from "../service/inputs/contract";
import { runStoreBindingResolverFor } from "../service/materialization";
import type { MaterializationService } from "../service/materialization/run/materialization_service";
import type { Package } from "../service/package/package";
import type {
   ResourceRepository,
   VersionBindingStore,
   VersionContractStore,
} from "../storage/DatabaseInterface";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "./conformance/package_runner";
import { inputChecksSettled } from "./input_checks";
import { serviceOverEnvironment } from "./materialization_service_harness";
import { pollUntil } from "./poll";
import { installSettings } from "./settings_env";
import { writePackageFiles } from "./temp_package";
import { disposeTempStorage, openTempStorage } from "./temp_storage";

/** The tables, as statements a DuckDB connection runs. */
export const CONTRACT_TABLES: Record<string, string> = {
   orders: `CREATE OR REPLACE TABLE orders AS SELECT * FROM (VALUES
      (1, 'o1', 'east', 10, 1.5, DATE '2024-01-01', 1, ['a', 'b'], {'city': 'X', 'zip': '1'}, 's1', 'n1'),
      (2, 'o1', 'west', 20, 2.5, DATE '2024-01-02', 2, ['b'], {'city': 'Y', 'zip': '2'}, 's2', 'n2'),
      (3, 'o2', 'east', 30, 3.5, DATE '2024-02-01', 1, ['c'], {'city': 'X', 'zip': '3'}, 's3', 'n3'))
      AS t(id, org_id, region, amount, cost, ordered_on, customer_id, tags, addr, ssn, note)`,
   customers: `CREATE OR REPLACE TABLE customers AS SELECT * FROM (VALUES
      (1, 'ann', 'o1', 'north', 'p1', 'x1'),
      (2, 'bob', 'o2', 'south', 'p2', 'x2'))
      AS t(id, name, org_id, region, phone, secret)`,
};

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const VERSION = "1.0.0";

export interface ContractServer {
   readonly environment: Environment;
   /** The rows of its versions and their contracts. */
   readonly store: VersionContractStore;
   /** The connection to that store. */
   readonly db: DuckDBConnection;
   /** The connection the package's tables are read on. */
   readonly warehouse: WarehouseConnection;
   /** The tables as they are seeded, whatever a test did to them. */
   seed(): Promise<void>;
   /** Drop the schemas the connection keeps, so the next request reads the table. */
   forgetSchemas(): void;
   /** Publish `files` as the one version, or as `version`, and wait for its first check. */
   publish(
      files: Record<string, string>,
      as?: {
         version?: string;
         scope?: "version" | "package";
         schedule?: string;
      },
   ): Promise<Package>;
   /** The version's copy, loaded when none is. */
   loaded(): Promise<Package>;
   /** Unload the version's copy and load it again, from the contract it keeps. */
   reload(): Promise<Package>;
   contract(): Promise<VersionContract>;
   compile(
      model: string,
      source: string | undefined,
      scope?: "append" | "file" | "package",
      givens?: Parameters<Environment["compileSource"]>[4],
   ): ReturnType<Environment["compileSource"]>;
   /**
    * Build every stored table again, of the version, or of `packageName`, which has
    * none: what the run built and what failed.
    */
   build(
      packageName?: string,
      /** What the run is asked for, beside that or in its place. */
      asked?: object,
   ): Promise<{ status: string; built: string[]; failures: string[] }>;
   close(): Promise<void>;
}

export async function contractServer(
   /** Beside `warehouse`. */
   connections: readonly components["schemas"]["Connection"][] = [],
): Promise<ContractServer> {
   const { restore } = installSettings({
      env: {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         // The load worker keeps schemas across loads: a compile's request
         // that it answers would never reach the connection a spec watches.
         PUBLISHER_PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
      },
   });
   await freshLoadPool();
   const {
      root,
      envPath,
      db,
      repo,
   }: {
      root: string;
      envPath: string;
      db: DuckDBConnection;
      repo: ResourceRepository;
   } = await openTempStorage("contract-server-", { id: ENV_ID, name: ENV });
   const env = await Environment.create(ENV, envPath, [
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: { setupSQL: "SELECT 1" },
      } as never,
      ...connections,
   ]);
   // As the server does: a loaded version binds the tables its last build made.
   env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_name, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: repo as VersionContractStore,
      bindings: repo as VersionBindingStore,
   });
   const warehouse = (await env.getMalloyConnection(
      "warehouse",
   )) as unknown as WarehouseConnection;
   const service: MaterializationService = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const versionId = VersionRef.parse(VERSION);

   const server: ContractServer = {
      environment: env,
      store: repo as VersionContractStore,
      db,
      warehouse,
      async seed() {
         for (const sql of Object.values(CONTRACT_TABLES)) {
            await warehouse.runSQL(sql);
         }
         server.forgetSchemas();
      },
      forgetSchemas() {
         (warehouse as unknown as { schemaCache: object }).schemaCache = {};
      },
      async publish(files, { version = VERSION, ...materialization } = {}) {
         const dir = path.join(root, "source");
         writePackageFiles(dir, files, {
            manifest: {
               name: PKG,
               version,
               ...(Object.keys(materialization).length > 0 && {
                  materialization,
               }),
            },
         });
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(dir, stagingPath, { recursive: true });
            },
            { sourceLocation: dir, promotion: "on-publish" },
         );
         return server.loaded();
      },
      async loaded() {
         const pkg = await env.getPackage(parsePackageName(PKG), false, {
            versionId,
         });
         await inputChecksSettled(env, PKG, VERSION);
         return pkg;
      },
      async reload() {
         const before = await server.loaded();
         unloadVersion(env, PKG, VERSION);
         const after = await server.loaded();
         if (after === before) throw new Error("The version was not unloaded.");
         return after;
      },
      async contract() {
         const row = await (repo as VersionContractStore).getVersionContract(
            ENV_ID,
            PKG,
            VERSION,
         );
         return JSON.parse(row!.contract!) as VersionContract;
      },
      compile: (model, source, scope = "append", givens) =>
         env.compileSource(
            PKG,
            model,
            source,
            scope !== "package",
            givens,
            scope,
            versionId,
         ),
      async build(packageName, asked) {
         const { id } = await service.createMaterialization(
            ENV,
            packageName ?? PKG,
            {
               ...(packageName === undefined && { versionId }),
               forceRefresh: true,
               ...asked,
            } as never,
         );
         let run: Awaited<ReturnType<typeof repo.getMaterializationById>> =
            null;
         await pollUntil(async () => {
            run = await repo.getMaterializationById(id);
            return ["MANIFEST_FILE_READY", "FAILED"].includes(
               run?.status ?? "",
            );
         }, 60_000);
         const settled = run as unknown as {
            status: string;
            manifest: {
               entries?: Record<string, { sourceName: string }>;
               failures?: Record<string, unknown>;
            } | null;
         };
         return {
            status: settled.status,
            built: Object.entries(settled.manifest?.entries ?? {})
               .map(([address, entry]) => `${entry.sourceName} ${address}`)
               .sort(),
            failures: Object.values(settled.manifest?.failures ?? {}).map(
               (failure) => JSON.stringify(failure),
            ),
         };
      },
      async close() {
         await env.closeAllConnections().catch(() => undefined);
         await disposeTempStorage({ db, root });
         restore();
         await freshLoadPool();
      },
   };
   await server.seed();
   return server;
}
