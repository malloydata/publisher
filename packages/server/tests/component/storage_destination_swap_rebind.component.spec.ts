// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host re-sending the manifest a version already serves, after the
 * environment's storage destination of the same name moved to another
 * catalog, binds in full: the stored tables are read in the catalog the
 * destination names now, and one whose column there differs from the
 * contract its build recorded is not served from. A rebind that skipped
 * (the manifest location and entries are unchanged) would keep routing the
 * table's queries into a catalog nobody checked.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL, for the warehouse and both
 * DuckLake catalogs.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../src/service/environment";
import { parsePackageName, VersionRef } from "../../src/service/identity";
import type { Package } from "../../src/service/package";
import { storageBindingResolverFor } from "../../src/service/versions/materialization_scope";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "swap";
const VERSION = "1.0.0";

const MODEL = `#(materialize) storage="lake"
source: s is warehouse.table('public.t') extend {
  primary_key: id
}
`;

describe.skipIf(!url)(
   "an identical manifest re-sent after its storage destination moved",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const catalogA = `swap_lake_a_${token}`;
      const catalogB = `swap_lake_b_${token}`;
      const warehouseDb = `swap_wh_${token}`;
      let restore: () => void;
      let root: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let admin: PostgresConnection;
      let warehouse: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      let host: string;
      let physicalTableName: string;

      const lake = (catalog: string, bucket: string) =>
         ({
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { ...pg, databaseName: catalog },
               },
               storage: { bucketUrl: bucket },
            },
         }) as never;
      const loaded = (): Promise<Package> =>
         env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse(VERSION),
         });
      const libpq = (catalog: string) =>
         `host=${pg.host} port=${pg.port} user=${pg.userName} password=${pg.password} dbname=${catalog}`;

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "destination-swap-")),
         );
         const envPath = path.join(root, "env");
         fs.mkdirSync(envPath);
         const bucketA = path.join(root, "bucket-a");
         const bucketB = path.join(root, "bucket-b");
         fs.mkdirSync(bucketA);
         fs.mkdirSync(bucketB);
         const source = path.join(root, "source");
         writePackageFiles(
            source,
            { "m.malloy": MODEL },
            {
               manifest: {
                  name: PKG,
                  description: "fixture",
                  version: VERSION,
               },
            },
         );
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         for (const name of [catalogA, catalogB]) {
            await admin.runSQL(`CREATE DATABASE ${name}`);
         }
         await admin.runSQL(
            `CREATE DATABASE ${warehouseDb} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
         );
         const parsed = new URL(url!);
         pg = {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
         };
         warehouse = new PostgresConnection({
            name: "seed",
            connectionString: Object.assign(new URL(url!), {
               pathname: `/${warehouseDb}`,
            }).toString(),
         });
         await warehouse.runSQL(
            "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, label)",
         );

         db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            [ENV_ID, ENV, envPath],
         );
         repo = createDuckDBRepository(db);
         env = await Environment.create(
            ENV,
            envPath,
            [
               {
                  name: "warehouse",
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouseDb },
               } as never,
            ],
            [lake(catalogA, bucketA)],
         );
         env.bindVersions(repo, ENV_ID, {
            downloaderFor: (_packageName, location) => async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
         });
         env.setStorageBindingResolver(storageBindingResolverFor(repo, ENV_ID));
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(source, stagingPath, { recursive: true });
            },
            { sourceLocation: source, promotion: "on-publish" },
         );
         await loaded();

         // Built into catalog A, then handed to the version as a host's
         // manifest, as an orchestrated deployment binds what it built.
         const service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         const created = await service.createMaterialization(ENV, PKG, {
            versionId: VersionRef.parse(VERSION),
         } as never);
         const deadline = Date.now() + 90_000;
         let run = await repo.getMaterializationById(created.id);
         while (run?.status !== "MANIFEST_FILE_READY") {
            if (run?.status === "FAILED" || run?.status === "CANCELLED") {
               throw new Error(`the build ended ${run.status}: ${run.error}`);
            }
            if (Date.now() > deadline) throw new Error("run never settled");
            await new Promise((resolve) => setTimeout(resolve, 50));
            run = await repo.getMaterializationById(created.id);
         }
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         while (running.has(created.id)) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         const entries = (run.manifest as { entries: Record<string, never> })
            .entries;
         const stored = Object.values(entries) as {
            physicalTableName: string;
            storageDestinationName?: string;
         }[];
         expect(stored).toHaveLength(1);
         expect(stored[0].storageDestinationName).toBe("lake");
         physicalTableName = stored[0].physicalTableName;
         host = path.join(root, "host.json");
         fs.writeFileSync(
            host,
            JSON.stringify({ builtAt: new Date().toISOString(), entries }),
         );
         await env.getVersionService()!.setManifest(PKG, VERSION, host);

         // Catalog B holds a table of the same name whose `label` is a
         // number: what a destination moved to another catalog can hold.
         const copier = new MalloyDuckDBConnection(
            "copier",
            path.join(root, "copier.duckdb"),
         );
         try {
            for (const sql of [
               "INSTALL ducklake",
               "LOAD ducklake",
               "INSTALL postgres",
               "LOAD postgres",
               `ATTACH 'ducklake:postgres:${libpq(catalogA)}' AS a (READ_ONLY)`,
               `ATTACH 'ducklake:postgres:${libpq(catalogB)}' AS b (DATA_PATH '${bucketB}/')`,
               `CREATE TABLE b."${physicalTableName}" AS SELECT id, 7::BIGINT AS label FROM a."${physicalTableName}"`,
            ]) {
               await copier.runSQL(sql);
            }
         } finally {
            await copier.close();
         }
         env.setStorageDestinations([lake(catalogB, bucketB)]);
      }, 180_000);

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close().catch(() => undefined);
         await warehouse?.close().catch(() => undefined);
         for (const name of [catalogA, catalogB, warehouseDb]) {
            await admin
               ?.runSQL(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin?.close().catch(() => undefined);
         if (root) fs.rmSync(root, { recursive: true, force: true });
         restore?.();
      });

      it("binds in full, reads the table in the catalog it names now, and does not serve the retyped table", async () => {
         const pkg = await loaded();
         const reads = spyOn(pkg.materialization(), "readStorageColumns");
         await env.getVersionService()!.setManifest(PKG, VERSION, host);
         expect(reads).toHaveBeenCalledTimes(1);
         reads.mockRestore();
         const warnings = (pkg.getPackageMetadata().warnings ?? []).map(
            (w) => w.code,
         );
         expect(warnings).toContain("materialization-table-incompatible");
      });
   },
);
