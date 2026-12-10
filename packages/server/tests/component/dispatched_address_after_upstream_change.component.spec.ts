// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * F-60: a host dispatches a stored source at the address the build plan gave
 * it; before the run, its upstream table changes in the warehouse, so the
 * run compiles the source to another address. The run never reports the
 * table it would build under that new address: it builds nothing and fails
 * `definition_changed` under the address it was dispatched for. End to end
 * through a real Environment and MaterializationService on DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import { readUpstreamSchemas } from "../../src/service/materialization";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import type { Package } from "../../src/service/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence }
#(materialize)
source: c_mat is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
`;

describe("F-60: a source dispatched at an address its upstream has since moved", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;
   let dispatched: string;
   let run: Materialization;
   let tablesAfter: string[];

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
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "dispatched-address-")),
      );
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      db = new DuckDBConnection(":memory:");
      await db.initialize();
      await initializeSchema(db);
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
         ["env-1", ENV, envPath],
      );
      repo = createDuckDBRepository(db);
      env = await Environment.create(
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
      await warehouse.runSQL(
         "CREATE TABLE t AS SELECT cat, amt::INTEGER AS amt FROM (VALUES ('a', 1), ('b', 5)) AS x(cat, amt)",
      );
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      // The plan the host reads: the source at its address.
      const [sourceID, planned] = Object.entries(
         pkg.getBuildPlan()!.sources,
      ).find(([, s]) => s.name === "c_mat")!;
      dispatched = planned.sourceEntityId;
      // The warehouse changes under it, and the run reads the table again.
      await warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      const connection = (name: string) => pkg.getMalloyConnection(name);
      (
         pkg as unknown as {
            readUpstreamSchemas: (tables: never[], use: string) => unknown;
         }
      ).readUpstreamSchemas = (tables) =>
         readUpstreamSchemas({ tables, connection, refresh: true });
      const created = await service.createMaterialization(ENV, PKG, {
         buildInstructions: [
            {
               sourceEntityId: dispatched,
               sourceID,
               materializedTableId: "mt-c",
               physicalTableName: "c_mat_t1",
               realization: "COPY",
            },
         ],
      } as never);
      run = await settle(created.id);
      tablesAfter = (
         (await warehouse.runSQL(
            "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE 'c_mat%'",
         )) as unknown as { rows: { table_name: string }[] }
      ).rows.map((r) => r.table_name);
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("F-60: reports it under the dispatched address, refused definition_changed, never re-addressed, and builds nothing", () => {
      const manifest = run.manifest as {
         entries?: Record<
            string,
            { physicalTableName?: string; error?: string }
         >;
         failures?: Record<string, { code?: string; retryable?: boolean }>;
      } | null;
      const failures = manifest?.failures ?? {};
      expect(Object.keys(failures)).toEqual([dispatched]);
      expect(failures[dispatched]).toMatchObject({
         code: "definition_changed",
         retryable: false,
      });
      // No entry under any other address: only the dispatched one's failure mirror.
      for (const key of Object.keys(manifest?.entries ?? {})) {
         expect(key).toBe(dispatched);
         expect(manifest!.entries![key].error).toBeDefined();
      }
      expect(tablesAfter).toEqual([]);
   });
});
