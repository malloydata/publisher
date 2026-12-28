// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The form the `free_parameter` refusal advises: a parameterized source is
 * not stored, but a query source over a bound invocation of it is, under
 * `#(materialize)` or `#(materialize)`. Each is built, and serves the rows live
 * gives.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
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
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";
const MODEL = `##! experimental { persistence parameters }
source: raw is warehouse.table('main.fp_raw')
source: s(x::number) is raw extend { where: amt > x }

#(materialize) name="fp_m"
source: s_mat is s(x is 1) -> { select: * }

#(materialize) name="fp_p"
source: s_per is s(x is 1) -> { select: * }
`;

describe("free_parameter's advice: a query source over a bound invocation", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   const ask = async (query: string) => {
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: JSON.parse(JSON.stringify(result.compactResult)) as unknown,
         kind: (result.path as { servedBy?: { kind?: string } } | undefined)
            ?.servedBy?.kind,
      };
   };
   const build = async (): Promise<Materialization> => {
      const created = await service.createMaterialization(ENV, PKG, {});
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 120_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (m && ["MANIFEST_FILE_READY", "FAILED"].includes(m.status)) {
            while (running.has(created.id)) {
               await new Promise((r) => setTimeout(r, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((r) => setTimeout(r, 20));
      }
   };

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "fp-")));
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
         `CREATE TABLE main.fp_raw AS SELECT * FROM (VALUES ('a', 0), ('b', 2), ('c', 6)) AS t(cat, amt)`,
      );
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }, 300_000);
   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("plans both, builds both, and serves each from its table with live's rows", async () => {
      const planned = Object.values(pkg.getBuildPlan()?.sources ?? {})
         .map((s) => s.name)
         .sort();
      expect(planned).toEqual(["s_mat", "s_per"]);
      const queries = [
         "run: s_mat -> { group_by: cat; order_by: cat }",
         "run: s_per -> { group_by: cat; order_by: cat }",
      ];
      const live = [];
      for (const q of queries) live.push((await ask(q)).rows);
      const built = await build();
      expect(built.status).toBe("MANIFEST_FILE_READY");
      const names = Object.values(
         (
            built.manifest as {
               entries?: Record<string, { sourceName?: string }>;
            }
         )?.entries ?? {},
      )
         .map((e) => e.sourceName)
         .sort();
      expect(names).toEqual(["s_mat", "s_per"]);
      await bindTables(
         pkg,
         pkg.materialization().boundTables().boundDatabaseEntries() ?? {},
      );
      for (const [i, q] of queries.entries()) {
         const after = await ask(q);
         expect(after.rows).toEqual(live[i]);
         expect(after.kind).toBe("materialized");
      }
   }, 300_000);
});
