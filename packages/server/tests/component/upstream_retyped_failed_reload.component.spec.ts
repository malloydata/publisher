// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An upstream column retyped under a failed reload. The reload refetches
 * the schemas and fails to compile another file, so the previous package
 * keeps serving. The author then fixes that file, and a re-derivation that
 * does not refresh (a connection edit's, a rebind's incompatibility, a
 * container replan) plans the package again from the columns this process
 * last recorded.
 *
 * Since 0.25.0 nothing reads the kept package's upstreams again after the
 * failed reload (the upstream-withdrawal re-read is gone), so the recorded
 * columns are still those the stored table was built from: `by_cat` keeps
 * its address and keeps serving its table within its bound (docs/inputs.md,
 * §5). Before, that re-read recorded the retyped column, the re-derivation
 * moved `by_cat`'s address, and it answered live.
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

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence }
#(materialize)
source: by_cat is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
`;
const OTHER = `source: other is warehouse.table('t') extend {}
`;
const BROKEN = `source: other is warehouse.table('t') extend { dimension: x is no_such_column }
`;

const CAT = (s: string) =>
   `run: ${s} -> { group_by: cat, total_text is total::string; order_by: cat }`;

type Answer =
   | { rows: unknown; kind?: string }
   | { error: string; code?: string };

describe("an upstream column retyped under a failed reload", () => {
   let restore: () => void;
   let root: string;
   let pkgPath: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   const ask = async (query: string): Promise<Answer> => {
      try {
         const result = await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
         const report = result.path as
            | { servedBy?: { kind?: string } }
            | undefined;
         return {
            rows: JSON.parse(
               JSON.stringify(result.compactResult, (_k, v) =>
                  typeof v === "bigint" ? `${v}` : (v as unknown),
               ),
            ),
            kind: report?.servedBy?.kind,
         };
      } catch (e) {
         return {
            error: (e as Error).message,
            ...((e as { finding?: { code?: string } }).finding?.code
               ? { code: (e as { finding: { code: string } }).finding.code }
               : {}),
         };
      }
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
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   };

   const byCatAddress = () =>
      Object.values(pkg.getBuildPlan().sources).find((s) => s.name === "by_cat")
         ?.sourceEntityId;

   let firstRun: Materialization;
   let reloadError = "";
   let before: Answer;
   let addressBefore: string | undefined;

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "upstream-retyped-")),
      );
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      pkgPath = path.join(envPath, PKG);
      writePackageFiles(
         pkgPath,
         { "m.malloy": MODEL, "other.malloy": OTHER },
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
         "CREATE TABLE t AS SELECT cat, amt::INTEGER AS amt FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) AS x(cat, amt)",
      );
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      firstRun = await build();
      before = await ask(CAT("by_cat"));
      addressBefore = byCatAddress();

      await warehouse.runSQL("ALTER TABLE t ALTER COLUMN amt TYPE DOUBLE");
      fs.writeFileSync(path.join(pkgPath, "other.malloy"), BROKEN);
      try {
         await env.getPackage(parsePackageName(PKG), true, {
            refreshSchemas: true,
         });
      } catch (e) {
         reloadError = (e as Error).message;
      }
      // The previous copy keeps serving.
      pkg = await env.getPackage(parsePackageName(PKG), false);
      fs.writeFileSync(path.join(pkgPath, "other.malloy"), OTHER);
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("built by_cat and served it before the retype, then failed the reload", () => {
      expect(firstRun.status).toBe("MANIFEST_FILE_READY");
      expect(before).toMatchObject({ kind: "materialized" });
      expect(addressBefore).toBeString();
      expect(reloadError).toContain("no_such_column");
   });

   it("keeps by_cat's address and table across a re-derivation that does not refresh", async () => {
      pkg.markBuildPlanStale();
      await pkg.refreshBuildPlan();
      expect(byCatAddress()).toBe(addressBefore);
      const answer = await ask(CAT("by_cat"));
      expect(answer).toMatchObject({ kind: "materialized" });
      expect(answer).toEqual(before);
   });
});
