// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * G2 (campaign P9-01): an upstream column dropped, so the explicit reload
 * that refetches it fails to compile and the previous model keeps serving.
 * Since 0.25.0 (docs/inputs.md, §5; inputs PR 2b, I8) a stored table keeps
 * serving within its freshness bound when its upstream changes: `by_cat`,
 * whose build reads the dropped `amt` and declares no window (so no bound),
 * keeps answering from its table; past its bound, a table under
 * `freshness.fallback="live"` answers as live does (the warehouse's error),
 * and one under `"refuse"` is refused, `409 SOURCE_REFUSED` with
 * `load-table-expired`. `by_n`, a count that names no dropped column, keeps
 * serving, equal to live as text; the package's stale status is the failed
 * reload's compile error alone.
 *
 * The R-13 note follows for the shared harness:
 * R-13: a column retyped upstream of a persisted source, whose SQL does not
 * change, re-addresses the source on the next explicit reload, so the next
 * run rebuilds its table instead of carrying the one built from the old
 * column; until then the query answers live. Two retypes: INTEGER to DOUBLE
 * with the values moved (the dev repro: INT64 to FLOAT64, +0.5), and
 * DECIMAL(10,2) to DECIMAL(12,4), which Malloy's own types (both `number`)
 * do not tell apart. A reload over an unchanged table keeps every address.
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
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental { persistence }
#(materialize)
source: by_cat is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum() }
#(materialize)
source: by_n is warehouse.table('t') -> { group_by: cat; aggregate: n is count() }

// Its own SQL too (a max beside the sum): sources that build the same SQL
// share one table, and one table has one freshness.
#(materialize) freshness.window="1s" freshness.fallback="live"
source: by_cat_w_live is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum(), top is amt.max() }
// Its own SQL, so its own table: a table two sources share refuses only
// when every one of them does.
#(materialize) freshness.window="1s" freshness.fallback="refuse"
source: by_cat_w_refuse is warehouse.table('t') -> { group_by: cat; aggregate: total is amt.sum(), rows is count() }

#@ -persist
source: by_cat__live is by_cat extend {}
#@ -persist
source: by_n__live is by_n extend {}
`;

const CAT = (s: string) =>
   `run: ${s} -> { group_by: cat, total_text is total::string; order_by: cat }`;
const N = (s: string) =>
   `run: ${s} -> { group_by: cat, n_text is n::string; order_by: cat }`;

type Answer =
   | { rows: unknown; kind?: string }
   | { error: string; code?: string };

describe("G2: an upstream column dropped under a failed reload", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let service: MaterializationService;
   let pkg: Package;

   const ask = async (query: string): Promise<Answer> => {
      try {
         const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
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

   let firstRun: Materialization;
   let reloadError = "";
   const before: Record<string, Answer> = {};
   const after: Record<string, Answer> = {};

   beforeAll(async () => {
      restore = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "upstream-dropped-")),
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
         "CREATE TABLE t AS SELECT cat, amt::INTEGER AS amt FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) AS x(cat, amt)",
      );
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      firstRun = await build();
      before.by_cat = await ask(CAT("by_cat"));
      before.by_n = await ask(N("by_n"));

      await warehouse.runSQL("ALTER TABLE t DROP COLUMN amt");
      try {
         await env.getPackage(parsePackageName(PKG), true, {
            refreshSchemas: true,
         });
      } catch (e) {
         reloadError = (e as Error).message;
      }
      // The previous copy keeps serving.
      pkg = await env.getPackage(parsePackageName(PKG), false);
      after.by_cat = await ask(CAT("by_cat"));
      after.by_cat__live = await ask(CAT("by_cat__live"));
      after.by_n = await ask(N("by_n"));
      after.by_n__live = await ask(N("by_n__live"));
      // Past the windowed tables' bound: twice their 1s window.
      await new Promise((resolve) => setTimeout(resolve, 2_500));
      after.by_cat_w_live = await ask(CAT("by_cat_w_live"));
      after.by_cat_w_refuse = await ask(CAT("by_cat_w_refuse"));
   }, 300_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore();
      await freshLoadPool();
   });

   it("built both tables and served both before the drop", () => {
      expect(firstRun.status).toBe("MANIFEST_FILE_READY");
      expect(before.by_cat).toMatchObject({ kind: "materialized" });
      expect(before.by_n).toMatchObject({ kind: "materialized" });
   });

   it("failed the reload, which keeps the previous model serving", () => {
      expect(reloadError).toContain("amt");
   });

   it("keeps answering by_cat from its table within its bound, though its upstream column is gone", () => {
      expect("error" in after.by_cat__live).toBe(true);
      expect(after.by_cat).toEqual(before.by_cat);
      expect(after.by_cat).toMatchObject({ kind: "materialized" });
   });

   it("past its bound, answers a live-fallback table as live does: the warehouse's error", () => {
      expect("error" in after.by_cat_w_live).toBe(true);
      expect(after.by_cat_w_live).not.toHaveProperty("code");
   });

   it("past its bound, refuses a refuse-fallback table with load-table-expired, never live", () => {
      expect(after.by_cat_w_refuse).toMatchObject({
         code: "load-table-expired",
      });
   });

   it("keeps serving by_n, whose build names no dropped column, equal to live as text", () => {
      expect(after.by_n).toMatchObject({ kind: "materialized" });
      expect(after.by_n__live).toMatchObject({ kind: "live" });
      expect("rows" in after.by_n && after.by_n.rows).toEqual(
         "rows" in after.by_n__live && after.by_n__live.rows,
      );
      expect("rows" in after.by_n && after.by_n.rows).toEqual([
         { cat: "a", n_text: "2" },
         { cat: "b", n_text: "1" },
      ]);
   });

   it("reports the package stale with the reload's compile error alone", () => {
      const stale = env.getStaleCompileErrors().get(PKG);
      expect(stale?.message).toBeString();
      expect(stale?.message).not.toContain("Upstream table");
      expect(stale?.message).not.toContain("answer live");
   });
});
