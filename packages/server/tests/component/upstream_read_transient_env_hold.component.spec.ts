// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A failed reload (refetching the schemas) and a failed publish keep the
 * previous package serving. A stored table whose upstream they could not
 * read for a TRANSIENT reason (here, the database out of sessions) keeps
 * serving too (`upstream_unread`): withdrawing it would send its queries to
 * a database that just failed a read, and keep them there after it
 * recovered. A permanent read failure still withdraws, as
 * upstream_read_failed_env_hold.component.spec.ts pins. The read is retried:
 *
 * - the failure says which tables could not be read, and that their
 *   sources keep serving, and `/status` reports the package with
 *   `transient: true`, the sources and the last error, in one entry;
 * - a manifest rebind and a plan refresh (a connection edit's) with the
 *   read still failing keep `side` serving its stored table;
 * - once the read succeeds and finds `up_side` unchanged, `side` is no
 *   longer reported unread, and serves on.
 *
 * A read that finds the upstream changed stops serving it: that, and the
 * background re-read, are covered over a real Postgres in
 * transient_connection_errors.component.spec.ts.
 *
 * DuckDB, in process: the read's failure is injected on the warehouse
 * connection's `DESCRIBE` of `up_side` alone. The reload is failed by a
 * broken file, the publish by its validator.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ModelCompilationError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/access_record";
import { Environment } from "../../src/service/environment";
import { packageLoadProblems } from "../../src/service/environment_store";
import { parsePackageName } from "../../src/service/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/model_query_request";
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
#(materialize) name="n07h_s"
source: side is warehouse.table('up_side') -> {
  group_by: cat
  aggregate: n is count()
}

source: side_live is warehouse.table('up_side') -> {
  group_by: cat
  aggregate: n is count()
}
`;

const Q = (s: string) =>
   `run: ${s} -> { group_by: cat, n_text is n::string; order_by: cat }`;

type Answer = { rows: unknown; kind?: string } | { error: string };

for (const failure of ["reload", "publish"] as const) {
   describe(`a failed ${failure} keeps serving the stored tables of an upstream a transient error left unread`, () => {
      let restore: () => void;
      let root: string;
      let envPath: string;
      let env: Environment;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let service: MaterializationService;
      let pkg: Package;
      const fault = { on: false };
      let failedWith = "";
      let failedError: unknown;
      let served: Package;

      const ask = async (query: string): Promise<Answer> => {
         try {
            const result = await pkg
               .getModel("m.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  { query } as never,
                  QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
               );
            return {
               rows: result.compactResult,
               kind: result.path?.servedBy?.kind,
            };
         } catch (e) {
            return { error: (e as Error).message };
         }
      };

      const verdictOf = (name: string) =>
         pkg
            .materialization()
            .serveVerdicts()
            .find((v) => "sourceName" in v && v.sourceName === name);

      /** `side` answers from its last build, which live no longer matches. */
      const expectSideStored = async () => {
         expect(verdictOf("side")).toMatchObject({ verdict: "serves" });
         expect(await ask(Q("side"))).toEqual({
            kind: "materialized",
            rows: [
               { cat: "e", n_text: "1" },
               { cat: "f", n_text: "1" },
            ],
         });
         expect(await ask(Q("side_live"))).toMatchObject({
            rows: [
               { cat: "e", n_text: "2" },
               { cat: "f", n_text: "1" },
               { cat: "g", n_text: "1" },
            ],
         });
      };

      const rebind = (ifChanged: boolean) =>
         pkg.reloadAllModels(
            pkg.materialization().boundTables().boundDatabaseEntries() ?? {},
            { ifChanged },
         );

      const refreshPlan = async () => {
         pkg.markBuildPlanStale();
         expect(await pkg.refreshBuildPlan()).toBe(true);
      };

      const build = async (): Promise<Materialization> => {
         const created = await service.createMaterialization(ENV, PKG, {});
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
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

      beforeAll(async () => {
         restore = installSettings({
            env: {
               PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
               PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
            },
         }).restore;
         await freshLoadPool();
         root = fs.realpathSync(
            fs.mkdtempSync(path.join(os.tmpdir(), "upstream-env-hold-")),
         );
         envPath = path.join(root, "env");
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
            "CREATE TABLE up_side AS SELECT * FROM (VALUES ('e'), ('f')) AS x(cat)",
         );
         await env.addPackage(PKG);
         pkg = await env.getPackage(parsePackageName(PKG), false);
         const conn = (await pkg.getMalloyConnection(
            "warehouse",
         )) as unknown as {
            runSQL: (sql: string, options?: unknown) => Promise<unknown>;
         };
         const runSQL = conn.runSQL.bind(conn);
         conn.runSQL = (sql, options) =>
            fault.on && /^\s*DESCRIBE\b/i.test(sql) && sql.includes("up_side")
               ? Promise.reject(
                    Object.assign(
                       new Error("sorry, too many clients already"),
                       { code: "53300" },
                    ),
                 )
               : runSQL(sql, options);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         const run = await build();
         expect(run.status).toBe("MANIFEST_FILE_READY");
         expect(await ask(Q("side"))).toMatchObject({ kind: "materialized" });

         // Rows the last build of `side` does not hold.
         await warehouse.runSQL("INSERT INTO up_side VALUES ('e'), ('g')");
         fault.on = true;
         if (failure === "reload") {
            const broken = path.join(envPath, PKG, "broken.malloy");
            fs.writeFileSync(broken, "source: nope is \n");
            try {
               await env.getPackage(parsePackageName(PKG), true, {
                  refreshSchemas: true,
               });
            } catch (e) {
               failedWith = (e as Error).message;
            }
            fs.rmSync(broken);
         } else {
            try {
               await env.installPackage(PKG, async (staging) =>
                  writePackageFiles(
                     staging,
                     {
                        "m.malloy": MODEL,
                        "broken.malloy": "source: nope is \n",
                     },
                     { manifest: { name: PKG, description: "fixture" } },
                  ),
               );
            } catch (e) {
               failedWith = (e as Error).message;
               failedError = e;
            }
         }
         served = await env.getPackage(parsePackageName(PKG), false);
      }, 300_000);

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await db?.close();
         if (root) fs.rmSync(root, { recursive: true, force: true });
         restore?.();
         await freshLoadPool();
      });

      it(`failed the ${failure}, and keeps the previous package serving`, () => {
         expect(failedWith).not.toBe("");
         if (failure !== "reload") {
            // The install's tree does not compile.
            expect(failedError).toBeInstanceOf(ModelCompilationError);
         }
         expect(served).toBe(pkg);
      });

      it("keeps side serving its stored table over the unread upstream", async () => {
         await expectSideStored();
         expect(pkg.keptUnreadSources()).toEqual(["side"]);
         if (failure === "reload") {
            const stale = env.getStaleCompileErrors().get(PKG)?.message ?? "";
            expect(stale).toContain(
               "Upstream table up_side could not be read (upstream_unread)",
            );
            expect(stale).toContain("side keep serving their stored tables");
         }
         // One /status entry for the package, still serving.
         const problems = packageLoadProblems("e1", env);
         expect(problems).toEqual([
            expect.objectContaining({
               package: PKG,
               stale: true,
               transient: true,
               sources: ["side"],
               lastError: expect.stringContaining("too many clients"),
            }),
         ]);
      });

      it("keeps side serving across a manifest rebind and a plan refresh while the read fails", async () => {
         // The first may recompile; the second binds an unchanged manifest
         // without recompiling, and reads the upstream again.
         await rebind(true);
         expect(await rebind(true)).toBe(false);
         expect(pkg.keptUnreadSources()).toEqual(["side"]);
         await refreshPlan();
         await expectSideStored();
      });

      it("keeps side serving once every file compiles again, while the read fails", async () => {
         await rebind(false);
         expect(pkg.keptUnreadSources()).toEqual(["side"]);
         await refreshPlan();
         await expectSideStored();
      });

      it("reports side read once a read finds up_side unchanged, and serves it on", async () => {
         fault.on = false;
         await rebind(true);
         expect(pkg.keptUnreadSources()).toEqual([]);
         expect(
            packageLoadProblems("e1", env).filter((p) => p.transient),
         ).toEqual([]);
         await refreshPlan();
         await expectSideStored();
      });
   });
}
