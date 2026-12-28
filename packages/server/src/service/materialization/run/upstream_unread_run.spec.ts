// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection as MalloyDuckDB } from "@malloydata/db-duckdb";
import { spyOnDuckDB } from "../../../test_helpers/duckdb_prototype_spy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { SourceRefusedError } from "../../../errors";
import { Environment } from "../../environment/environment";
import { parsePackageName } from "../../core/identity";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";
import { runStoreBindingResolverFor } from "./run_history";
import { MaterializationService } from "./materialization_service";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { heldModel } from "../../../test_helpers/spec_environment";

/**
 * R-13 when the catalog cannot be read: a source whose upstream table has no
 * reading in this process (its read failed, after retrying) is refused alone
 * as `upstream_unread` rather than addressed by an unknown schema. It answers
 * live and no run builds it; once a reload reads the catalog it is planned at
 * the address a successful read gives it, and serves its table equal to live.
 * A failure after a success keeps the last reading, and the address.
 *
 * Each Environment is a fresh process here: its connections are new objects,
 * so it holds no reading of its own. The warehouse's `ev` comes from the
 * connection's setup SQL, so every environment reads the same table.
 */

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'east', 10.5), (2, 'east', 20.0), (3, 'west', 5.5)) AS t(id, region, amt)",
   },
} as const;

const MODEL = `source: ev is warehouse.table('ev')

#(materialize)
source: ev_all is ev extend {
  measure: total is amt.sum(), n is count()
}
`;

const QUERY = "run: ev_all -> { group_by: region; aggregate: total, n }";

/**
 * The catalog read of `ev` fails while `failing.on`, and leaves the column
 * `amt` out while `failing.hidesColumn`; nothing else does.
 */
const failing = { on: false, hidesColumn: false };

describe("an upstream table whose catalog read fails", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   /** The package {@link pkg} reads. */
   let name = PKG;
   let restoreSettings: () => void;
   let describeSpy: { mockRestore(): void };

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: {
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      const runSQL = MalloyDuckDB.prototype.runSQL;
      describeSpy = spyOnDuckDB("runSQL").mockImplementation(function (
         this: MalloyDuckDB,
         ...args: Parameters<typeof runSQL>
      ) {
         if (/^DESCRIBE\b[\s\S]*\bSELECT \* FROM ev\b/.test(args[0])) {
            if (failing.on) {
               return Promise.reject(new Error("catalog unavailable"));
            }
            if (failing.hidesColumn) {
               return runSQL.apply(this, args).then((read) => ({
                  ...read,
                  rows: read.rows.filter((r) => r.column_name !== "amt"),
               }));
            }
         }
         return runSQL.apply(this, args);
      });
      ({ root, envPath, db, repo } = await openTempStorage("upstream-unread-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
   });

   afterEach(async () => {
      failing.on = false;
      failing.hidesColumn = false;
      name = PKG;
      describeSpy.mockRestore();
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
      await __setPackageLoadPoolForTests(null);
   });

   /** A new environment over the same files: a fresh process. */
   async function freshProcess(): Promise<void> {
      await env?.closeAllConnections().catch(() => undefined);
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      // As at startup: a load binds the tables the local store records.
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      env.restoreUnversionedBindingsFromLocalStore();
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }

   const pkg = (reload = false): Promise<Package> =>
      env.getPackage(parsePackageName(name), reload);

   async function addressOf(): Promise<string | undefined> {
      return Object.values((await pkg()).getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "ev_all",
      )?.sourceEntityId;
   }

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {});
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id)) ?? m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   async function builtTables(): Promise<string[]> {
      const connection = await env.getMalloyConnection("warehouse");
      return (
         await connection.runSQL(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main' AND table_name <> 'ev' ORDER BY 1",
         )
      ).rows.map((r) => String((r as Record<string, unknown>).table_name));
   }

   /** The query served (bindings in force) and live (none), as row JSON. */
   async function servedAndLive(): Promise<{
      served: string;
      live: string;
      kind: string;
      tableId?: string;
   }> {
      const model = (await heldModel(await pkg(), "model.malloy"))!;
      const run = () =>
         model.runQuery(
            unrecordedAudit(),
            { query: QUERY } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
      const served = await run();
      model.setServeBindings([]);
      let live: Awaited<ReturnType<typeof run>>;
      try {
         live = await run();
      } finally {
         (
            model as unknown as { bindingsOverride: undefined }
         ).bindingsOverride = undefined;
      }
      const rows = (r: typeof served) =>
         JSON.stringify(
            (r.compactResult as unknown as Record<string, unknown>[])
               .map((row) => JSON.stringify(row))
               .sort(),
         );
      const servedBy = served.path?.servedBy as
         | { kind: string; tableId?: string }
         | undefined;
      return {
         served: rows(served),
         live: rows(live),
         kind: servedBy?.kind ?? "live",
         ...(servedBy?.tableId ? { tableId: servedBy.tableId } : {}),
      };
   }

   it("refuses the source in a fresh process, answers live, builds nothing, and plans it at its address once a reload reads the catalog", async () => {
      // A process whose read succeeds: the address a reading gives.
      await freshProcess();
      const address = await addressOf();
      expect(address).toBeDefined();

      // A fresh process whose read fails.
      failing.on = true;
      await freshProcess();
      const loaded = await pkg();
      expect(await addressOf()).toBeUndefined();
      const refused = Object.values(
         loaded.getBuildPlan()?.refusedSources ?? {},
      ).filter((r) => r.name === "ev_all");
      expect(refused.map((r) => r.reason)).toEqual(["upstream_unread"]);
      const warning = (loaded.getPackageMetadata().warnings ?? []).find(
         (w) => w.code === "materialize-not-built" && w.subject === "ev_all",
      );
      expect(warning?.message).toContain('"ev" on connection "warehouse"');

      const nothing = await build();
      expect(nothing.status).not.toBe("FAILED");
      expect(await builtTables()).toEqual([]);
      const live = await servedAndLive();
      expect(live.kind).toBe("live");
      expect(live.served).toBe(live.live);

      // The catalog answers again: a reload plans it at the same address,
      // and a run builds the table it serves, equal to live.
      failing.on = false;
      await pkg(true);
      expect(await addressOf()).toBe(address);
      expect((await build()).status).toBe("MANIFEST_FILE_READY");
      const served = await servedAndLive();
      expect(served.kind).toBe("materialized");
      expect(served.tableId).toBe(address);
      expect(served.served).toBe(served.live);

      // A failure after that success keeps the last reading: the address
      // does not move, and the table still serves.
      failing.on = true;
      await pkg(true);
      expect(await addressOf()).toBe(address);
      const still = await servedAndLive();
      expect(still.kind).toBe("materialized");
      expect(still.served).toBe(still.live);
   }, 120_000);

   describe("under a rollup, a stored view and a stored query", () => {
      const model = (fallback: string) => {
         const keys = `freshness.window="1h" freshness.fallback="${fallback}"`;
         return `source: ev is warehouse.table('ev')
source: sales is ev extend {
  #(rollup) grain=["region"] ${keys}
  measure: total is amt.sum()
  #(materialize) ${keys}
  view: by_region is { group_by: region; aggregate: most is amt.max() }
}
#(materialize) ${keys}
query: lowest is ev -> { group_by: region; aggregate: low is amt.min() }
`;
      };
      const QUERIES = {
         rollup: "run: sales -> { group_by: region; aggregate: total }",
         view: "run: sales -> by_region",
         query: "run: lowest",
      };

      /** Each query's answer: what served it, or its refusal. */
      async function answers(queries: Record<string, string> = QUERIES) {
         const served = (await heldModel(await pkg(), "model.malloy"))!;
         const out: Record<string, string> = {};
         for (const [form, query] of Object.entries(queries)) {
            try {
               const { path: by } = await served.runQuery(unrecordedAudit(), {
                  query,
               });
               out[form] = (by?.servedBy as { kind?: string })?.kind ?? "live";
            } catch (error) {
               if (!(error instanceof SourceRefusedError)) throw error;
               expect(error.finding.code).toBe("load-table-unbuilt");
               out[form] = error.message;
            }
         }
         return out;
      }
      const all = (matching: string) => ({
         rollup: expect.stringContaining(matching),
         view: expect.stringContaining(matching),
         query: expect.stringContaining(matching),
      });
      const reasons = async () =>
         Object.values((await pkg()).getBuildPlan()?.refusedSources ?? {}).map(
            (r) => r.reason,
         );

      async function loadUnread(fallback: string): Promise<void> {
         writePackageFiles(
            path.join(envPath, PKG),
            { "model.malloy": model(fallback) },
            { manifest: { name: PKG, description: "fixture" } },
         );
         failing.on = true;
         await freshProcess();
         expect(await reasons()).toEqual(Array(3).fill("upstream_unread"));
      }

      it("refuses each declared `refuse` until a reload reads the catalog again and a build follows, as it says", async () => {
         await loadUnread("refuse");
         const unread = all("This does not clear by itself");
         expect(await answers()).toEqual(unread);

         // The catalog answers again: neither a query nor a build reads it.
         failing.on = false;
         expect(await answers()).toEqual(unread);
         await build();
         expect(await answers()).toEqual(unread);

         await pkg(true);
         expect(await reasons()).toEqual([]);
         const planned = await answers();
         expect(planned).toEqual(all("is refused"));
         expect(Object.values(planned).join()).not.toContain("by itself");

         expect((await build()).status).toBe("MANIFEST_FILE_READY");
         expect(await answers()).toEqual({
            rollup: "rollup",
            view: "view",
            query: "query",
         });
      }, 120_000);

      it("refuses a published version's until its reload reads the catalog again", async () => {
         const files = path.join(root, "to-publish");
         writePackageFiles(
            files,
            { "model.malloy": model("refuse") },
            {
               manifest: {
                  name: "pv",
                  description: "fixture",
                  version: "1.0.0",
               },
            },
         );
         env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
         const download = async (to: string) => {
            await fs.promises.cp(files, to, { recursive: true });
         };
         env.bindVersions(repo, ENV_ID, { downloaderFor: () => download });
         failing.on = true;
         await env.getVersionService()!.publish("pv", download, {
            sourceLocation: files,
            promotion: "on-publish",
            accepted: true,
         });
         name = "pv";
         const unread = all("This does not clear by itself");
         expect(await answers()).toEqual(unread);
         failing.on = false;
         expect(await answers()).toEqual(unread);

         await env.recheckVersion("pv", "1.0.0", "reload");
         expect(await reasons()).toEqual([]);
         expect(Object.values(await answers()).join()).not.toContain(
            "by itself",
         );
      }, 120_000);

      it("refuses each that reads a column with no type, and its source, only under `refuse`", async () => {
         const answered = async (fallback: string) => {
            writePackageFiles(
               path.join(envPath, PKG),
               {
                  "model.malloy": `${model(fallback)}
#(materialize) freshness.window="1h" freshness.fallback="${fallback}"
source: stored is ev -> { group_by: region; aggregate: total is amt.sum() }
`,
               },
               { manifest: { name: PKG, description: "fixture" } },
            );
            failing.hidesColumn = true;
            await freshProcess();
            expect(await reasons()).toEqual(
               Array(4).fill("address_unresolved"),
            );
            return answers({
               ...QUERIES,
               source: "run: stored -> { group_by: region, total }",
            });
         };
         const refused = "its table has no address";
         expect(await answered("refuse")).toEqual({
            ...all(refused),
            source: expect.stringContaining(refused),
         });
         expect(await answered("live")).toEqual({
            rollup: "live",
            view: "live",
            query: "live",
            source: "live",
         });
      }, 120_000);

      it("answers each declared `live` live", async () => {
         await loadUnread("live");
         expect(await answers()).toEqual({
            rollup: "live",
            view: "live",
            query: "live",
         });
      }, 120_000);
   });
});
