// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every bind of a loaded copy goes through one coordinator under one policy:
 *
 * - A bind moves both tiers, the database tables the models compile over
 *   and the extract generations, or neither: an extract tier that fails
 *   after the database tier moved puts the database tier back, for a run's
 *   commit, a rebind from the store, a reload over the copy it replaces and
 *   a clear that goes live, as a host manifest's bind already did. A clear
 *   says live only once both tiers are.
 * - Every bind of this server's own tables (a run's, or the store's) skips a
 *   copy bound to a host manifest: a run's reload of a package's models no
 *   longer binds over the host's tables.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../access_record";
import { Environment } from "../environment";
import { parsePackageName } from "../identity";
import type {
   FreshnessManifest,
   ManifestEntry,
} from "../materialization/domain/types";
import { QueryPrivileges } from "../model_query_request";
import type { Package } from "../package";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const COLUMNS = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

/** `summary`'s total `n`: 1 live, 42 from summary_a, 7 from summary_b. */
async function total(pkg: Package): Promise<number> {
   const res = await pkg
      .getModel("m.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query: "run: summary -> { aggregate: t is n.sum() }" },
         QueryPrivileges.of({ bypassFilters: true }),
      );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

/** Private steps of the environment a spec drives directly. */
interface EnvironmentSteps {
   rebindFromReplaced(pkg: Package, replaces: Package): Promise<void>;
   bindLocalStoreOrLive(pkg: Package, wasBound: boolean): Promise<boolean>;
   bindManifest(...args: unknown[]): Promise<void>;
}

describe("one bind policy", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let id: string;

   const database = (table: string): FreshnessManifest => ({
      [id]: withNativeSchema(
         { tableName: table, connectionName: "duckdb" },
         COLUMNS,
      ),
   });

   /** An extract entry, which the injected failure refuses before it is read. */
   const EXTRACTS: Record<string, ManifestEntry> = {
      extract_1: {
         sourceEntityId: "extract_1",
         sourceName: "extract_1",
         physicalTableName: "extract_1_g1",
         connectionName: "storage",
      } as unknown as ManifestEntry,
   };

   const steps = () => env as unknown as EnvironmentSteps;

   /** Fail every bind of the extract tier on `of`, as a storage destination that cannot be read fails it. */
   const failExtractTier = (of: Package) => {
      const mz = of.materialization();
      const bindCompiled = mz.bindCompiled.bind(mz);
      spyOn(mz, "bindCompiled").mockImplementation(
         async (update: Parameters<typeof bindCompiled>[0]) => {
            if (update && "extracts" in update) {
               throw new Error("injected: the extract bind failed");
            }
            return bindCompiled(update);
         },
      );
   };

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-bind-policy-")),
      );
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   describe("a bind whose extract tier fails after its database tier moved", () => {
      it("a run's commit puts the database tier back, and is not served", async () => {
         await env.reloadAllModelsForPackage("pkg", database("summary_a"));
         expect(await total(pkg)).toBe(42);
         failExtractTier(pkg);
         let committed: unknown;
         const outcome = await env.loadRunManifest({
            packageName: "pkg",
            database: database("summary_b"),
            extracts: EXTRACTS,
            commit: async (o) => {
               committed = o;
            },
         });
         expect(outcome).toMatchObject({ loaded: false, step: "bind" });
         expect(committed).toEqual(outcome);
         // The tables before serve, not the run's without its extracts.
         expect(await total(pkg)).toBe(42);
      });

      it("a rebind from the store puts the database tier back, and fails", async () => {
         failExtractTier(pkg);
         await expect(
            env.rebindPackageFromStore("pkg", async () => ({
               database: database("summary_b"),
               extracts: EXTRACTS,
            })),
         ).rejects.toThrow(/injected/);
         expect(pkg.materialization().binding.hasBoundTableNameManifest()).toBe(
            false,
         );
         expect(await total(pkg)).toBe(1);
      });

      it("a reload over the copy it replaces binds neither tier", async () => {
         const replaces = {
            materialization: () => ({
               boundTables: () => ({
                  boundDatabaseEntries: () => database("summary_b"),
                  boundExtractEntries: () => Object.values(EXTRACTS),
               }),
            }),
         } as unknown as Package;
         failExtractTier(pkg);
         // Best-effort: the failure is logged, and the copy serves as its
         // load left it.
         await steps().rebindFromReplaced(pkg, replaces);
         expect(pkg.materialization().binding.hasBoundTableNameManifest()).toBe(
            false,
         );
         expect(await total(pkg)).toBe(1);
      });

      it("a clear that goes live keeps the tables before, and does not say live", async () => {
         const manifest = path.join(rootDir, "manifest.json");
         await fs.writeFile(
            manifest,
            JSON.stringify({
               builtAt: "2026-01-01T00:00:00Z",
               strict: false,
               entries: {
                  [id]: withNativeSchema(
                     {
                        sourceEntityId: id,
                        sourceName: "summary",
                        physicalTableName: "summary_a",
                        connectionName: "duckdb",
                     },
                     COLUMNS,
                  ),
               },
            }),
         );
         await steps().bindManifest(
            pkg,
            manifest,
            "always",
            undefined,
            "serve-live",
         );
         expect(await total(pkg)).toBe(42);
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe("bound");
         failExtractTier(pkg);
         await expect(steps().bindLocalStoreOrLive(pkg, true)).rejects.toThrow(
            /injected/,
         );
         expect(await total(pkg)).toBe(42);
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe("bound");
      });
   });

   describe("a bind of this server's own tables", () => {
      it("a run's reload of the models skips a package bound to a host manifest", async () => {
         await env.reloadAllModelsForPackage("pkg", database("summary_a"));
         expect(await total(pkg)).toBe(42);
         spyOn(pkg, "getManifestLocation").mockReturnValue(
            path.join(rootDir, "manifest.json"),
         );
         await env.reloadAllModelsForPackage("pkg", database("summary_b"));
         expect(await total(pkg)).toBe(42);
      });
   });
});
