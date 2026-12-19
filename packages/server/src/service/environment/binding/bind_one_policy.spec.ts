// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind moves both tiers, the database tables the models compile over and
 * the extract generations, in one commit, or neither:
 *
 * - a failure at any step of the commit, before or after it changed the
 *   bound state, leaves both tiers, the models and the status as they were,
 *   for a run's commit, a rebind from the store, a reload over the copy it
 *   replaces and a clear that goes live;
 * - while a bind commits, a reader sees both tiers and the models from
 *   before it, and once it has, both from after: never one moved without
 *   the other.
 */
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../../test_helpers/host_manifest";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { Environment } from "../environment";
import { parsePackageName } from "../../core/identity";
import type {
   FreshnessManifest,
   ManifestEntry,
} from "../../materialization/domain/types";
import {
   extractEntriesOf,
   type Snapshot,
} from "../../materialization/domain/binding";
import { Model } from "../../package/model";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";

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

   /** An extract generation in a storage destination. */
   const EXTRACTS: Record<string, ManifestEntry> = {
      orders__x0123456789abcdef: {
         sourceEntityId: "orders__x0123456789abcdef",
         physicalTableName: "orders__x0123456789abcdef__g1",
         connectionName: "credible",
         destination: "lake",
         generation: 1,
         extract: {
            target: "m.orders",
            address: "orders__x0123456789abcdef",
            generation: 1,
            snapshot: 1,
         },
      } as ManifestEntry,
   };

   const extractsServed = () =>
      extractEntriesOf(
         (
            pkg.materialization().binding as unknown as {
               servedSnapshot(): Snapshot;
            }
         ).servedSnapshot(),
      )?.length ?? 0;

   /** Each model seen serving, by a name for comparison. */
   const modelIds = new Map<unknown, string>();
   const nameModel = () => {
      modelIds.set(pkg.getModel("m.malloy")!, `model${modelIds.size}`);
   };

   /** What serves, read the way a query reads it, and the status. */
   const state = async () => ({
      // The models serving: the load's, or a recompile's.
      model: modelIds.get(pkg.getModel("m.malloy")!) ?? "new",
      total: await total(pkg),
      database: pkg.materialization().binding.hasBoundTableNameManifest(),
      extracts: pkg.materialization().boundTables().boundExtractEntries()
         .length,
      status: pkg.getOperationalFields().manifestBindingStatus,
   });

   const steps = () => env as unknown as EnvironmentSteps;

   /** Fail a commit that binds the extract tier on `of` at its entry, before it changes anything. */
   const failAtEntry = (of: Package) => {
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

   /**
    * Fail the next commit after it changed the bound state: its served-copy
    * compile throws, as a model whose copy cannot compile would.
    */
   const failAfterChange = () => {
      let armed = true;
      const prepare = Model.prototype.prepareServedCopyOver;
      spyOn(Model.prototype, "prepareServedCopyOver").mockImplementation(
         function (this: Model, ...args: Parameters<typeof prepare>) {
            if (armed) {
               armed = false;
               return Promise.reject(
                  new Error("injected: the commit failed after its change"),
               );
            }
            return prepare.apply(this, args);
         },
      );
   };

   /** Bind summary_a (42) as a run's commit would, no extracts. */
   const bindRunTables = async () => {
      const outcome = await env.loadRunManifest({
         packageName: "pkg",
         database: database("summary_a"),
         extracts: {},
         commit: async () => {},
      });
      expect(outcome).toEqual({ loaded: true });
      expect(await total(pkg)).toBe(42);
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
      mock.restore();
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   for (const [when, inject] of [
      ["at its entry", () => failAtEntry(pkg)],
      ["after it changed the bound state", failAfterChange],
   ] as const) {
      describe(`a bind of both tiers whose commit fails ${when}`, () => {
         it("a run's commit changes nothing, and is not served", async () => {
            await bindRunTables();
            nameModel();
            const before = await state();
            inject();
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
            expect(await state()).toEqual(before);
         });

         it("a rebind from the store changes nothing, and fails", async () => {
            nameModel();
            const before = await state();
            inject();
            await expect(
               env.rebindPackageFromStore("pkg", async () => ({
                  database: database("summary_b"),
                  extracts: EXTRACTS,
               })),
            ).rejects.toThrow(/injected/);
            expect(await state()).toEqual(before);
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
            nameModel();
            const before = await state();
            inject();
            // Best-effort: the failure is logged, and the copy serves as
            // its load left it.
            await steps().rebindFromReplaced(pkg, replaces);
            expect(await state()).toEqual(before);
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
                     ...EXTRACTS,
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
            nameModel();
            const before = await state();
            expect(before).toMatchObject({
               total: 42,
               extracts: 1,
               status: "bound",
            });
            inject();
            await expect(
               steps().bindLocalStoreOrLive(pkg, true),
            ).rejects.toThrow(/injected/);
            expect(await state()).toEqual(before);
         });
      });
   }

   describe("a reader while a bind of both tiers commits", () => {
      it("sees both tiers and the models from before, then both from after", async () => {
         await bindRunTables();
         const model = pkg.getModel("m.malloy");
         const seen: { model: boolean; total: number; extracts: number }[] = [];
         const prepare = Model.prototype.prepareServedCopyOver;
         let reading = false;
         spyOn(Model.prototype, "prepareServedCopyOver").mockImplementation(
            async function (this: Model, ...args: Parameters<typeof prepare>) {
               if (reading) return prepare.apply(this, args);
               reading = true;
               seen.push({
                  model: pkg.getModel("m.malloy") === model,
                  total: await total(pkg),
                  extracts: extractsServed(),
               });
               reading = false;
               return prepare.apply(this, args);
            },
         );
         const outcome = await env.loadRunManifest({
            packageName: "pkg",
            database: database("summary_b"),
            extracts: EXTRACTS,
            commit: async () => {},
         });
         expect(outcome).toEqual({ loaded: true });
         // Mid-commit: the models before, their tables, and no extract.
         expect(seen.length).toBeGreaterThan(0);
         for (const s of seen) {
            expect(s).toEqual({ model: true, total: 42, extracts: 0 });
         }
         // After: both tiers, with the new models.
         expect(pkg.getModel("m.malloy")).not.toBe(model);
         expect(await total(pkg)).toBe(7);
         expect(extractsServed()).toBe(1);
      });
   });
});
