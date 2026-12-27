// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version keeps about a model outlives the model in memory
 * (`model/version_facts.ts`), so none of it may hold the model. Looks at every
 * fact that a build, a bind and queries leave: at each object it reaches, and at
 * each function, which may hold what cannot be seen.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import type { Model } from "../../package/model";
import { runStoreBindingResolverFor } from "../run/run_history";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) AS t(id, k, amount)",
   },
} as const;

const MODEL = `##! experimental { persistence givens }
given: K :: string
source: raw is warehouse.table('ev') extend { primary_key: id }
#(materialize)
source: by_k is raw -> { group_by: k; aggregate: total is amount.sum() }
source: wider is by_k extend { dimension: up is upper(k) }
#(access_filter) k = $K
source: gated is by_k extend { measure: n is count() }
`;

/**
 * The one function a fact may reach: the snapshot's check for a connection edit
 * since it was made, which asks the package's own plan. It is the package that
 * holds it, and it holds a count and no model.
 */
const OF_THE_PACKAGE = "scope/snapshot/unboundSince";

const isObject = (value: unknown): value is object =>
   typeof value === "object" && value !== null;

/** What `value` holds one step down, by name. */
async function partsOf(value: object): Promise<[string, unknown][]> {
   if (value instanceof Promise) return [["result", await value]];
   if (value instanceof Map) {
      return [...value].flatMap(([key, held], i) => [
         [`key ${i}`, key] as [string, unknown],
         [typeof key === "string" ? key : `value ${i}`, held],
      ]);
   }
   if (value instanceof Set) return [...value].map((held) => ["item", held]);
   return Object.entries(value);
}

/** Every object and function that `root` reaches, each with the first way to it. */
async function reached(root: object): Promise<Map<unknown, string>> {
   const ways = new Map<unknown, string>([[root, ""]]);
   for (const [value, way] of ways) {
      if (!isObject(value)) continue;
      for (const [name, held] of await partsOf(value)) {
         if (!isObject(held) && typeof held !== "function") continue;
         if (!ways.has(held)) ways.set(held, `${way}/${name}`);
      }
   }
   return ways;
}

usePackageLoadPool();

describe("what a version keeps about a model", () => {
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let root: string;
   let env: Environment;
   let restoreSettings: () => void;
   let model: Model;

   beforeAll(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("facts-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(
         `${envPath}/${PKG}`,
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.addPackage(PKG);
      const run = await runToSettled(
         serviceOverEnvironment(
            () => repo,
            () => env,
         ),
         repo,
         ENV,
         PKG,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      model = pkg.getModel("model.malloy")!;
      for (const query of [
         "run: wider -> { group_by: up }",
         "run: gated -> { aggregate: n }",
      ]) {
         const { path } = await model.runQuery(unrecordedAudit(), {
            query,
            givens: { K: "a" },
         });
         expect(path?.servedBy?.tableId).toBeDefined();
      }
   }, 120_000);

   afterAll(async () => {
      await env?.closeAllConnections();
      await disposeTempStorage({ db, root });
      restoreSettings?.();
   });

   it("holds no part of the model, and no function but the package's own", async () => {
      const { values } = model.versionFacts() as unknown as {
         values: Map<{ name: string }, unknown>;
      };
      const ofTheModel = await reached(model.getModelDef()!);
      expect(ofTheModel.size).toBeGreaterThan(50);
      const wrong: string[] = [];
      for (const [{ name }, fact] of values) {
         if (!isObject(fact)) continue;
         for (const [held, way] of await reached(fact)) {
            if (ofTheModel.has(held)) wrong.push(`${name}${way}: of the model`);
            if (
               typeof held === "function" &&
               `${name}${way}` !== OF_THE_PACKAGE
            )
               wrong.push(`${name}${way}: function`);
         }
      }
      expect(wrong).toEqual([]);
      // All of them on DuckDB: only Postgres and BigQuery leave probes, which are texts.
      expect([...values.keys()].map(({ name }) => name).sort()).toEqual([
         "author's file texts",
         "compiled texts",
         "scope",
         "string capabilities",
      ]);
   });
});
