// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model file a published version's load refused stays refused on that copy:
 * the copy's build plan was derived without the file, so a manifest bind,
 * which derives no plan, never puts it back into service, even once it
 * compiles. The next load of the version derives the plan with it.
 */
import { MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { ModelRefusedError } from "../../errors";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import type { FreshnessManifest } from "../materialization/domain/types";
import { packageFromFolder } from "./load_package";
import type { Package } from "./package";

usePackageLoadPool();

const FILES = {
   "grants.malloy": `source: grants is warehouse.table('grants')
#(materialize) name="active_grants"
source: active_grants is grants -> {
  where: expires_at > now
  select: doc_id, user_id
}
`,
   "secure.malloy": `##! experimental.givens
import "grants.malloy"
given: USER :: number
#(access_filter) g.user_id = $USER
source: docs is warehouse.table('docs') extend {
  join_one: g is active_grants on g.doc_id = id
  dimension: owner is org
}
`,
   "importer.malloy": `import "secure.malloy"
source: more_docs is docs extend {}
`,
};

const STORED_COLUMNS = [
   { name: "doc_id", type: "BIGINT" },
   { name: "user_id", type: "BIGINT" },
];

describe("a model file a published version refused", () => {
   let config: MalloyConfig;
   let run: (sql: string) => Promise<unknown>;
   const temps: { cleanup(): void }[] = [];

   function writeVersion(files: Record<string, string>): string {
      const temp = writeTempPackage(files, {
         name: "pkg",
         manifest: { name: "pkg", version: "1.0.0" },
      });
      temps.push(temp);
      return temp.dir;
   }

   beforeEach(async () => {
      const store = fs.mkdtempSync(path.join(os.tmpdir(), "refused-rebind-"));
      temps.push({
         cleanup: () => fs.rmSync(store, { recursive: true, force: true }),
      });
      config = new MalloyConfig({
         connections: {
            warehouse: {
               is: "duckdb",
               databasePath: path.join(store, "warehouse.duckdb"),
            },
         },
      });
      const warehouse = await config.connections.lookupConnection("warehouse");
      run = (sql) => warehouse.runSQL(sql);
      // Doc 1's grant holds; doc 2's expired after the table below was built.
      await run(
         "CREATE TABLE grants AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, TIMESTAMP '2100-01-01'), (2, 1, TIMESTAMP '2001-01-01')) t(doc_id, user_id, expires_at)",
      );
      // The column `secure.malloy` names is missing.
      await run("CREATE TABLE docs AS SELECT * FROM (VALUES (1), (2)) t(id)");
      // What a run built for `active_grants` before doc 2's grant expired.
      await run(
         "CREATE TABLE active_grants AS SELECT doc_id, user_id FROM grants",
      );
   });

   afterEach(async () => {
      await config.shutdown("close");
      for (const temp of temps.splice(0)) temp.cleanup();
   });

   const load = (dir: string, refreshSchemas = false): Promise<Package> =>
      packageFromFolder({
         environmentName: "env",
         packageName: "pkg",
         packagePath: dir,
         connections: config,
         versionId: "1.0.0",
         inputs: { capture: false, refuseFailedModels: true },
         ...(refreshSchemas ? { refreshSchemas } : {}),
      });

   /** The column is back, and another package's publish read the table again. */
   async function restoreColumn(): Promise<void> {
      await run("ALTER TABLE docs ADD COLUMN org VARCHAR DEFAULT 'a'");
      await load(
         writeVersion({
            "other.malloy": "source: d is warehouse.table('docs')",
         }),
         true,
      );
   }

   const builtTable = (pkg: Package): FreshnessManifest =>
      Object.fromEntries(
         Object.values(pkg.getBuildPlan()?.sources ?? {}).map((source) => [
            source.sourceEntityId!,
            withNativeSchema(
               { tableName: "active_grants", connectionName: "warehouse" },
               STORED_COLUMNS,
            ),
         ]),
      );

   const ids = async (pkg: Package, modelPath: string, source: string) => {
      const result = await pkg
         .getModel(modelPath)!
         .runQuery(unrecordedAudit(), {
            query: `run: ${source} -> { select: id; order_by: id }`,
            givens: { USER: 1 },
            filterParams: {},
            responseShape: "compact",
         });
      return (result.compactResult as { id: number }[]).map((r) =>
         Number(r.id),
      );
   };

   const refusals = (pkg: Package) =>
      Object.values(pkg.getBuildPlan()?.refusedSources ?? {}).map((s) => [
         s.name,
         s.reason,
      ]);

   it("stays refused through binds and a plan refresh once it compiles, and serves from the next load, whose plan reads its access rules", async () => {
      const dir = writeVersion(FILES);
      const pkg = await load(dir);
      const refused = ["importer.malloy", "secure.malloy"];
      expect([...pkg.refusedModelPaths()].sort()).toEqual(refused);
      const built = builtTable(pkg);
      expect(Object.keys(built)).toHaveLength(1);

      await restoreColumn();
      const stillRefused = async () => {
         expect([...pkg.refusedModelPaths()].sort()).toEqual(refused);
         for (const [file, source] of [
            ["secure.malloy", "docs"],
            ["importer.malloy", "more_docs"],
         ]) {
            await expect(ids(pkg, file, source)).rejects.toBeInstanceOf(
               ModelRefusedError,
            );
         }
         expect(
            pkg
               .getInputFindings()
               .map((f) => f.code)
               .sort(),
         ).toEqual(["load-import-refused", "load-model-refused"]);
      };
      // Each names other tables than the last, so each compiles the models.
      for (const entries of [built, {}, built]) {
         expect(await pkg.reloadAllModels(entries)).toBe(true);
         await stillRefused();
      }
      // The same tables again: a refused file asks for no compile.
      expect(await pkg.reloadAllModels(built, { ifChanged: true })).toBe(false);
      await stillRefused();
      // A connection edit derives the plan again, and never the models.
      pkg.markBuildPlanStale(["warehouse"]);
      expect(await pkg.refreshBuildPlan()).toBe(true);
      await pkg.reloadAllModels(built);
      await stillRefused();

      const next = await load(dir);
      expect([...next.refusedModelPaths()]).toEqual([]);
      expect(next.getBuildPlan()?.omittedFiles ?? []).toEqual([]);
      expect(refusals(next)).toEqual([["active_grants", "current_time"]]);
      await next.reloadAllModels(built);
      expect(await ids(next, "secure.malloy", "docs")).toEqual([1]);
      expect(await ids(next, "importer.malloy", "more_docs")).toEqual([1]);
   });
});
