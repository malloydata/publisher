// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A `#(materialize)` whose `name=` names a schema that its warehouse does not
// hold: the publish, or the load of a package with no version, warns
// `materialize-not-built` with the reason `container_not_found`. The source is
// planned all the same, a run that builds it fails, and one after the schema is
// created builds and serves it with no reload.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { spyOnDuckDB } from "../../../test_helpers/duckdb_prototype_spy";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { heldModel } from "../../../test_helpers/spec_environment";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import type { Package } from "../../package/package";
import { QueryPrivileges } from "../../query/model_query_request";
import { runStoreBindingResolverFor } from "./run_history";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pc";

const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')

#(materialize) name="no_such_schema.by_region"
source: missing is ev -> { group_by: region }

#(materialize) name="no_such_schema.never_live" freshness.fallback=refuse
source: never_live is ev -> { group_by: region }

#(materialize) name="present.by_region"
source: placed is ev -> { group_by: region }
`;

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let restoreSettings: () => void;
const opened: Environment[] = [];

async function start(): Promise<Environment> {
   env = await Environment.create(ENV, envPath, [
      {
         name: "warehouse",
         type: "duckdb",
         duckdbConnection: {
            setupSQL:
               "CREATE SCHEMA IF NOT EXISTS present; CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'east'), (2, 'west')) AS t(id, region)",
         },
      },
   ]);
   opened.push(env);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
   return env;
}

beforeEach(async () => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   ({ root, envPath, db, repo } = await openTempStorage("target-container-", {
      id: ENV_ID,
      name: ENV,
   }));
   await start();
});

afterEach(async () => {
   for (const each of opened.splice(0)) {
      await each.closeAllConnections().catch(() => undefined);
   }
   await disposeTempStorage({ db, root });
   restoreSettings();
});

const KINDS = {
   "a published version": async () => {
      const location = path.join(root, "source");
      writePackageFiles(
         location,
         { "model.malloy": MODEL },
         { manifest: { name: PKG, version: "1.0.0" } },
      );
      const published = await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(location, stagingPath, { recursive: true });
         },
         { sourceLocation: location, promotion: "on-publish" },
      );
      return published.loaded;
   },
   "a package with no version": async () => {
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG } },
      );
      await env.addPackage(PKG);
      return now();
   },
};

const now = () => env.getPackage(parsePackageName(PKG), false);
const planned = (pkg: Package) =>
   Object.values(pkg.getBuildPlan()?.sources ?? {})
      .map((s) => s.name)
      .sort();
const warned = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === "materialize-not-built",
   );

/** Every statement that `during` runs and that reads the schema list. */
async function schemaReads(during: () => Promise<unknown>): Promise<string[]> {
   const run = spyOnDuckDB("runSQL");
   try {
      await during();
      return run.mock.calls
         .map(([sql]) => String(sql))
         .filter((sql) => /schemata|duckdb_schemas/i.test(sql));
   } finally {
      run.mockRestore();
   }
}

async function build(): Promise<Materialization> {
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const { id } = await service.createMaterialization(ENV, PKG, {});
   const { runningAbortControllers: running } = service as unknown as {
      runningAbortControllers: Map<string, unknown>;
   };
   const deadline = Date.now() + 60_000;
   while (running.has(id)) {
      if (Date.now() > deadline) throw new Error("The run never ended.");
      await new Promise((resolve) => setTimeout(resolve, 10));
   }
   return (await repo.getMaterializationById(id))!;
}

for (const [kind, load] of Object.entries(KINDS)) {
   describe(`${kind} whose target schema does not exist`, () => {
      it("is loaded with a warning, its source planned", async () => {
         let pkg!: Package;
         const reads = await schemaReads(async () => {
            pkg = await load();
         });
         expect(reads.length).toBeGreaterThan(0);
         expect(planned(pkg)).toEqual(["missing", "never_live", "placed"]);
         expect(pkg.getBuildPlan()?.refusedSources ?? {}).toEqual({});
         const warnings = warned(pkg);
         expect(
            warnings.map((w) => [w.subject, w.reason, w.neverLive, w.severity]),
         ).toEqual([
            ["missing", "container_not_found", false, "warn"],
            ["never_live", "container_not_found", true, "warn"],
         ]);
         expect(warnings[0].message).toContain('schema "no_such_schema"');
         expect(warnings[0].message).toContain("a run that builds it fails");
         expect(warnings[0].message).toContain("or change name=");
      });

      it("has the table built and served once the schema exists, with no reload", async () => {
         await load();
         const failed = await build();
         expect(
            Object.values(failed.manifest?.failures ?? {}).map(
               (f) => f.sourceName,
            ),
         ).toEqual(["missing", "never_live"]);
         expect(JSON.stringify(failed.manifest?.failures)).toContain(
            "no_such_schema",
         );

         const warehouse = await env.getMalloyConnection("warehouse");
         await warehouse.runSQL("CREATE SCHEMA no_such_schema");
         expect((await build()).status).toBe("MANIFEST_FILE_READY");
         const pkg = await now();
         expect(warned(pkg)).toEqual([]);
         const model = (await heldModel(pkg, "model.malloy"))!;
         const { path: answeredBy } = await model.runQuery(
            unrecordedAudit(),
            { query: "run: missing -> { select: region }" } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         expect(answeredBy?.servedBy).toMatchObject({
            kind: "materialized",
            tier: "database",
         });
      });
   });
}

it("a start reads no schema list, and warns of none", async () => {
   await KINDS["a published version"]();
   await start();
   let pkg!: Package;
   const reads = await schemaReads(async () => {
      pkg = await now();
   });
   expect(reads).toEqual([]);
   expect(planned(pkg)).toEqual(["missing", "never_live", "placed"]);
   expect(warned(pkg)).toEqual([]);
});
