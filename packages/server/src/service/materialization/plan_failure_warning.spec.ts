// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A package whose build plan could not be derived says so in its warnings,
// naming the file, so it never reads as a package with nothing to build
// (issue #2965).
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { expectRefused } from "../../test_helpers/expect_refused";
import { heldServer } from "../../test_helpers/held_server";
import {
   usePackageLoadPool,
   writePackageFiles,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import type { SavesJob } from "../compile/saves/make_saves";
import { makeWholeSaves, type WholeSaves } from "../compile/saves/whole_saves";
import { StoredTablesPlanner } from "./plan/stored_tables";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { servedFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";

usePackageLoadPool();

const STORED = `##! experimental.persistence
#(materialize)
source: good is lake.table('t') -> { group_by: k }
`;
const NO_PRAGMA = `#(materialize)
source: bare is lake.table('t') -> { group_by: k }
`;
const REFUSED = `source: hidden is lake.table('t') extend {
   dimension: secret_rule is no_such_field
}
`;

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "plan-failure-warning-"));
   writePackageFiles(
      dir,
      { "bare.malloy": NO_PRAGMA, "good.malloy": STORED },
      { manifest: { name: "shop" } },
   );
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL("CREATE TABLE t AS SELECT 1 AS k");
});

afterEach(() => {
   mock.restore();
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

async function serve(packagePath = dir, versionId?: string) {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["lake", lake]]), "lake"),
   );
   const served = await servedFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath,
      connections: config,
      versionId,
   });
   loaded.push(served.pkg);
   return served;
}

const load = async (...of: Parameters<typeof serve>): Promise<Package> =>
   (await serve(...of)).pkg;

/** Loads whose worker answers that no stored table could be planned: `error`. */
function failPlans(error: string): void {
   const { makeSaves } = PackageLoadPool.prototype;
   spyOn(PackageLoadPool.prototype, "makeSaves").mockImplementation(
      async function (this: PackageLoadPool, request) {
         const answer = (await makeSaves.call(
            this,
            request,
         )) as Partial<WholeSaves>;
         return {
            ...answer,
            ...(answer.storedTables && {
               storedTables: {
                  ...answer.storedTables,
                  facts: { failed: error, refusing: [], sourceBases: {} },
               },
            }),
         };
      },
   );
}

function planWarnings(pkg: Package) {
   return (pkg.getPackageMetadata().warnings ?? []).filter((w) =>
      w.code?.startsWith("build-plan-"),
   );
}

describe("a package whose build plan could not be derived", () => {
   it("warns, naming the file and the cause", async () => {
      failPlans("bare.malloy: could not read its sources");
      const pkg = await load();
      expect(pkg.isBuildPlanUnavailable()).toBe(true);
      expect(planWarnings(pkg)).toEqual([
         {
            model: "bare.malloy",
            code: "build-plan-unavailable",
            message: expect.stringContaining(
               "bare.malloy: could not read its sources",
            ),
            severity: "error",
         },
      ]);
   });

   it("names no file when the failure is no one file's, and shows no server path or secret", async () => {
      const outside = path.join(os.homedir(), "elsewhere", "lake.duckdb");
      failPlans(
         `cannot read ${path.join(dir, "lake.duckdb")} or ${outside} ` +
            "with postgresql://reader:hunter2@db/x",
      );
      const [warning, ...rest] = planWarnings(await load());
      expect(rest).toEqual([]);
      expect(warning.model).toBeUndefined();
      expect(warning.message).not.toContain(dir);
      expect(warning.message).not.toContain(outside);
      expect(warning.message).not.toContain("hunter2");
   });

   it("names the file when a DuckDB crash's text is withheld", async () => {
      const answers: unknown[] = [];
      // The worker's own code, here in this process, so that its planner can crash.
      spyOn(PackageLoadPool.prototype, "makeSaves").mockImplementation(
         async ({ job, read }) => {
            const answer = await makeWholeSaves(job as SavesJob, read as never);
            answers.push(answer.storedTables?.facts);
            return answer;
         },
      );
      spyOn(StoredTablesPlanner.prototype, "add").mockImplementation(
         async function (this: StoredTablesPlanner, { modelPath }) {
            this.diagnostics.push({
               code: "plan_failed_on_model",
               level: "error",
               message: "The build plan could not be derived",
               fields: { modelPath },
            });
            throw new Error("INTERNAL Error: value 'secret' at /srv/x");
         },
      );
      const [warning] = planWarnings(await load());
      expect(warning.model).toBe("bare.malloy");
      expect(warning.message).not.toContain("secret");
      expect(answers).not.toEqual([]);
      // It would stay in the version's file.
      expect(JSON.stringify(answers)).not.toContain("secret");
   });

   it("stops warning once a reload plans its tables", async () => {
      failPlans("bare.malloy: could not read its sources");
      const { pkg, reload } = await serve();
      expect(planWarnings(pkg)).toHaveLength(1);
      mock.restore();
      const again = await reload();
      expect(again.isBuildPlanUnavailable()).toBe(false);
      expect(planWarnings(again)).toEqual([]);
   });

   it("keeps the cause while a reload fails", async () => {
      failPlans("bare.malloy: could not read its sources");
      const { pkg, reload } = await serve();
      const before = planWarnings(pkg);
      expect(before).toHaveLength(1);
      mock.restore();
      spyOn(PackageLoadPool.prototype, "makeSaves").mockRejectedValue(
         new Error("the worker stopped"),
      );
      await expectRefused(reload(), /the worker stopped/);
      expect(planWarnings(pkg)).toEqual(before);
   });

   it("tells a published version to publish again, and a package to reload", async () => {
      failPlans("bare.malloy: could not read its sources");
      const [unversioned] = planWarnings(await load());
      expect(unversioned.message).toContain("reload the package");
      expect(unversioned.message).not.toContain("new version");
      const [version] = planWarnings(await load(dir, "1.0.0"));
      expect(version.message).toContain("publish a new version");
      expect(version.message).not.toContain("reload");
   });

   it("quotes nothing, and names only a published file, when the package has a surface", async () => {
      const temp = writeTempPackage(
         {
            "good.malloy": STORED,
            "index.malloy": `import "good.malloy"\nexport { good }\n`,
         },
         { name: "shop", manifest: { name: "shop" } },
      );
      try {
         for (const [error, model] of [
            ["good.malloy: secret_rule is not a field", undefined],
            ["index.malloy: good.malloy has no secret_rule", "index.malloy"],
            ["secret_rule of good.malloy failed", undefined],
         ] as const) {
            failPlans(error);
            const [warning, ...rest] = planWarnings(await load(temp.dir));
            mock.restore();
            expect(rest).toEqual([]);
            expect(warning.model).toBe(model);
            expect(warning.severity).toBe("error");
            expect(warning.message).toContain("server log");
            expect(warning.message).not.toContain("good.malloy");
            expect(warning.message).not.toContain("secret_rule");
         }
      } finally {
         temp.cleanup();
      }
   });
});

/** A text of these over the warehouse of a {@link heldServer}. */
const ofWarehouse = (text: string) =>
   text
      .replace("lake.table('t')", "warehouse.table('orders')")
      .replace("group_by: k ", "group_by: region ");

describe("a package whose build plan leaves a model file out", () => {
   // Through the real load worker: no mocked plan.
   for (const hidden of [false, true]) {
      it(`plans the rest of a version with a refused model file, quoting nothing of it${hidden ? " when index.malloy does not publish it" : ""}`, async () => {
         const temp = writeTempPackage(
            {
               "good.malloy": ofWarehouse(STORED),
               "broken.malloy": ofWarehouse(REFUSED),
               ...(hidden
                  ? {
                       "index.malloy": `import "good.malloy"\nexport { good }\n`,
                    }
                  : {}),
            },
            { name: "shop", manifest: { name: "shop", version: "1.0.0" } },
         );
         const stand = await heldServer();
         try {
            const { loaded: pkg } = await stand.server.environment
               .getVersionService()!
               .publish(
                  "shop",
                  (staging) =>
                     fs.promises.cp(temp.dir, staging, { recursive: true }),
                  {
                     sourceLocation: temp.dir,
                     promotion: "on-publish",
                     accepted: true,
                  },
               );
            expect(pkg.getInputFindings().map((f) => f.code)).toEqual([
               "load-model-refused",
            ]);
            expect(pkg.isBuildPlanUnavailable()).toBe(false);
            const plan = pkg.getBuildPlan();
            expect(Object.values(plan.sources).map((s) => s.name)).toEqual([
               "good",
            ]);
            expect(
               plan.omittedFiles?.map((o) => [
                  path.basename(new URL(o.file).pathname),
                  o.reason,
               ]),
            ).toEqual([
               ["broken.malloy", "model_refused"],
               ["broken.malloy.persist-view.malloy", "model_refused"],
               ["broken.malloy.preaggregate.malloy", "model_refused"],
            ]);
            const [warning, ...rest] = planWarnings(pkg);
            expect(rest).toEqual([]);
            expect(warning).toMatchObject({
               code: "build-plan-incomplete",
               severity: "warn",
            });
            expect(warning.model).toBeUndefined();
            expect(warning.message).toContain("inputFindings");
            expect(warning.message).toContain("new version");
            expect(warning.message).not.toContain("broken");
            expect(warning.message).not.toContain("no_such_field");
            expect(warning.message).not.toContain("secret_rule");
         } finally {
            await stand.close();
            temp.cleanup();
         }
      });
   }
});

it("a file whose stored tables could not be planned is named, when the package publishes it", async () => {
   // `by_role` reads a given that the file's generated build model does not have,
   // which `joins` needs to compile.
   const files = {
      "good.malloy": STORED,
      "bad.malloy": `##! experimental.givens
given: role :: string
source: raw is lake.table('t') extend { primary_key: k }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: s is raw extend { measure: total is k.sum() }
#(materialize)
source: by_role is raw -> { where: $role = 'a'; group_by: k }
#(materialize)
source: joins is raw extend { join_one: s on k = s.k } -> { group_by: k; aggregate: m is s.total }
`,
   };
   for (const curated of [false, true]) {
      const temp = writeTempPackage(
         curated
            ? {
                 ...files,
                 "index.malloy": `import "good.malloy"\nexport { good }\n`,
              }
            : files,
         { name: "shop", manifest: { name: "shop" } },
      );
      try {
         const pkg = await load(temp.dir);
         expect(
            Object.values(pkg.getBuildPlan().sources).map((s) => s.name),
         ).toEqual(["good"]);
         const [warning, ...rest] = planWarnings(pkg);
         expect(rest).toEqual([]);
         expect(warning).toMatchObject({
            code: "build-plan-incomplete",
            severity: "warn",
         });
         expect(warning.message).toContain("409 SOURCE_REFUSED");
         expect(warning.message).toContain("reload the package");
         expect(warning.model).toBe(curated ? undefined : "bad.malloy");
         expect(warning.message.includes("bad.malloy")).toBe(!curated);
      } finally {
         temp.cleanup();
      }
   }
});

it("a file without the persistence pragma costs no source its plan", async () => {
   const pkg = await load();
   expect(planWarnings(pkg)).toEqual([]);
   expect(
      Object.values(pkg.getBuildPlan().sources)
         .map((s) => s.name)
         .sort(),
   ).toEqual(["bare", "good"]);
});
