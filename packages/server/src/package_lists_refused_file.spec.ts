// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A version already accepted, one of whose model files no longer compiles,
// serves the rest, and every package list says it failed. The file is one its
// `index.malloy` does not publish, so no list, and no stored result, names or
// quotes it. A real package, registry and compile.

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { readPackageCatalog } from "./mcp/package_catalog";
import { registerListPackagesTool } from "./mcp/tools/list_packages_tool";
import { parsePackageName } from "./service/core/identity";
import { Environment } from "./service/environment/environment";
import type { VersionContractStore } from "./storage/DatabaseInterface";
import { writePackageFiles } from "./test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "./test_helpers/temp_storage";

const ENV_ID = "env-1";
const HIDDEN = "internal_margins.malloy";
const OK = 'source: margins is duckdb.sql("select 1 as a")\n';
const BROKEN = `source: margins is duckdb.sql("select 1 as a") extend {
   dimension: secret_rate is no_such_field * 0.37
}
`;
const LEAKS = /internal_margins|margins|secret_rate|no_such_field|0\.37/;

let storage: Awaited<ReturnType<typeof openTempStorage>>;
const envs: Environment[] = [];

async function boot(): Promise<Environment> {
   const env = await Environment.create("testEnv", storage.envPath, []);
   env.bindVersions(storage.repo, ENV_ID, {
      downloaderFor: (_packageName, location) => (stagingPath) =>
         fs.promises.cp(location, stagingPath, { recursive: true }),
      contracts: storage.repo as unknown as VersionContractStore,
   });
   envs.push(env);
   return env;
}

beforeEach(async () => {
   storage = await openTempStorage("package-lists-refused-", {
      id: ENV_ID,
      name: "testEnv",
   });
});

afterEach(async () => {
   for (const env of envs.splice(0)) await env.closeAllConnections();
   await disposeTempStorage(storage);
});

it("no package list names or quotes a refused file the package hides", async () => {
   const location = path.join(storage.root, "sources", "1.0.0");
   writePackageFiles(
      location,
      {
         "index.malloy": 'import { ok } from "good.malloy"\nexport { ok }\n',
         "good.malloy": 'source: ok is duckdb.sql("select 1 as a")\n',
         [HIDDEN]: OK,
      },
      { manifest: { name: "pkg", version: "1.0.0" } },
   );
   const first = await boot();
   const { version } = await first
      .getVersionService()!
      .publish(
         "pkg",
         (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
         { sourceLocation: location, promotion: "on-publish" },
      );
   fs.writeFileSync(
      path.join(storage.envPath, "pkg", version.dirName, HIDDEN),
      BROKEN,
   );

   const env = await boot();
   const pkg = await env.getPackage(parsePackageName("pkg"), false);
   expect(pkg.getModel("good.malloy")).toBeDefined();

   const store = {
      listEnvironments: async () => [{ name: "testEnv" }],
      getEnvironment: async () => env,
   };
   let listPackages: (() => Promise<unknown>) | undefined;
   registerListPackagesTool(
      {
         registerTool: (
            _name: string,
            _config: unknown,
            handler: typeof listPackages,
         ) => {
            listPackages = handler;
         },
      } as never,
      store as never,
   );
   const answers = {
      packages: await env.packageEntries(),
      environment: (await env.serialize()).packages,
      list_packages: await listPackages!(),
      get_context: await readPackageCatalog(store as never),
      stored: await storage.db.all(
         "SELECT last_compile_result, last_compile_error FROM versions",
      ),
   };
   for (const [list, answer] of Object.entries(answers)) {
      const text = JSON.stringify(answer);
      expect({ list, failed: text.includes("load-model-refused") }).toEqual({
         list,
         failed: true,
      });
      expect(text).not.toMatch(LEAKS);
   }
   expect(answers.packages[0]!.lastCompile).toMatchObject({
      result: "failed",
      error: { codes: ["load-model-refused"] },
   });
});
