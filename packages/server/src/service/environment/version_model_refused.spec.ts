// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which loads refuse a model file rather than fail (docs/inputs.md, §5,
 * decided item 27), through a real Environment and its version registry: a
 * publish is strict and fails on a file that does not compile; the load of
 * a version already accepted, with no copy of it loaded (here, a restart),
 * refuses the file with MODEL_REFUSED and serves the rest.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { ModelRefusedError } from "../../errors";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "./environment";
import { parsePackageName } from "../core/identity";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { installSettings } from "../../test_helpers/settings_env";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";

const ENV_ID = "env-1";
const GOOD = `source: ok is duckdb.sql("select 1 as a")\n`;
const BROKEN = `source: bad is duckdb.sql("select 1 as a") extend {
   dimension: x is no_such_field
}
`;

describe("a version whose model file does not compile", () => {
   usePackageLoadPool();
   let storage: Awaited<ReturnType<typeof openTempStorage>>;
   const envs: Environment[] = [];
   let restoreSettings: () => void;

   async function boot(): Promise<Environment> {
      const env = await Environment.create("testEnv", storage.envPath, []);
      env.bindVersions(storage.repo, ENV_ID, {
         downloaderFor: (_packageName, location) => (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
      });
      envs.push(env);
      return env;
   }

   async function publish(env: Environment, files: Record<string, string>) {
      const location = path.join(storage.root, "sources", "1.0.0");
      writePackageFiles(location, files, {
         manifest: { name: "pkg", version: "1.0.0" },
      });
      return env
         .getVersionService()!
         .publish(
            "pkg",
            (stagingPath) =>
               fs.promises.cp(location, stagingPath, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
   }

   beforeEach(async () => {
      restoreSettings = installSettings({ env: {} }).restore;
      storage = await openTempStorage("publisher-model-refused-", {
         id: ENV_ID,
         name: "testEnv",
      });
   });

   afterEach(async () => {
      for (const env of envs.splice(0)) {
         await env.closeAllConnections().catch(() => {});
      }
      restoreSettings();
      await disposeTempStorage(storage);
   });

   it("fails its publish", async () => {
      const env = await boot();
      await expect(
         publish(env, { "good.malloy": GOOD, "broken.malloy": BROKEN }),
      ).rejects.toThrow(/no_such_field/);
   });

   it("is refused, and the rest serves, when a restart loads it", async () => {
      const first = await boot();
      const published = await publish(first, {
         "good.malloy": GOOD,
         "broken.malloy": GOOD.replace("ok", "bad"),
      });
      // The accepted version's file no longer compiles on this server (a
      // Malloy upgrade, say): written into its folder, then a restart.
      const folder = path.join(
         storage.envPath,
         "pkg",
         published.version.dirName,
      );
      fs.writeFileSync(path.join(folder, "broken.malloy"), BROKEN);
      await first.closeAllConnections();

      const env = await boot();
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const ok = await pkg
         .getModel("good.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: ok -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         });
      expect(ok.compactResult).toEqual([{ a: 1 }]);
      const error = await pkg
         .getModel("broken.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: bad -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         })
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelRefusedError);
      expect((error as ModelRefusedError).finding.code).toBe(
         "load-model-refused",
      );
   });

   it("stays refused through a manifest bind while the file still does not compile", async () => {
      const first = await boot();
      const published = await publish(first, {
         "good.malloy": GOOD,
         "broken.malloy": GOOD.replace("ok", "bad"),
      });
      const folder = path.join(
         storage.envPath,
         "pkg",
         published.version.dirName,
      );
      fs.writeFileSync(path.join(folder, "broken.malloy"), BROKEN);
      await first.closeAllConnections();

      const env = await boot();
      await env.getPackage(parsePackageName("pkg"), false);
      const manifest = path.join(storage.root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            // A database entry: the bind recompiles the package's models.
            entries: {
               x: {
                  sourceEntityId: "x",
                  sourceName: "x",
                  physicalTableName: "x_tbl",
                  connectionName: "duckdb",
                  dataAsOf: new Date().toISOString(),
                  schema: [{ name: "a", type: "number" }],
               },
            },
         }),
      );
      const bound = await env
         .getVersionService()!
         .setManifest("pkg", "1.0.0", manifest);
      const error = await bound
         .getModel("broken.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: bad -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         })
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelRefusedError);
   });

   it("serves again from a versions check, which loads the version and derives its plan with the file", async () => {
      const first = await boot();
      const fixed = GOOD.replace("ok", "bad");
      const published = await publish(first, {
         "good.malloy": GOOD,
         "broken.malloy": fixed,
      });
      const broken = path.join(
         storage.envPath,
         "pkg",
         published.version.dirName,
         "broken.malloy",
      );
      fs.writeFileSync(broken, BROKEN);
      await first.closeAllConnections();

      const env = await boot();
      const refused = await env.getPackage(parsePackageName("pkg"), false);
      expect([...refused.refusedModelPaths()]).toEqual(["broken.malloy"]);
      expect(
         new Set(refused.getBuildPlan()?.omittedFiles?.map((o) => o.reason)),
      ).toEqual(new Set(["model_refused"]));

      fs.writeFileSync(broken, fixed);
      const checked = await env.recheckVersion("pkg", "1.0.0", "route");
      expect(checked).not.toBe(refused);
      expect([...checked.refusedModelPaths()]).toEqual([]);
      expect(checked.getBuildPlan()?.omittedFiles ?? []).toEqual([]);
      const rows = await checked
         .getModel("broken.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: bad -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         });
      expect(rows.compactResult).toEqual([{ a: 1 }]);
   });
});
