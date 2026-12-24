// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A store written by an earlier release may hold two environments whose names
 * differ only in letter case (`Prod` and `prod`), which a config could
 * declare until 0.29.0 refused it at boot; they are registered as spelled
 * (SD-Q1). On a case-insensitive file system (macOS's and Windows's defaults) the two
 * share one folder, so deleting one would remove the other's files and
 * leave it registered with its folder gone. The delete is refused, 409
 * `ENVIRONMENT_FOLDER_SHARED`, with nothing removed. On a case-sensitive
 * file system the two folders are apart, and the delete goes ahead.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { PUBLISHER_CONFIG_NAME } from "../../constants";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { EnvironmentStore } from "./environment_store";
import { parseEnvironmentName } from "../core/identity";

let root: string;
let serverRoot: string;
let store: EnvironmentStore;
let restoreSettings: () => void;

/** Whether `dir`'s file system tells `X` from `x`. */
function caseInsensitive(dir: string): boolean {
   const probe = path.join(dir, "CaseProbe");
   fs.writeFileSync(probe, "");
   try {
      return fs.existsSync(path.join(dir, "caseprobe"));
   } finally {
      fs.rmSync(probe);
   }
}

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-delete-shared-folder-")),
   );
   serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   for (const name of ["a", "b"]) {
      writePackageFiles(
         path.join(serverRoot, name),
         { "model.malloy": "source: one is duckdb.sql('SELECT 1 AS x')\n" },
         { manifest: { name, version: "1.0.0" } },
      );
   }
   fs.writeFileSync(
      path.join(serverRoot, PUBLISHER_CONFIG_NAME),
      JSON.stringify({
         environments: [
            { name: "Prod", packages: [{ name: "a", location: "./a" }] },
         ],
      }),
   );
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   // `prod` as a store from an earlier release restores it: through the
   // boot's path, which a create's case check does not run on.
   await store.addEnvironment(
      {
         name: "prod",
         packages: [{ name: "b", location: path.join(serverRoot, "b") }],
         connections: [],
      } as never,
      true,
   );
});

afterEach(async () => {
   for (const env of store.getLoadedEnvironments()) {
      await env.closeAllConnections().catch(() => undefined);
   }
   await store.storageManager.close().catch(() => undefined);
   restoreSettings();
   fs.rmSync(root, { recursive: true, force: true });
});

const names = () =>
   store
      .getLoadedEnvironments()
      .map((e) => e.getEnvironmentName())
      .sort();

describe("deleting one of two environments whose names differ only in case", () => {
   it("is refused when they share a folder, and removes nothing; else it goes ahead", async () => {
      expect(names()).toEqual(["Prod", "prod"]);
      const folder = path.join(serverRoot, "publisher_data", "Prod");
      const shared = caseInsensitive(serverRoot);
      if (!shared) {
         // Apart on a case-sensitive file system: nothing is at risk.
         await store.deleteEnvironment("prod");
         expect(names()).toEqual(["Prod"]);
         expect(fs.existsSync(folder)).toBe(true);
         return;
      }
      const before = fs.readdirSync(folder).sort();
      const refused = await store
         .deleteEnvironment("prod")
         .catch((error: unknown) => error);
      expect(refused).toMatchObject({
         reason: "ENVIRONMENT_FOLDER_SHARED",
         status: 409,
      });
      expect(String((refused as Error).message)).toContain("Prod");
      // Both are still registered and served, and the folder is untouched.
      expect(names()).toEqual(["Prod", "prod"]);
      expect(fs.readdirSync(folder).sort()).toEqual(before);
      for (const name of ["Prod", "prod"]) {
         const environment = await store.getEnvironment(
            parseEnvironmentName(name),
            false,
         );
         expect(environment.deleting).toBe(false);
      }
      expect(
         await store.storageManager
            .getRepository()
            .getEnvironmentByName("prod"),
      ).not.toBeNull();
   });
});

describe("deleting an environment whose folder holds, or lies inside, another's", () => {
   it("is refused either way, and removes nothing", async () => {
      await store.addEnvironment({ name: "outer", connections: [] } as never);
      await store.addEnvironment({ name: "inner", connections: [] } as never);
      const data = path.join(serverRoot, "publisher_data");
      const outerFolder = path.join(data, "outer");
      // inner's folder made one inside outer's, as a link in its path can.
      const nested = path.join(outerFolder, "nested");
      fs.mkdirSync(nested);
      fs.writeFileSync(path.join(nested, "keep.txt"), "inner's");
      fs.rmSync(path.join(data, "inner"), { recursive: true, force: true });
      fs.symlinkSync(nested, path.join(data, "inner"));

      for (const [name, how] of [
         ["outer", "holds"],
         ["inner", "lies inside"],
      ] as const) {
         const refused = await store
            .deleteEnvironment(name)
            .catch((error: unknown) => error);
         expect(refused).toMatchObject({
            reason: "ENVIRONMENT_FOLDER_SHARED",
            status: 409,
         });
         expect(String((refused as Error).message)).toContain(how);
      }
      expect(fs.readFileSync(path.join(nested, "keep.txt"), "utf8")).toBe(
         "inner's",
      );
      expect(names()).toEqual(expect.arrayContaining(["inner", "outer"]));
   });
});
