// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An environment whose folder is also another's through a link, or holds it,
 * or lies inside it, is not deleted: 409 `ENVIRONMENT_FOLDER_SHARED`, with
 * nothing removed. Two that share a folder only because their names differ in
 * letter case are environment_delete_case_twin.spec.ts's.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

let root: string;
let serverRoot: string;
let store: EnvironmentStore;
let restoreSettings: () => void;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "env-delete-shared-folder-")),
   );
   serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   restoreSettings = installSettings({ cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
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

describe("deleting an environment whose folder is a link to another's", () => {
   it("is refused, and removes nothing", async () => {
      await store.addEnvironment({ name: "one", connections: [] } as never);
      await store.addEnvironment({ name: "two", connections: [] } as never);
      const data = path.join(serverRoot, "publisher_data");
      fs.writeFileSync(path.join(data, "one", "keep.txt"), "one's");
      fs.rmSync(path.join(data, "two"), { recursive: true, force: true });
      fs.symlinkSync(path.join(data, "one"), path.join(data, "two"));
      for (const name of ["one", "two"]) {
         const refused = await store
            .deleteEnvironment(name)
            .catch((error: unknown) => error);
         expect(refused).toMatchObject({
            reason: "ENVIRONMENT_FOLDER_SHARED",
            status: 409,
         });
         expect(String((refused as Error).message)).toContain("is also");
      }
      expect(fs.readFileSync(path.join(data, "one", "keep.txt"), "utf8")).toBe(
         "one's",
      );
      expect(names()).toEqual(["one", "two"]);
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
