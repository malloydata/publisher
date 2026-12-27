// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { EnvironmentStore } from "./environment_store";
import { observePackageStates } from "./package_state_metrics";
import { resetInstrumentsForTesting } from "../../telemetry";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName, parsePackageName } from "../core/identity";

/**
 * `publisher_packages{state="serving"}` counts the published versions an
 * environment holds in memory, not only unversioned copies (#2752): every
 * publish is a version, so a gauge that read only the unversioned map read 0
 * on every server.
 */

const ENV = "org";

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;
let harness: MetricsHarness;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "package-gauge-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   harness = await startMetricsHarness();
   resetInstrumentsForTesting();
});

afterEach(async () => {
   if (store) {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      const internals = store as unknown as {
         storageManager: { close(): Promise<void> };
      };
      await internals.storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   await harness.shutdown();
   resetInstrumentsForTesting();
   fs.rmSync(root, { recursive: true, force: true });
});

function source(name: string): string {
   const dir = path.join(root, "sources", name);
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
      },
      { manifest: { name, version: "1.0.0" } },
   );
   return dir;
}

describe("publisher_packages for published versions", () => {
   it("counts each loaded version as serving, and drops a deleted one", async () => {
      fs.writeFileSync(
         path.join(root, "server", "publisher.config.json"),
         JSON.stringify({
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [
                     { name: "sales", location: source("sales") },
                     { name: "stock", location: source("stock") },
                  ],
                  connections: [],
               },
            ],
         }),
      );
      restoreSettings = installSettings({
         env: {},
         cwd: path.join(root, "server"),
      }).restore;
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      observePackageStates(store);

      const environment = await store.getEnvironment(
         parseEnvironmentName(ENV),
         false,
      );
      for (const name of ["sales", "stock"]) {
         const served = await environment.getPackage(
            parsePackageName(name),
            false,
         );
         expect(served.getVersionId()).toBe("1.0.0");
      }
      const serving = () =>
         harness.collectCounter("publisher_packages", { state: "serving" });

      expect(await serving()).toBe(2);

      await environment.deletePackage("stock");
      expect(await serving()).toBe(1);
   });
});
