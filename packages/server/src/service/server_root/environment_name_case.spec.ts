// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// An environment's directory is named after it, so two names that differ only
// in letter case resolve to one directory on a case-insensitive file system
// (macOS, Windows), and share its files. A create refuses such a name; a
// configured pair, which loads today on a case-sensitive file system, still
// loads, with a warning.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { getProcessedPublisherConfig } from "../../config";
import { PUBLISHER_CONFIG_NAME } from "../../constants";
import { BadRequestError } from "../../errors";
import { logger } from "../../logger";
import {
   assertNoCaseVariantEnvironment,
   caseVariantOf,
} from "../../path_safety";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { EnvironmentStore } from "./environment_store";

let root: string;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "environment-name-case-")),
   );
});

afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
});

describe("caseVariantOf", () => {
   it("names an existing name that differs only in case", () => {
      expect(caseVariantOf("sales", ["Sales", "ops"])).toBe("Sales");
      expect(caseVariantOf("SALES", ["sales"])).toBe("sales");
   });

   it("names none for the same name or a different one", () => {
      expect(caseVariantOf("sales", ["sales"])).toBeUndefined();
      expect(caseVariantOf("sales", ["sales-eu", "ops"])).toBeUndefined();
   });

   it("is refused as a bad request", () => {
      expect(() => assertNoCaseVariantEnvironment("sales", ["Sales"])).toThrow(
         BadRequestError,
      );
      expect(() =>
         assertNoCaseVariantEnvironment("sales", ["sales"]),
      ).not.toThrow();
   });
});

describe("creating an environment", () => {
   let store: EnvironmentStore;
   let restoreSettings: () => void;

   beforeEach(async () => {
      const server = path.join(root, "server");
      fs.mkdirSync(server);
      restoreSettings = installSettings({ env: {}, cwd: server }).restore;
      store = startedStore(new EnvironmentStore(server));
      await store.finishedInitialization;
   });

   afterEach(async () => {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      restoreSettings();
   });

   it("refuses a name that differs only in case from an existing one", async () => {
      await store.addEnvironment({
         name: "Sales",
         packages: [],
         connections: [],
      });
      await expect(
         store.addEnvironment({ name: "sales", packages: [], connections: [] }),
      ).rejects.toThrow(BadRequestError);
      expect(
         store
            .getLoadedEnvironments()
            .map((environment) => environment.getEnvironmentName()),
      ).toEqual(["Sales"]);
   });

   it("still updates an environment posted again under its own name", async () => {
      await store.addEnvironment({
         name: "Sales",
         packages: [],
         connections: [],
      });
      await store.addEnvironment({
         name: "Sales",
         packages: [],
         connections: [],
      });
      expect(store.getLoadedEnvironments()).toHaveLength(1);
   });
});

describe("a configured pair of names that differ only in case", () => {
   it("both load, with a warning", () => {
      fs.writeFileSync(
         path.join(root, PUBLISHER_CONFIG_NAME),
         JSON.stringify({
            environments: [
               { name: "Sales", packages: [{ name: "a", location: "./a" }] },
               { name: "sales", packages: [{ name: "b", location: "./b" }] },
            ],
         }),
      );
      const warnings: unknown[][] = [];
      const warn = logger.warn;
      logger.warn = ((...args: unknown[]) => {
         warnings.push(args);
         return logger;
      }) as typeof logger.warn;
      try {
         const config = getProcessedPublisherConfig(root);
         expect(config.environments.map((env) => env.name)).toEqual([
            "Sales",
            "sales",
         ]);
      } finally {
         logger.warn = warn;
      }
      expect(
         warnings.filter(
            (args) =>
               (args[1] as { code?: string } | undefined)?.code ===
               "ENVIRONMENT_NAME_CASE_VARIANT",
         ),
      ).toHaveLength(1);
   });
});
