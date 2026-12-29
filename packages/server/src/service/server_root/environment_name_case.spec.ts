// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// An environment's directory is named after it, so two names that differ only
// in letter case resolve to one directory on a case-insensitive file system
// (macOS, Windows), and share its files. A create refuses such a name with
// 409 `ENVIRONMENT_NAME_CASE_CONFLICT`, as a publish refuses a package name
// with `PACKAGE_NAME_CASE_CONFLICT`, and a config declaring such a pair fails
// the boot.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { internalErrorToHttpError, PackageVersionError } from "../../errors";
import { logger } from "../../logger";
import {
   assertNoCaseVariantEnvironment,
   caseVariantOf,
} from "../../path_safety";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { parseEnvironmentName } from "../core/identity";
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

   it("is refused as a 409 ENVIRONMENT_NAME_CASE_CONFLICT", () => {
      const error = refusalOf(() =>
         assertNoCaseVariantEnvironment("sales", ["Sales"]),
      );
      expect(error).toBeInstanceOf(PackageVersionError);
      expect((error as PackageVersionError).reason).toBe(
         "ENVIRONMENT_NAME_CASE_CONFLICT",
      );
      expect(internalErrorToHttpError(error, { log: false }).status).toBe(409);
      expect(error.message).toContain('"Sales"');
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
      const error = await store
         .addEnvironment({ name: "sales", packages: [], connections: [] })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect((error as PackageVersionError).reason).toBe(
         "ENVIRONMENT_NAME_CASE_CONFLICT",
      );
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

describe("a boot whose config declares two names that differ only in case", () => {
   let server: DomainServer | undefined;
   afterEach(async () => {
      await server?.close();
      server = undefined;
   });

   it("fails, naming both spellings, and loads neither", async () => {
      server = await bootDomainServer([
         { name: "Sales", packages: ["a"] },
         { name: "sales", packages: ["b"] },
      ]);
      const initError = server.store.getInitError();
      expect(initError).toContain("two environments");
      expect(initError).toContain("Sales and sales");
      expect(initError).toContain("Remove or rename one");
      expect(server.store.getLoadedEnvironments()).toEqual([]);
   });
});

describe("a GET that first loads a configured environment", () => {
   let server: DomainServer | undefined;
   afterEach(async () => {
      await server?.close();
      server = undefined;
   });

   it("is refused with 409 when its name differs only in case from a served one", async () => {
      server = await bootDomainServer([{ name: "Sales", packages: ["a"] }]);
      await server.settle();
      // The config gains a case variant after the boot, which read it.
      const configPath = path.join(
         server.store.serverRootPath,
         "publisher.config.json",
      );
      const config = JSON.parse(fs.readFileSync(configPath, "utf8"));
      config.environments.push({
         ...config.environments[0],
         name: "sales",
      });
      fs.writeFileSync(configPath, JSON.stringify(config));
      const error = await server.store
         .getEnvironment(parseEnvironmentName("sales"), false)
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect((error as PackageVersionError).reason).toBe(
         "ENVIRONMENT_NAME_CASE_CONFLICT",
      );
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(409);
      expect(
         server.store
            .getLoadedEnvironments()
            .map((environment) => environment.getEnvironmentName()),
      ).toEqual(["Sales"]);
   });
});

describe("a boot whose store holds two names that differ only in case", () => {
   it("serves both, with a store_environment_name_case_variant warning", async () => {
      const server = path.join(root, "server");
      fs.mkdirSync(server);
      const restore = installSettings({ env: {}, cwd: server }).restore;
      const close = async (store: EnvironmentStore) => {
         for (const environment of store.getLoadedEnvironments()) {
            await environment.closeAllConnections();
         }
         await (
            store as unknown as { storageManager: { close(): Promise<void> } }
         ).storageManager.close();
      };
      try {
         const first = startedStore(new EnvironmentStore(server));
         await first.finishedInitialization;
         await first.addEnvironment({
            name: "Sales",
            packages: [],
            connections: [],
         });
         // As an earlier release's config pair left it: through the boot's
         // path, which the create's case check does not run on.
         await first.addEnvironment(
            { name: "sales", packages: [], connections: [] },
            true,
         );
         await close(first);

         const warnings: unknown[][] = [];
         const warn = logger.warn;
         logger.warn = ((...args: unknown[]) => {
            warnings.push(args);
            return logger;
         }) as typeof logger.warn;
         let second: EnvironmentStore;
         try {
            second = startedStore(new EnvironmentStore(server));
            await second.finishedInitialization;
         } finally {
            logger.warn = warn;
         }
         const coded = warnings.filter(
            (args) =>
               (args[1] as { code?: string } | undefined)?.code ===
               "store_environment_name_case_variant",
         );
         expect(coded).toHaveLength(1);
         const message = String(coded[0][0]);
         expect(message).toContain("Sales and sales");
         expect(message).toContain(
            "Delete one of the two by its exact name (DELETE /api/v0/environments/<name>), and publish it again under another name if it is needed.",
         );
         expect(message).not.toContain("--init");
         expect(second.getInitError()).toBeNull();
         expect(
            second
               .getLoadedEnvironments()
               .map((environment) => environment.getEnvironmentName())
               .sort(),
         ).toEqual(["Sales", "sales"]);
         await close(second);
      } finally {
         restore();
      }
   });
});

function refusalOf(fn: () => void): Error {
   try {
      fn();
   } catch (error) {
      return error as Error;
   }
   throw new Error("expected a refusal");
}
