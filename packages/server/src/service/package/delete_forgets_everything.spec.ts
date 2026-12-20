// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { peekVersionSlot } from "../../test_helpers/version_slot_state";
import type { Environment } from "../environment/environment";
import { EnvironmentStore } from "../server_root/environment_store";
import { parseEnvironmentName } from "../core/identity";
import type { Package } from "./package";
import { setTransientRetryPolicyForTesting } from "./transient_retry";
import type { VersionService } from "../versions/version_service";

/**
 * A delete forgets everything it held of what it deleted (docs/design/
 * server-domain.md SD-I12): a version's delete and a whole package's alike,
 * timers included, so nothing of the deleted version runs or is reported
 * after it, and a version published again under its id starts afresh.
 */

const GOOD = `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`;

let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;

afterEach(async () => {
   setTransientRetryPolicyForTesting(undefined);
   if (store) {
      for (const environment of store.getLoadedEnvironments()) {
         await environment.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   if (root) fs.rmSync(root, { recursive: true, force: true });
});

function source(name: string, version: string): string {
   const dir = path.join(root, "sources", `${name}-${version}`);
   fs.rmSync(dir, { recursive: true, force: true });
   writePackageFiles(
      dir,
      { "model.malloy": GOOD },
      { manifest: { name, description: `${name} package`, version } },
   );
   return dir;
}

async function boot(): Promise<Environment> {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "delete-forgets-")),
   );
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({
         frozenConfig: false,
         environments: [
            {
               name: "org",
               packages: [
                  { name: "anchor", location: source("anchor", "1.0.0") },
               ],
               connections: [],
            },
         ],
      }),
   );
   restoreSettings = installSettings({ env: {}, cwd: serverRoot }).restore;
   store = startedStore(new EnvironmentStore(serverRoot));
   await store.finishedInitialization;
   return store.getEnvironment(parseEnvironmentName("org"), false);
}

async function publish(environment: Environment, version: string) {
   const dir = source("sales", version);
   await (environment.getVersionService() as VersionService<Package>).publish(
      "sales",
      (staging) => fs.promises.cp(dir, staging, { recursive: true }),
      { sourceLocation: dir, promotion: "on-publish" },
   );
}

interface Retries {
   failed(key: string, error: unknown, retry: () => void): void;
   pending(key: string): boolean;
   get(key: string): unknown;
}

const retriesOf = (environment: Environment) =>
   (environment as unknown as { transientRetries: Retries }).transientRetries;

describe("a whole package's delete", () => {
   it("stops its versions' transient retries at once: none runs after it, none is pending", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      // Retried soon, final only much later.
      setTransientRetryPolicyForTesting({
         firstDelayMs: 100,
         maxDelayMs: 100,
         windowMs: 60_000,
      });
      const key = JSON.stringify(["rebind", "sales", "1.0.0"]);
      let retried = 0;
      retriesOf(environment).failed(
         key,
         new Error("too many clients already"),
         () => retried++,
      );
      expect(retriesOf(environment).pending(key)).toBe(true);

      await environment.deletePackage("sales");

      expect(retriesOf(environment).pending(key)).toBe(false);
      await new Promise((resolve) => setTimeout(resolve, 400));
      expect(retried).toBe(0);
      expect(peekVersionSlot(environment, "sales", "1.0.0")).toBeUndefined();
   });

   it("drops its versions' final transient failures at once, not at the next /status read", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      // Every transient failure is final at once.
      setTransientRetryPolicyForTesting({ windowMs: 0 });
      const key = JSON.stringify(["bind", "sales", "1.0.0"]);
      retriesOf(environment).failed(
         key,
         new Error("too many clients already"),
         () => {},
      );
      expect(retriesOf(environment).get(key)).toBeDefined();

      await environment.deletePackage("sales");

      expect(retriesOf(environment).get(key)).toBeUndefined();
   });

   it("forgets a version's bind attempts and carried re-check backoff with it", async () => {
      const environment = await boot();
      await publish(environment, "1.0.0");
      const slotOf = () => peekVersionSlot(environment, "sales", "1.0.0");
      // What a failed bind and a timed re-check leave on the version.
      const slot = slotOf()!;
      slot.bindAttempts.set(
         JSON.stringify(["bind", "sales", "1.0.0"]),
         "s3://m.json",
      );
      slot.inputs.refusedCarried = 3;

      await environment.deletePackage("sales");

      const after = slotOf();
      expect(after?.bindAttempts.size ?? 0).toBe(0);
      expect(after?.inputs.refusedCarried).toBeUndefined();
   });
});
