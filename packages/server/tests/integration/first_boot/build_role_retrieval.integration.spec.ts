// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `role: build` process serves no query, so nothing would read a retrieval
 * index it built: a package load there builds none, where `serve` does.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { buildApp } from "../../../src/main_server";
import { RetrievalService } from "../../../src/retrieval/service";
import { Settings } from "../../../src/settings";
import { installSettings } from "../../../src/test_helpers/settings_env";

type Hooked = {
   environmentStore: {
      hooks: {
         packageLoaded:
            | null
            | ((environmentName: string, pkg: unknown) => void);
      };
      finishedInitialization: Promise<unknown>;
      storageManager: { close(): Promise<void> };
   };
};

async function indexedWhen(role: "serve" | "build"): Promise<number> {
   const { restore } = installSettings({
      env: { PUBLISHER_ROLE: role, PUBLISHER_ADMIN_API_ENABLED: "false" },
   });
   let closing = async (): Promise<void> => undefined;
   const indexed = spyOn(
      RetrievalService.prototype,
      "onPackageLoaded",
   ).mockImplementation(() => undefined);
   try {
      const built = (await buildApp(Settings.current())) as unknown as Hooked;
      closing = async () => {
         // Closed once its start has finished, which the hook's work awaits.
         await built.environmentStore.finishedInitialization.catch(
            () => undefined,
         );
         await built.environmentStore.storageManager.close();
      };
      const hook = built.environmentStore.hooks.packageLoaded;
      expect(hook).not.toBeNull();
      hook!("env", { getPackageName: () => "pkg" });
      return indexed.mock.calls.length;
   } finally {
      await closing();
      indexed.mockRestore();
      restore();
   }
}

describe("package load, by role", () => {
   it("builds a retrieval index in a serve process", async () => {
      expect(await indexedWhen("serve")).toBe(1);
   });

   it("builds none in a build process", async () => {
      expect(await indexedWhen("build")).toBe(0);
   });
});
