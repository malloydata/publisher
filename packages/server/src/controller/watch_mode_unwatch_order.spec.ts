// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `unwatch` waits for a watch setup in flight. It used to close the watcher
 * at once, so a setup still resolving its environment started a watcher
 * after `unwatch` had returned, and watch mode stayed on.
 */
import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { WatchModeController } from "./watch-mode.controller";

describe("unwatch during a watch setup", () => {
   let dir: string | undefined;
   let controller: WatchModeController | undefined;

   afterEach(async () => {
      await controller?.unwatch();
      if (dir) fs.rmSync(dir, { recursive: true, force: true });
      controller = undefined;
      dir = undefined;
   });

   it("stops the watcher the setup starts", async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "unwatch-order-"));
      const envDir = dir;
      let resolveEnvironment!: () => void;
      const environmentResolved = new Promise<void>(
         (resolve) => (resolveEnvironment = resolve),
      );
      controller = new WatchModeController(
         fakeOf<PackageLookup & { readonly serverRootPath: string }>({
            serverRootPath: envDir,
            getEnvironment: async () => {
               await environmentResolved;
               return {
                  getEnvironmentPath: () => envDir,
                  getLiveRoots: () => new Map(),
                  getLoadedPackages: () => [],
               };
            },
         } as never),
      );

      const watching = controller.ensureWatching("env");
      await new Promise((r) => setTimeout(r, 10));
      const unwatching = controller.unwatch();
      resolveEnvironment();
      await watching;
      await unwatching;

      expect(controller.isWatching("env")).toBe(false);
      expect(controller.watcher).toBeNull();
   });
});
