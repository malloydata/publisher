// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import * as os from "os";

import * as fs from "fs";
import * as path from "path";
import {
   backgroundWorkInFlight,
   trackBackgroundWork,
   trackBackgroundWorkAfter,
} from "./background_work";
import { Environment } from "../environment/environment";
import { EnvironmentStore } from "../server_root/environment_store";
import { PackageLoadTracker } from "../package/package_lifecycle";
import { Package } from "../package/package";
import { logger } from "../../logger";

describe("trackBackgroundWorkAfter", () => {
   it("counts the work once it starts after its gate, until it settles, and runs nothing when the gate fails", async () => {
      const before = backgroundWorkInFlight();
      let open!: () => void;
      const gate = new Promise<void>((resolve) => (open = resolve));
      let finish!: () => void;
      let started = false;
      trackBackgroundWorkAfter(gate, () => {
         started = true;
         return new Promise<void>((resolve) => (finish = resolve));
      });
      await Promise.resolve();
      expect(started).toBe(false);
      expect(backgroundWorkInFlight()).toBe(before);
      open();
      await gate;
      await Promise.resolve();
      expect(started).toBe(true);
      expect(backgroundWorkInFlight()).toBe(before + 1);
      finish();
      await new Promise((r) => setTimeout(r, 0));
      expect(backgroundWorkInFlight()).toBe(before);

      let ran = false;
      trackBackgroundWorkAfter(Promise.reject(new Error("init failed")), () => {
         ran = true;
         return Promise.resolve();
      });
      await new Promise((r) => setTimeout(r, 0));
      expect(ran).toBe(false);
   });

   it("logs a failure of the work by its code, not its message or stack", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const secret = "postgres://user:hunter2@db/x";
         trackBackgroundWorkAfter(Promise.resolve(), () =>
            Promise.reject(
               Object.assign(new Error(`could not open ${secret}`), {
                  code: "ECONNREFUSED",
               }),
            ),
         );
         await new Promise((r) => setTimeout(r, 0));
         const call = (warn.mock.calls as unknown as unknown[][]).find(
            ([message]) => message === "Background work failed",
         );
         expect(call?.[1]).toEqual({ code: "ECONNREFUSED" });
         expect(JSON.stringify(warn.mock.calls)).not.toContain("hunter2");
      } finally {
         warn.mockRestore();
      }
   });

   it("is how main_server.ts spawns every reclaim that waits for initialization", () => {
      const source = fs.readFileSync(
         path.join(import.meta.dir, "../../boot/main_server.ts"),
         "utf-8",
      );
      // A bare spawn after initialization is not counted for the memory
      // governor; every reclaim goes through the tracked spawn instead.
      expect(source).not.toMatch(
         /void\s+environmentStore\.finishedInitialization\.then\(/,
      );
      expect(source).toContain(
         "trackBackgroundWorkAfter(environmentStore.finishedInitialization",
      );
   });
});

describe("trackBackgroundWork", () => {
   it("counts work from its start until it settles, resolved or rejected", async () => {
      const before = backgroundWorkInFlight();
      let finish!: () => void;
      let fail!: (err: Error) => void;
      const ok = trackBackgroundWork(
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      const bad = trackBackgroundWork(
         () => new Promise<void>((_, reject) => (fail = reject)),
      );
      expect(backgroundWorkInFlight()).toBe(before + 2);
      finish();
      await ok;
      expect(backgroundWorkInFlight()).toBe(before + 1);
      fail(new Error("boom"));
      await expect(bad).rejects.toThrow("boom");
      expect(backgroundWorkInFlight()).toBe(before);
   });

   it("counts a package's container check until it settles, past a bounded request's wait", async () => {
      const before = backgroundWorkInFlight();
      let finish!: (derived: boolean) => void;
      const seen: number[] = [];
      const fakePackage = {
         packageName: "pkg",
         containerCheck: () =>
            new Promise<boolean>((resolve) => {
               seen.push(backgroundWorkInFlight());
               finish = resolve;
            }),
      };
      const answered = Package.prototype.replanIfContainersAppeared.call(
         fakePackage as unknown as Package,
         { waitMs: 1 },
      );
      await expect(answered).rejects.toThrow("is being re-derived");
      // The request stopped waiting; the check runs on, still counted.
      expect(seen).toEqual([before + 1]);
      expect(backgroundWorkInFlight()).toBe(before + 1);
      finish(false);
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(backgroundWorkInFlight()).toBe(before);
   });

   it("counts an environment's add, from its packages' download through its load", async () => {
      const store = new EnvironmentStore(os.tmpdir());
      const before = backgroundWorkInFlight();
      let during = -1;
      spyOn(
         store as unknown as {
            addEnvironmentUncounted: () => Promise<unknown>;
         },
         "addEnvironmentUncounted",
      ).mockImplementation(async () => {
         during = backgroundWorkInFlight();
         return undefined;
      });
      await store.addEnvironment({ name: "env" });
      expect(during).toBe(before + 1);
      expect(backgroundWorkInFlight()).toBe(before);
   });

   it("counts a package load until it settles, even once its environment is gone from the store", async () => {
      const store = new EnvironmentStore(os.tmpdir());
      const before = store.packageLoadsInFlight();
      let finish!: () => void;
      const host = {
         connectionGeneration: 0,
         loadsInFlight: new PackageLoadTracker(),
      };
      const trackPackageLoad = (
         Environment.prototype as unknown as {
            trackPackageLoad: (
               name: string,
               fn: () => Promise<undefined>,
            ) => Promise<undefined>;
         }
      ).trackPackageLoad;
      const loading = trackPackageLoad.call(
         host,
         "pkg",
         () =>
            new Promise<undefined>(
               (resolve) => (finish = () => resolve(undefined)),
            ),
      );
      // The store holds no environment at all: the load is still counted.
      expect(store.packageLoadsInFlight()).toBe(before + 1);
      finish();
      await loading;
      expect(store.packageLoadsInFlight()).toBe(before);
   });
});
