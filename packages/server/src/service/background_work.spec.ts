// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import * as os from "os";

import { backgroundWorkInFlight, trackBackgroundWork } from "./background_work";
import { Environment } from "./environment";
import { EnvironmentStore } from "./environment_store";
import { PackageLoadTracker } from "./package_lifecycle";
import { Package } from "./package";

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
         settleStatusSnapshot: () => undefined,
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
