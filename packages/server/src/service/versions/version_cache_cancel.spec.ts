// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's load is shared by every caller that asks while it runs, so no
 * one caller's cancel (its deadline, its client gone) stops it: that caller
 * stops waiting, and the others get the version.
 */
import { describe, expect, it } from "bun:test";
import {
   packageLoadSignal,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { PackageLoadTimeoutError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { VersionCache } from "./version_cache";

describe("a shared version load", () => {
   it("keeps running for the other callers when the caller that started it is cancelled", async () => {
      // No timer orders the steps: the load waits on `finish`, which the test
      // calls once the starter is cancelled. Real sleeps (a 50 ms cancel
      // racing a 200 ms load) stalled for minutes on a Windows release gate
      // and could also cancel after the load had finished.
      let loadSignal: AbortSignal | undefined;
      let started!: () => void;
      const loadStarted = new Promise<void>((r) => (started = r));
      let finish!: () => void;
      const cache = new VersionCache<string>({
         load: async () => {
            // A load that stops when the package load it runs under is
            // cancelled, as a real one does at its next phase.
            loadSignal = packageLoadSignal();
            await new Promise<void>((resolve, reject) => {
               finish = resolve;
               loadSignal?.addEventListener("abort", () =>
                  reject(loadSignal!.reason),
               );
               started();
            });
            return "1.0.0 loaded";
         },
         release: () => undefined,
      });
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      // A reload request starts the load; a plain read joins it.
      const starter = withPackageLoadDeadline(
         "pkg",
         () => cache.get("pkg", "1.0.0"),
         { disconnect: disconnect.signal, startedAt: performance.now() },
      );
      const joiner = cache.get("pkg", "1.0.0");
      await loadStarted;
      disconnect.abort(gone);
      await expect(starter).rejects.toBe(gone);
      // The starter gave up while the load still runs; it then finishes.
      expect(cache.isLoaded("pkg", "1.0.0")).toBe(false);
      finish();
      await expect(joiner).resolves.toBe("1.0.0 loaded");
      // It ran under a load of its own, which the starter's cancel left alone.
      expect(loadSignal).toBeDefined();
      expect(loadSignal!.aborted).toBe(false);
      expect(cache.isLoaded("pkg", "1.0.0")).toBe(true);
   });

   it("runs under a deadline of its own from its start, so a restore that stalls before the compile is cancelled", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "200" },
      });
      try {
         let restoreSignal: AbortSignal | undefined;
         const cache = new VersionCache<string>({
            // A restore of the version's missing files that never finishes
            // on its own: only the load's deadline ends it.
            load: async () => {
               restoreSignal = packageLoadSignal();
               await new Promise<void>((_, reject) =>
                  restoreSignal?.addEventListener("abort", () =>
                     reject(restoreSignal!.reason),
                  ),
               );
               return "never";
            },
            release: () => undefined,
         });
         const failure = await cache
            .get("pkg", "1.0.0")
            .catch((error: unknown) => error);
         expect(restoreSignal).toBeDefined();
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      } finally {
         restore();
      }
   });

   it("releases a version its load returned after the deadline refused it", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      });
      try {
         const released: string[] = [];
         const cache = new VersionCache<string>({
            // Finishes past its deadline, ignoring the cancel, as a load
            // whose last step does not observe it.
            load: async () => {
               await new Promise((r) => setTimeout(r, 250));
               return "1.0.0 loaded";
            },
            release: (_pkg, versionId, value) =>
               released.push(`${versionId}: ${value}`),
         });
         const failure = await cache
            .get("pkg", "1.0.0")
            .catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect(released).toEqual(["1.0.0: 1.0.0 loaded"]);
         expect(cache.isLoaded("pkg", "1.0.0")).toBe(false);
      } finally {
         restore();
      }
   });

   it("names what a load the deadline refused stored and keeps, in place of nothing committed", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      });
      try {
         const cache = new VersionCache<string>({
            // Stores its captured contract, then finishes past its deadline.
            load: async () => {
               await new Promise((r) => setTimeout(r, 250));
               return "1.0.0 captured";
            },
            release: () => undefined,
            retainedOnRefusal: (_pkg, versionId, value) =>
               value === "1.0.0 captured"
                  ? `version ${versionId}'s input contract, captured by this load, was stored before the deadline passed, and stays`
                  : undefined,
         });
         const failure = await cache
            .get("pkg", "1.0.0")
            .catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         const timeout = failure as PackageLoadTimeoutError;
         expect(timeout.retained).toBe(
            "version 1.0.0's input contract, captured by this load, was stored before the deadline passed, and stays",
         );
         expect(timeout.message).toContain(
            "the load was cancelled and nothing else was committed, but version 1.0.0's input contract, captured by this load, was stored before the deadline passed, and stays.",
         );
         expect(timeout.message).not.toContain("and nothing was committed");
      } finally {
         restore();
      }
   });
});
