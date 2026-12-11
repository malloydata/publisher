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
} from "../package_load_deadline";
import { VersionCache } from "./version_cache";

describe("a shared version load", () => {
   it("keeps running for the other callers when the caller that started it is cancelled", async () => {
      let loadSignal: AbortSignal | undefined;
      const cache = new VersionCache<string>({
         load: async () => {
            // A load that stops when the package load it runs under is
            // cancelled, as a real one does at its next phase.
            loadSignal = packageLoadSignal();
            await new Promise<void>((resolve, reject) => {
               const timer = setTimeout(resolve, 200);
               loadSignal?.addEventListener("abort", () => {
                  clearTimeout(timer);
                  reject(loadSignal!.reason);
               });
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
      await new Promise((r) => setTimeout(r, 50));
      disconnect.abort(gone);
      await expect(starter).rejects.toBe(gone);
      await expect(joiner).resolves.toBe("1.0.0 loaded");
      // It ran under no caller's load.
      expect(loadSignal).toBeUndefined();
      expect(cache.isLoaded("pkg", "1.0.0")).toBe(true);
   });
});
