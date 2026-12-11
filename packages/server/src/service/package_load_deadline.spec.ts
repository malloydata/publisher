// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   internalErrorToHttpError,
   PackageLoadTimeoutError,
   ServiceUnavailableError,
} from "../errors";
import { settings } from "../settings";
import { installSettings, withSettings } from "../test_helpers/settings_env";
import { isTransientDatabaseError } from "../transient_database_errors";
import { codesOfLines } from "./annotation_reader";
import {
   commitLoad,
   enterLoadPhase,
   packageLoadSignal,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "./package_load_deadline";
import { loadOutcomeOrThrow } from "./package_load_gates";
import { currentSessionScope, inMetadataLane } from "./sessions/scope";

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("packageLoad.timeoutMs", () => {
   it("defaults to twice packageLoad.jobTimeoutMs, the longest a load's compile could already run", () => {
      expect(
         withSettings({}, () => settings.get("packageLoad.timeoutMs")),
      ).toBe(240_000);
      expect(
         withSettings({ env: { PACKAGE_LOAD_JOB_TIMEOUT_MS: "5000" } }, () =>
            settings.get("packageLoad.timeoutMs"),
         ),
      ).toBe(10_000);
      expect(
         withSettings(
            {
               env: {
                  PACKAGE_LOAD_JOB_TIMEOUT_MS: "5000",
                  PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "7000",
               },
            },
            () => settings.get("packageLoad.timeoutMs"),
         ),
      ).toBe(7000);
   });
});

describe("withPackageLoadDeadline", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      }));
   });
   afterEach(() => restore());

   it("cancels the load at the deadline with a 504 naming the phase it was in and the setting", async () => {
      const failure = await withPackageLoadDeadline("sales", async () => {
         enterLoadPhase("discovering reports");
         await sleep(300);
         enterLoadPhase("checking the load gates");
         return "loaded";
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      const error = failure as PackageLoadTimeoutError;
      expect(error.phase).toBe("discovering reports");
      expect(error.setting).toBe("packageLoad.timeoutMs");
      expect(error.message).toContain("packageLoad.timeoutMs (100 ms)");
      expect(error.message).toContain("discovering reports");
      const answered = internalErrorToHttpError(error, { log: false });
      expect(answered.status).toBe(504);
      expect(answered.json.reason).toBe("PACKAGE_LOAD_TIMEOUT");
      expect(answered.headers?.["Retry-After"]).toBeUndefined();
      // A boot or watch load's loadErrors entry carries it as its code.
      expect(codesOfLines(error.message)).toEqual(["package-load-timeout"]);
      // Never retried in the background as a database's transient refusal.
      expect(isTransientDatabaseError(error)).toBe(false);
   });

   it("answers why it stopped, not the error a cancelled step failed with", async () => {
      const failure = await withPackageLoadDeadline("sales", async () => {
         enterLoadPhase("compiling");
         const signal = packageLoadSignal()!;
         await new Promise((_, reject) =>
            signal.addEventListener("abort", () =>
               reject(new Error("canceling statement due to user request")),
            ),
         );
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe("compiling");
   });

   it("runs the load's statements under its signal, the metadata lane's included", async () => {
      await withPackageLoadDeadline("sales", async () => {
         const signal = packageLoadSignal();
         expect(signal).toBeDefined();
         expect(currentSessionScope()?.signal).toBe(signal);
         await inMetadataLane("schema", async () => {
            expect(currentSessionScope()?.lane).toBe("metadata");
            expect(currentSessionScope()?.signal).toBe(signal);
         });
      });
   });

   it("shares one deadline across nested entries, measured from the outermost's start", async () => {
      const startedAt = performance.now() - 80;
      const failure = await withPackageLoadDeadline(
         "sales",
         async () => {
            const outer = packageLoadSignal();
            await withPackageLoadDeadline("sales", async () => {
               expect(packageLoadSignal()).toBe(outer);
               enterLoadPhase("waiting for the package lock");
               await sleep(200);
               enterLoadPhase("compiling");
            });
         },
         { startedAt },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "waiting for the package lock",
      );
   });

   it("stops applying once the load commits, and refuses a commit after the deadline", async () => {
      await expect(
         withPackageLoadDeadline("sales", async () => {
            commitLoad();
            await sleep(200);
            // A load begun after the commit (a bind's recompile) has its own.
            expect(packageLoadSignal()).toBeUndefined();
            return "committed";
         }),
      ).resolves.toBe("committed");

      let committed = false;
      const failure = await withPackageLoadDeadline("sales", async () => {
         await sleep(200);
         commitLoad();
         committed = true;
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(committed).toBe(false);
   });

   it("cancels the load when its client disconnects, with the disconnect's reason", async () => {
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const loading = withPackageLoadDeadline(
         "sales",
         async () => {
            enterLoadPhase("fetching the package");
            await sleep(60);
            enterLoadPhase("compiling");
         },
         { disconnect: disconnect.signal },
      );
      disconnect.abort(gone);
      await expect(loading).rejects.toBe(gone);
   });

   it("releases a lock acquired after the load stopped waiting for it", async () => {
      let grant!: (release: () => void) => void;
      const acquiring = new Promise<() => void>((r) => (grant = r));
      let released = false;
      const failure = await withPackageLoadDeadline("sales", () =>
         waitUnlessAborted("waiting for the package lock", acquiring, (late) =>
            late(),
         ),
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "waiting for the package lock",
      );
      grant(() => (released = true));
      await sleep(0);
      expect(released).toBe(true);
   });

   it("is passed through the pool's 503 rewrap, as the 504 it is", async () => {
      const timeout = new PackageLoadTimeoutError(
         "sales",
         "compiling",
         "packageLoad.jobTimeoutMs",
         240_000,
      );
      await expect(loadOutcomeOrThrow(Promise.reject(timeout))).rejects.toBe(
         timeout,
      );
      await expect(
         loadOutcomeOrThrow(Promise.reject(new Error("worker exited"))),
      ).rejects.toBeInstanceOf(ServiceUnavailableError);
   });
});
