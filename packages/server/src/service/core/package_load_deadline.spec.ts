// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Package } from "../package/package";
import {
   ConnectionPoolExhaustedError,
   internalErrorToHttpError,
   PackageLoadTimeoutError,
   ServiceUnavailableError,
} from "../../errors";
import { logger } from "../../logger";
import { settings } from "../../settings";
import { installSettings, withSettings } from "../../test_helpers/settings_env";
import { isTransientDatabaseError } from "../../transient_database_errors";
import { codesOfLines } from "./annotations/annotation_reader";
import {
   setTransientRetryPolicyForTesting,
   TransientRetries,
} from "../package/transient_retry";
import {
   commitLoad,
   enterLoadPhase,
   loadDispatchHandle,
   logLoadFailure,
   noteLoadFailure,
   runExclusiveUnlessAborted,
   MAX_TIMER_MS,
   scheduleAt,
   packageLoadSignal,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "./package_load_deadline";
import { loadOutcomeOrThrow } from "../package/package_load_gates";
import {
   currentSessionScope,
   inMetadataLane,
   waitDeadlineOf,
} from "../sessions/scope";
import { SessionBroker } from "../sessions/broker";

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

/** A request load (a publish, a reload): its deadline runs from its arrival, now. */
function requestLoad<T>(
   packageName: string,
   fn: () => Promise<T>,
   options: Parameters<typeof withPackageLoadDeadline>[2] = {},
): Promise<T> {
   return withPackageLoadDeadline(packageName, fn, {
      startedAt: performance.now(),
      ...options,
   });
}

describe("withPackageLoadDeadline", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      }));
   });
   afterEach(() => restore());

   it("cancels the load at the deadline with a 504 naming the phase it was in and the setting", async () => {
      const failure = await requestLoad("sales", async () => {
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

   it("answers a load cancelled while it finished as cancelled, not as done", async () => {
      // A dry run's cleanup outlasts the deadline, then completes normally.
      const failure = await requestLoad("sales", async () => {
         enterLoadPhase("discovering reports");
         await sleep(250);
         return "preview";
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      // One that committed first is done, whatever happens after.
      await expect(
         requestLoad("sales", async () => {
            commitLoad();
            await sleep(250);
            return "committed";
         }),
      ).resolves.toBe("committed");
   });

   it("stops lending its wait cutoff once it commits, and once it ends", async () => {
      let scope: ReturnType<typeof currentSessionScope>;
      await requestLoad("sales", async () => {
         scope = currentSessionScope();
         expect(waitDeadlineOf(scope)).toBeDefined();
         commitLoad();
         // A retry a committed load scheduled waits on its own bound.
         expect(waitDeadlineOf(scope)).toBeUndefined();
         return "committed";
      });
      let ended: ReturnType<typeof currentSessionScope>;
      await requestLoad("sales", async () => {
         ended = currentSessionScope();
         expect(waitDeadlineOf(ended)).toBeDefined();
      });
      expect(waitDeadlineOf(ended!)).toBeUndefined();
   });

   it("answers a load's own failure, though the deadline passes during its cleanup", async () => {
      const invalid = new Error("publisher.json is not valid JSON");
      const failure = await requestLoad("sales", async () => {
         try {
            throw invalid;
         } catch (error) {
            noteLoadFailure(error);
            // Its cleanup outlasts the deadline.
            await sleep(250);
            throw error;
         }
      }).catch((error: unknown) => error);
      expect(failure).toBe(invalid);
   });

   it("answers why it stopped, not the error a cancelled step failed with", async () => {
      const failure = await requestLoad("sales", async () => {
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
      await requestLoad("sales", async () => {
         const signal = packageLoadSignal();
         expect(signal).toBeDefined();
         expect(currentSessionScope()?.signal).toBe(signal);
         await inMetadataLane("schema", async () => {
            expect(currentSessionScope()?.lane).toBe("metadata");
            expect(currentSessionScope()?.signal).toBe(signal);
         });
      });
   });

   it("lets the load's catalog read wait for a session until the load's deadline, not sessions.waitMs", async () => {
      const { restore: restoreLonger } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "5000" },
      });
      const broker = new SessionBroker(() => ({
         queryPoolSize: 1,
         buildPoolSize: 1,
         total: 64,
         waitMs: 50,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const catalog = broker.register<object>({
         role: "catalog",
         groupKey: "g",
         connectionName: "pg",
         reuse: true,
         driver: {
            open: async () => ({}),
            reset: async () => undefined,
            lend: async () => undefined,
            cancel: async () => undefined,
            close: () => undefined,
            broken: () => false,
            isRefusal: () => false,
         },
      });
      // Every lease taken, released in `finally` (a release is idempotent),
      // so a failed assertion never leaves close() waiting on one.
      const leases: { release(): void }[] = [];
      const take = async (path: string) => {
         const lease = await catalog.acquire("metadata", path);
         leases.push(lease);
         return lease;
      };
      try {
         // The catalog connection's one session, held past sessions.waitMs.
         const held = await take("schema");
         const started = performance.now();
         setTimeout(() => held.release(), 250);
         const read = await requestLoad("sales", () =>
            inMetadataLane("load", () => take("load")),
         );
         expect(performance.now() - started).toBeGreaterThanOrEqual(200);
         read.release();
         // An interactive read, outside any load, still answers at waitMs.
         const again = await take("schema");
         const interactive = await take("schema").catch((e: unknown) => e);
         expect(interactive).toBeInstanceOf(ConnectionPoolExhaustedError);
         again.release();
      } finally {
         for (const lease of leases) lease.release();
         try {
            await catalog.close();
         } finally {
            restoreLonger();
         }
      }
   });

   it("shares one deadline across nested entries, measured from the outermost's start", async () => {
      // A 1 s deadline and phases with 400 ms on either side of it, so no
      // scheduling pause moves the answer. From the outer start it passes
      // in the nested "waiting" phase (0.6 s to 1.4 s); measured from the
      // nested start instead, it would pass in "compiling" (at 1.6 s).
      restore();
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "1000" },
      }));
      const failure = await requestLoad("sales", async () => {
         const outer = packageLoadSignal();
         await sleep(600);
         await requestLoad("sales", async () => {
            expect(packageLoadSignal()).toBe(outer);
            enterLoadPhase("waiting for the package lock");
            await sleep(800);
            enterLoadPhase("compiling");
            await sleep(2000);
         });
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe(
         "waiting for the package lock",
      );
   });

   it("stops applying once the load commits, and refuses a commit after the deadline", async () => {
      await expect(
         requestLoad("sales", async () => {
            commitLoad();
            await sleep(200);
            // A load begun after the commit (a bind's recompile) has its own.
            expect(packageLoadSignal()).toBeUndefined();
            return "committed";
         }),
      ).resolves.toBe("committed");

      let committed = false;
      const failure = await requestLoad("sales", async () => {
         await sleep(200);
         commitLoad();
         committed = true;
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(committed).toBe(false);
   });

   it("answers a load that finished past its deadline, before its timer ran, as late", async () => {
      // Started 150 ms ago against a 100 ms deadline; it finishes with no
      // macrotask in between, so the timer has not fired.
      const failure = await withPackageLoadDeadline(
         "sales",
         async () => "preview",
         { startedAt: performance.now() - 150 },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
   });

   it("refuses a commit past its deadline though the timer has not fired yet", async () => {
      // Started 150 ms ago against a 100 ms deadline: the timer is due, but
      // no macrotask has run it before the commit.
      let committed = false;
      const failure = await withPackageLoadDeadline(
         "sales",
         async () => {
            commitLoad();
            committed = true;
         },
         { startedAt: performance.now() - 150 },
      ).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(committed).toBe(false);
   });

   it("cancels the load when its client disconnects, with the disconnect's reason", async () => {
      const disconnect = new AbortController();
      const gone = new Error("client disconnected");
      const loading = requestLoad(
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

   it("starts no work under a lock granted just as the load was cancelled", async () => {
      const disconnect = new AbortController();
      let ran = false;
      let released = false;
      // The grant settles the wait, then the cancel lands, before the waiter
      // resumes to run its work.
      const mutex = {
         acquire: () =>
            ({
               then(resolve: (release: () => void) => void) {
                  resolve(() => (released = true));
                  disconnect.abort(new Error("client disconnected"));
               },
            }) as unknown as Promise<() => void>,
      };
      await requestLoad(
         "sales",
         () =>
            runExclusiveUnlessAborted(
               mutex,
               "waiting for the package lock",
               async () => {
                  ran = true;
               },
            ),
         { disconnect: disconnect.signal },
      ).catch(() => undefined);
      expect(ran).toBe(false);
      expect(released).toBe(true);
   });

   it("releases a lock acquired after the load stopped waiting for it", async () => {
      let grant!: (release: () => void) => void;
      const acquiring = new Promise<() => void>((r) => (grant = r));
      let released = false;
      const failure = await requestLoad("sales", () =>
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

   it("starts a load nobody waits on only when a worker takes its job", async () => {
      // Waits before the dispatch (the lock, the queue) do not count.
      await expect(
         withPackageLoadDeadline("sales", async () => {
            enterLoadPhase("waiting for a package-load worker");
            await sleep(250);
            const dispatched = loadDispatchHandle()!;
            const deadlineAt = dispatched();
            expect(deadlineAt).toBeGreaterThan(performance.now() + 50);
            enterLoadPhase("discovering reports");
            return "loaded";
         }),
      ).resolves.toBe("loaded");
      // From the dispatch on, it is bounded like any load.
      const failure = await withPackageLoadDeadline("sales", async () => {
         loadDispatchHandle()!();
         await sleep(250);
         enterLoadPhase("discovering reports");
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).toBe("compiling");
   });

   it("does not start the compile of a load whose deadline passed before a worker took it", async () => {
      // Started 150 ms ago against a 100 ms deadline; no timer has run yet.
      let phaseSeen: string | undefined;
      const failure = await withPackageLoadDeadline(
         "sales",
         async () => {
            const dispatched = loadDispatchHandle()!;
            dispatched();
            phaseSeen = packageLoadSignal()?.aborted ? "late" : "compiling";
            enterLoadPhase("discovering reports");
         },
         { startedAt: performance.now() - 150 },
      ).catch((error: unknown) => error);
      expect(phaseSeen).toBe("late");
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as PackageLoadTimeoutError).phase).not.toBe("compiling");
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

describe("logLoadFailure", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      }));
   });
   afterEach(() => restore());

   /** The level `logLoadFailure` logs at inside a load stopped by `stop`. */
   async function levelOf(
      stop: (disconnect: AbortController) => void,
   ): Promise<string[]> {
      const levels: string[] = [];
      const spies = (["error", "warn", "info"] as const).map((level) =>
         spyOn(logger, level).mockImplementation(((message: string) => {
            if (message.startsWith("Error loading package")) {
               levels.push(level);
            }
            return logger;
         }) as never),
      );
      const disconnect = new AbortController();
      try {
         await withPackageLoadDeadline(
            "pkg",
            async () => {
               stop(disconnect);
               await sleep(200);
               try {
                  enterLoadPhase("compiling");
               } catch (error) {
                  logLoadFailure("Error loading package pkg", { error });
                  throw error;
               }
            },
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).catch(() => undefined);
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
      return levels;
   }

   it("logs a load its client cancelled at info, one past its deadline at warn, never at error", async () => {
      expect(
         await levelOf((d) => d.abort(new Error("client disconnected"))),
      ).toEqual(["info"]);
      expect(await levelOf(() => undefined)).toEqual(["warn"]);
   });

   it("logs a load that failed for its own reason before its client left at error", async () => {
      const levels: string[] = [];
      const spies = (["error", "warn", "info"] as const).map((level) =>
         spyOn(logger, level).mockImplementation(((message: string) => {
            if (message.startsWith("Error loading package")) {
               levels.push(level);
            }
            return logger;
         }) as never),
      );
      const disconnect = new AbortController();
      try {
         await withPackageLoadDeadline(
            "pkg",
            async () => {
               const failure = new Error("the manifest is invalid");
               noteLoadFailure(failure);
               // The client goes during the failure's cleanup.
               disconnect.abort(new Error("client disconnected"));
               logLoadFailure("Error loading package pkg", { error: failure });
               throw failure;
            },
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).catch(() => undefined);
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
      expect(levels).toEqual(["error"]);
   });

   it("logs any other failed load at error, as before", () => {
      const levels: string[] = [];
      const spy = spyOn(logger, "error").mockImplementation((() => {
         levels.push("error");
         return logger;
      }) as never);
      try {
         logLoadFailure("Error loading package pkg", { error: "boom" });
      } finally {
         spy.mockRestore();
      }
      expect(levels).toEqual(["error"]);
   });
});

describe("work a load schedules for later", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "200" },
      }));
      setTransientRetryPolicyForTesting({ firstDelayMs: 300, maxDelayMs: 300 });
   });
   afterEach(() => {
      setTransientRetryPolicyForTesting(undefined);
      restore();
   });

   it("runs a first load's transient retry past the failed load's deadline under a fresh one, not killed at once", async () => {
      const retries = new TransientRetries((s) => s);
      let retried!: (seen: {
         inherited: AbortSignal | undefined;
         sessionSignal: AbortSignal | undefined;
         deadlineAt: number | undefined;
         dispatchedAt: number;
         result: unknown;
      }) => void;
      const retry = new Promise<Parameters<typeof retried>[0]>(
         (r) => (retried = r),
      );
      let failedLoad: AbortSignal | undefined;
      // The first load fails transiently within its 200 ms; the retry runs
      // 300 ms later, past that deadline.
      await withPackageLoadDeadline(
         "pkg",
         async () => {
            failedLoad = packageLoadSignal();
            retries.failed("load:pkg", new Error("53300"), () => {
               const inherited = packageLoadSignal();
               const sessionSignal = currentSessionScope()?.signal;
               let deadlineAt: number | undefined;
               let dispatchedAt = 0;
               void withPackageLoadDeadline("pkg", async () => {
                  dispatchedAt = performance.now();
                  deadlineAt = loadDispatchHandle()!();
                  await sleep(50);
                  enterLoadPhase("discovering reports");
                  return "loaded";
               }).then(
                  (result) =>
                     retried({
                        inherited,
                        sessionSignal,
                        deadlineAt,
                        dispatchedAt,
                        result,
                     }),
                  (result) =>
                     retried({
                        inherited,
                        sessionSignal,
                        deadlineAt,
                        dispatchedAt,
                        result,
                     }),
               );
            });
            throw new Error("53300");
         },
         { startedAt: performance.now() },
      ).catch(() => undefined);
      const seen = await retry;
      retries.close();
      expect(seen.inherited).toBeUndefined();
      expect(seen.sessionSignal).toBeUndefined();
      expect(seen.result).toBe("loaded");
      // A fresh deadline, counted from the retry's own dispatch, not the
      // failed load's (whose deadline passed before the retry started).
      expect(seen.deadlineAt!).toBeGreaterThanOrEqual(seen.dispatchedAt + 200);
      expect(failedLoad).toBeDefined();
   });

   it("does not hand a cancelled load's signal to a timer it set", async () => {
      let seen: { load?: AbortSignal; session?: AbortSignal } | undefined;
      await withPackageLoadDeadline(
         "pkg",
         async () => {
            setTimeout(() => {
               seen = {
                  load: packageLoadSignal(),
                  session: currentSessionScope()?.signal,
               };
            }, 300);
            await sleep(250);
            enterLoadPhase("compiling");
         },
         { startedAt: performance.now() },
      ).catch(() => undefined);
      await sleep(100);
      // The load has ended: its deadline and phase checks no longer apply.
      expect(seen).toBeDefined();
      expect(seen!.load).toBeUndefined();
   });
});

describe("a deadline longer than a timer takes", () => {
   it("is scheduled in steps a timer takes, never one longer", () => {
      const delays: number[] = [];
      const recorder = ((_fn: () => void, ms: number) => {
         delays.push(ms);
         return 0 as unknown as ReturnType<typeof setTimeout>;
      }) as unknown as typeof setTimeout;
      scheduleAt(
         performance.now() + 2_592_000_000,
         () => undefined,
         () => undefined,
         recorder,
      );
      expect(delays).toHaveLength(1);
      expect(delays[0]).toBe(MAX_TIMER_MS);
   });

   it("is not cut to an instant, as an overlong timer would be", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "2592000000" },
      });
      try {
         await expect(
            requestLoad("sales", async () => {
               await sleep(50);
               enterLoadPhase("compiling");
               return "loaded";
            }),
         ).resolves.toBe("loaded");
      } finally {
         restore();
      }
   });
});

describe("a package's inventory walk", () => {
   it("stops at a cancel and answers it, not an unreadable tree", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "inventory-"));
      try {
         for (let i = 0; i < 20; i++) {
            fs.writeFileSync(path.join(dir, `m${i}.malloy`), "// x\n");
         }
         const treeInventory = (
            Package as unknown as {
               treeInventory(
                  packagePath: string,
               ): Promise<Map<string, string> | undefined>;
            }
         ).treeInventory.bind(Package);
         const disconnect = new AbortController();
         const gone = new Error("client disconnected");
         let walk: string | undefined;
         await withPackageLoadDeadline(
            "pkg",
            async () => {
               disconnect.abort(gone);
               // What the walk itself answers, apart from the wrapper's.
               walk = await treeInventory(dir).then(
                  () => "read whole",
                  (error: unknown) => (error === gone ? "stopped" : "failed"),
               );
            },
            { disconnect: disconnect.signal, startedAt: performance.now() },
         ).catch(() => undefined);
         expect(walk).toBe("stopped");
         // Outside a load it is read whole.
         expect(await treeInventory(dir)).toBeInstanceOf(Map);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
