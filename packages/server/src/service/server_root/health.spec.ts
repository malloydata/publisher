// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import { EventEmitter } from "events";
import express from "express";
import { readFileSync } from "fs";
import { Server } from "http";
import { join, resolve } from "path";
import request from "supertest";
import { parse } from "yaml";
import { markStoreUnrecoverable } from "../../liveness";
import { logger } from "../../logger";
import { __setPackageLoadPoolForTests } from "../package/load/package_load_pool";
import { reopenChildRunsForTests } from "../ingest/child_transport";
import { PackageMemoryGovernor } from "../package/package_memory_governor";

type Health = typeof import("./health");

// health.ts keeps its state at module level and has no reset, so each test
// imports its own instance (the query string makes a separate module record).
// Draining is one-way; a shared instance would leave every later spec in this
// process unable to mark the server ready.
let instance = 0;
async function freshHealth(): Promise<Health> {
   instance += 1;
   return (await import(`./health?instance=${instance}`)) as Health;
}

/** A bare app with the guard in front, the probes, and two ordinary routes. */
function appFor(
   health: Health,
   options?: Parameters<Health["registerHealthEndpoints"]>[1],
) {
   const app = express();
   app.use(health.drainingGuard);
   health.registerHealthEndpoints(app, options);
   app.get("/api/v0/status", (_req, res) => res.json({ ok: true }));
   app.get("/metrics", (_req, res) => res.send("metrics"));
   return app;
}

async function probes(app: express.Express) {
   const [health, liveness, readiness] = await Promise.all([
      request(app).get("/health"),
      request(app).get("/health/liveness"),
      request(app).get("/health/readiness"),
   ]);
   return {
      health: [health.status, health.body.components?.readinessState?.status],
      liveness: [liveness.status, liveness.body.status],
      readiness: [readiness.status, readiness.body.status],
   };
}

/** A listening server whose close() is recorded. */
function fakeServer(name: string, closed: string[]): Server {
   return {
      listening: true,
      close: (cb: (err?: Error) => void) => {
         closed.push(name);
         cb();
      },
   } as unknown as Server;
}

let calls: string[];
const originalExit = process.exit;

beforeEach(() => {
   calls = [];
   spyOn(logger, "info").mockImplementation(((msg: string) => {
      calls.push(`info:${msg}`);
      return logger;
   }) as never);
   spyOn(logger, "warn").mockImplementation((() => logger) as never);
   spyOn(logger, "error").mockImplementation((() => logger) as never);
   // Closing the real logger would silence every later spec in this process.
   spyOn(logger, "close").mockImplementation((() => {
      calls.push("close");
      return logger;
   }) as never);
   process.exit = ((code?: number) => {
      calls.push(`exit:${code}`);
   }) as never;
   // An interrupt's end re-raises SIGINT on POSIX (exitProcess); never at this process.
   spyOn(process, "kill").mockImplementation(((
      _pid: number,
      signal: string,
   ) => {
      calls.push(`kill:${signal}`);
      return true;
   }) as never);
   spyOn(process, "removeAllListeners").mockImplementation(
      (() => process) as never,
   );
});

afterEach(() => {
   process.exit = originalExit;
   mock.restore();
   // A real shutdown latches the process-wide child gate closed; later specs need it open.
   reopenChildRunsForTests();
});

// Shutdown drains the package-load pool through getPackageLoadPool(), which
// lazily creates the global singleton and leaves it shut down. Later specs in
// this process would inherit a dead pool; reset it so they get a fresh one.
afterAll(async () => {
   await __setPackageLoadPoolForTests(null);
});

describe("strict readiness", () => {
   const failed = {
      environment: "e",
      package: "broken",
      message: "Error(s) compiling model: FILE: a.malloy",
   };
   const stale = {
      environment: "e",
      package: "edited",
      message: "line 1: unexpected end of input",
      stale: true,
      failedAt: "2026-11-18T00:00:00.000Z",
   };

   function strictApp(
      health: Health,
      problems: () => readonly Record<string, unknown>[],
   ) {
      const app = express();
      health.registerHealthEndpoints(app, {
         loadProblems: problems as never,
      });
      return app;
   }

   it("answers 503 naming a package that failed to load, while plain readiness stays 200", async () => {
      const health = await freshHealth();
      health.markReady();
      const app = strictApp(health, () => [failed]);
      const plain = await request(app).get("/health/readiness");
      expect([plain.status, plain.body]).toEqual([200, { status: "UP" }]);
      const res = await request(app).get("/health/readiness?strict=true");
      expect(res.status).toBe(503);
      // Names only: the cause, which can quote model source, stays on /status.
      expect(res.body).toEqual({
         status: "DOWN",
         loadErrors: [{ environment: "e", package: "broken", stale: false }],
         details:
            "GET /api/v0/status names the cause of each under loadErrors.",
      });
      expect(JSON.stringify(res.body)).not.toContain("a.malloy");
   });

   it("answers 503 naming a package serving a stale model", async () => {
      const health = await freshHealth();
      health.markReady();
      const res = await request(strictApp(health, () => [stale])).get(
         "/health/readiness?strict=true",
      );
      expect(res.status).toBe(503);
      expect(res.body.loadErrors).toEqual([
         { environment: "e", package: "edited", stale: true },
      ]);
   });

   it("answers 200 when everything loaded", async () => {
      const health = await freshHealth();
      health.markReady();
      const res = await request(strictApp(health, () => [])).get(
         "/health/readiness?strict=true",
      );
      expect([res.status, res.body]).toEqual([200, { status: "UP" }]);
   });

   it("answers 503 before ready, without reading the problems", async () => {
      const health = await freshHealth();
      let read = false;
      const res = await request(
         strictApp(health, () => {
            read = true;
            return [];
         }),
      ).get("/health/readiness?strict=true");
      expect([res.status, res.body]).toEqual([503, { status: "DOWN" }]);
      expect(read).toBe(false);
   });

   it("strict=false is plain readiness", async () => {
      const health = await freshHealth();
      health.markReady();
      const res = await request(strictApp(health, () => [failed])).get(
         "/health/readiness?strict=false",
      );
      expect(res.status).toBe(200);
   });

   it("refuses a strict value that is not true or false", async () => {
      const health = await freshHealth();
      health.markReady();
      const res = await request(strictApp(health, () => [failed])).get(
         "/health/readiness?strict=1",
      );
      expect(res.status).toBe(400);
      expect(res.body.message).toContain('Invalid strict value "1"');
   });

   it("is plain readiness on a listener that loads no packages", async () => {
      const health = await freshHealth();
      health.markReady();
      const res = await request(appFor(health)).get(
         "/health/readiness?strict=true",
      );
      expect(res.status).toBe(200);
   });
});

describe("operational state and probes", () => {
   it("starts initializing: alive but not ready", async () => {
      const health = await freshHealth();
      expect(health.getOperationalState()).toBe("initializing");
      expect(await probes(appFor(health))).toEqual({
         health: [200, "DOWN"],
         liveness: [200, "UP"],
         readiness: [503, "DOWN"],
      });
   });

   it("markReady moves to serving and the readiness probe passes", async () => {
      const health = await freshHealth();
      health.markReady();
      expect(health.getOperationalState()).toBe("serving");
      expect(await probes(appFor(health))).toEqual({
         health: [200, "UP"],
         liveness: [200, "UP"],
         readiness: [200, "UP"],
      });
   });

   it("markNotReady fails readiness without leaving serving", async () => {
      const health = await freshHealth();
      health.markReady();
      health.markNotReady();
      expect(health.getOperationalState()).toBe("serving");
      expect(await probes(appFor(health))).toEqual({
         health: [200, "DOWN"],
         liveness: [200, "UP"],
         readiness: [503, "DOWN"],
      });
      health.markReady();
      expect(
         (await request(appFor(health)).get("/health/readiness")).status,
      ).toBe(200);
   });

   it("lets every request through while not draining", async () => {
      const health = await freshHealth();
      const app = appFor(health);
      expect((await request(app).get("/api/v0/status")).status).toBe(200);
      health.markReady();
      expect((await request(app).get("/api/v0/status")).status).toBe(200);
   });
});

describe("readiness while the memory governor is stuck", () => {
   /** A governor back-pressured on native memory, idle, with a hand-set clock. */
   function stuckGovernor() {
      const state = { now: 0, rss: 900, inFlight: 0 };
      const governor = new PackageMemoryGovernor(
         {
            maxMemoryBytes: 1000,
            highWaterFraction: 0.8,
            lowWaterFraction: 0.7,
            checkIntervalMs: 5_000,
            backpressureEnabled: true,
            stuckReadinessAfterMs: 60_000,
            stuckExitAfterMs: 0,
         },
         () => state.rss,
         {
            heapUsedSampler: () => 100,
            now: () => state.now,
            inFlight: () => state.inFlight,
         },
      );
      const at = (ms: number) => {
         state.now += ms;
         governor.tick();
      };
      return { state, governor, at };
   }

   it("fails plain and strict readiness and /health's readinessState, and leaves liveness up", async () => {
      const health = await freshHealth();
      health.markReady();
      const { governor, at } = stuckGovernor();
      health.setMemoryStuckProbe(() => governor.isStuck());
      const app = appFor(health, { loadProblems: () => [] });

      at(0);
      expect(governor.isBackpressured()).toBe(true);
      expect(await probes(app)).toEqual({
         health: [200, "UP"],
         liveness: [200, "UP"],
         readiness: [200, "UP"],
      });

      at(60_000);
      expect(governor.isStuck()).toBe(true);
      expect(await probes(app)).toEqual({
         health: [200, "DOWN"],
         liveness: [200, "UP"],
         readiness: [503, "DOWN"],
      });
      const plain = await request(app).get("/health/readiness");
      expect(plain.body.reason).toBe("MEMORY_STUCK");
      const strict = await request(app).get("/health/readiness?strict=true");
      expect([strict.status, strict.body.reason]).toEqual([
         503,
         "MEMORY_STUCK",
      ]);
   });

   it("fails plain and strict readiness while the catalog is unreachable, leaves liveness up, and passes again once it is back", async () => {
      const health = await freshHealth();
      health.markReady();
      let reachable = true;
      health.setCatalogReachableProbe(() => reachable);
      const app = appFor(health, { loadProblems: () => [] });
      expect(await probes(app)).toEqual({
         health: [200, "UP"],
         liveness: [200, "UP"],
         readiness: [200, "UP"],
      });

      reachable = false;
      expect(await probes(app)).toEqual({
         health: [200, "DOWN"],
         liveness: [200, "UP"],
         readiness: [503, "DOWN"],
      });
      const plain = await request(app).get("/health/readiness");
      expect(plain.body.reason).toBe("POSTGRES_STORE_UNREACHABLE");
      const strict = await request(app).get("/health/readiness?strict=true");
      expect([strict.status, strict.body.reason]).toEqual([
         503,
         "POSTGRES_STORE_UNREACHABLE",
      ]);

      reachable = true;
      expect((await request(app).get("/health/readiness")).status).toBe(200);
      health.setCatalogReachableProbe(null);
   });

   it("passes again once the governor is no longer stuck", async () => {
      const health = await freshHealth();
      health.markReady();
      const { state, governor, at } = stuckGovernor();
      health.setMemoryStuckProbe(() => governor.isStuck());
      const app = appFor(health);
      at(0);
      at(60_000);
      expect((await request(app).get("/health/readiness")).status).toBe(503);
      state.inFlight = 1;
      at(5_000);
      expect((await request(app).get("/health/readiness")).status).toBe(200);
   });

   it("is plain readiness with no governor attached, or one that throws", async () => {
      const health = await freshHealth();
      health.markReady();
      health.setMemoryStuckProbe(null);
      expect(
         (await request(appFor(health)).get("/health/readiness")).status,
      ).toBe(200);
      const warned: unknown[][] = [];
      (
         logger.warn as unknown as { mockImplementation: (f: unknown) => void }
      ).mockImplementation((...args: unknown[]) => {
         warned.push(args);
         return logger;
      });
      health.setMemoryStuckProbe(() => {
         throw new Error("broken");
      });
      expect(
         (await request(appFor(health)).get("/health/readiness")).status,
      ).toBe(200);
      expect(
         (await request(appFor(health)).get("/health/readiness")).status,
      ).toBe(200);
      // Logged with its code, once: probes poll, the log must not flood.
      const probeFailures = warned.filter(([msg]) =>
         String(msg).includes("stuck probe failed"),
      );
      expect(probeFailures).toHaveLength(1);
      expect(probeFailures[0][1]).toEqual({ code: "Error" });
   });
});

describe("whenListening: when a stuck exit is armed", () => {
   it("resolves only once every server has bound", async () => {
      const health = await freshHealth();
      const pending = Object.assign(new EventEmitter(), { listening: false });
      const bound = Object.assign(new EventEmitter(), { listening: true });
      let armed = false;
      void health
         .whenListening([bound, pending] as never)
         .then(() => (armed = true));
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(armed).toBe(false);
      pending.emit("listening");
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect(armed).toBe(true);
   });
});

describe("exitStuckProcess: a stuck memory governor's exit", () => {
   it("runs the graceful shutdown, with a backstop past its wait that exits with the same code", async () => {
      const health = await freshHealth();
      const timers: { ms: number; fn: () => void }[] = [];
      const exits: number[] = [];
      let shutdowns = 0;
      const exitCodes: number[] = [];
      let exitCodesAtShutdown: number[] | undefined;
      health.exitStuckProcess(
         1,
         15,
         async () => {
            shutdowns += 1;
            exitCodesAtShutdown = [...exitCodes];
         },
         {
            exit: (code) => exits.push(code),
            setTimer: (fn, ms) => timers.push({ fn, ms }),
            setExitCode: (code) => exitCodes.push(code),
         },
      );
      expect(shutdowns).toBe(1);
      // Set before the shutdown starts, so no early exit can read 0.
      expect(exitCodesAtShutdown).toEqual([1]);
      expect(exitCodes).toEqual([1]);
      expect(exits).toEqual([]);
      expect(timers.map((t) => t.ms)).toEqual([(15 + 60) * 1000]);
      timers[0].fn();
      expect(exits).toEqual([1]);
   });

   it("clamps the backstop to the largest delay a timer takes, never firing it at once", async () => {
      const health = await freshHealth();
      const timers: number[] = [];
      health.exitStuckProcess(1, 3_000_000, async () => undefined, {
         exit: () => undefined,
         setTimer: (_fn, ms) => timers.push(ms),
         setExitCode: () => undefined,
      });
      expect(timers).toEqual([2 ** 31 - 1]);
   });

   it("leaves a shutdown already under way to finish", async () => {
      const health = await freshHealth();
      const timers: number[] = [];
      let shutdowns = 0;
      health.exitStuckProcess(
         1,
         0,
         async () => {
            shutdowns += 1;
         },
         {
            draining: () => true,
            exit: () => {
               throw new Error("must not exit");
            },
            setTimer: (_fn, ms) => timers.push(ms),
            setExitCode: () => {
               throw new Error("must not set an exit code");
            },
         },
      );
      expect([shutdowns, timers]).toEqual([0, []]);
   });
});

describe("SIGTERM: drain, then refuse, then shut down", () => {
   it("fails readiness at once, refuses app routes only after the drain, and closes both servers", async () => {
      const health = await freshHealth();
      health.markReady();
      const app = appFor(health);

      // Capture the handler rather than registering it, so the test can run
      // it without sending this process a real signal.
      let onSigterm: (() => Promise<void>) | undefined;
      spyOn(process, "once").mockImplementation(((
         event: string,
         handler: () => Promise<void>,
      ) => {
         if (event === "SIGTERM") onSigterm = handler;
         return process;
      }) as never);
      // The interrupt listeners, captured too, so none is installed here.
      spyOn(process, "on").mockImplementation((() => process) as never);
      const closed: string[] = [];
      // Long enough that the requests below land inside the drain window on a
      // slow CI runner; 50ms was not.
      health.registerSignalHandlers(
         fakeServer("main", closed),
         fakeServer("mcp", closed),
         2,
         0,
      );
      expect(onSigterm).toBeDefined();
      // A shutdown-begin hook (the scheduler's stop) runs as SIGTERM's
      // shutdown begins, before the drain; one that throws stops nothing.
      const began: Array<string | undefined> = [];
      health.onShutdownBegin(() => {
         throw new Error("hook failed");
      });
      health.onShutdownBegin(() => began.push(health.getOperationalState()));

      const shutdown = onSigterm!();
      const beganAtOnce = [...began];

      // Observed during the drain window, asserted once shutdown has settled
      // so a failure here cannot leave it running into the next test.
      const stateWhileDraining = health.getOperationalState();
      const probesWhileDraining = await probes(app);
      const appRouteWhileDraining = (await request(app).get("/api/v0/status"))
         .status;
      health.markReady(); // a late markReady must not undo draining
      const stateAfterLateReady = health.getOperationalState();
      const readinessAfterLateReady = (
         await request(app).get("/health/readiness")
      ).status;

      await shutdown;

      expect(beganAtOnce).toEqual(["draining"]);
      // Draining window: readiness fails, liveness holds, requests still served.
      expect(stateWhileDraining).toBe("draining");
      expect(probesWhileDraining).toEqual({
         health: [200, "DOWN"],
         liveness: [200, "UP"],
         readiness: [503, "DOWN"],
      });
      expect(appRouteWhileDraining).toBe(200);
      expect(stateAfterLateReady).toBe("draining");
      expect(readinessAfterLateReady).toBe(503);

      // After the drain the guard refuses app routes but not probes or metrics.
      const refused = await request(app).get("/api/v0/status");
      expect(refused.status).toBe(503);
      expect(refused.body.message).toBe("Service is draining");
      // Every 503 names its reason (docs/api-overview.md).
      expect(refused.body).toMatchObject({
         code: 503,
         reason: "SERVER_DRAINING",
      });
      // `details` is a string on this body, so the spec's Error must not type it as anything else.
      expect(typeof refused.body.details).toBe("string");
      const declared = parse(
         readFileSync(
            resolve(import.meta.dir, "../../../../../api-doc.yaml"),
            "utf8",
         ),
      ).components.schemas.Error.properties.details;
      expect(declared === undefined || declared.type === "string").toBe(true);
      expect((await request(app).get("/health/liveness")).status).toBe(200);
      expect((await request(app).get("/metrics")).status).toBe(200);
      expect(closed.sort()).toEqual(["main", "mcp"]);
      expect(calls.at(-1)).toBe("exit:0");
   });
});

describe("Ctrl+C and Ctrl+Break: the shutdown SIGTERM runs", () => {
   /** Capture the listeners registerSignalHandlers installs. */
   function captureListeners(): Map<string, () => unknown> {
      const listeners = new Map<string, () => unknown>();
      const capture = ((event: string, handler: () => unknown) => {
         listeners.set(event, handler);
         return process;
      }) as never;
      spyOn(process, "once").mockImplementation(capture);
      spyOn(process, "on").mockImplementation(capture);
      return listeners;
   }
   const idle = () => ({ listening: false }) as unknown as Server;

   it("installs SIGINT everywhere and SIGBREAK only on Windows", async () => {
      const health = await freshHealth();
      const listeners = captureListeners();
      health.registerSignalHandlers(idle(), idle());
      expect(listeners.has("SIGTERM")).toBe(true);
      expect(listeners.has("SIGINT")).toBe(true);
      expect(listeners.has("SIGBREAK")).toBe(process.platform === "win32");
   });

   it("SIGINT drains and closes the store, as SIGTERM does, and ends by SIGINT (130 on Windows)", async () => {
      const health = await freshHealth();
      const listeners = captureListeners();
      const began: Array<string | undefined> = [];
      health.onShutdownBegin(() => began.push(health.getOperationalState()));
      health.registerSignalHandlers(idle(), idle(), 0, 0, [], {
         close: async () => {
            calls.push("store");
         },
      });
      try {
         listeners.get("SIGINT")!();
         await health.drainAndShutdown(idle(), idle());
         expect(began).toEqual(["draining"]);
         expect(calls).toContain("info:========== SIGINT RECEIVED ==========");
         // Ended by the interrupt itself: death by SIGINT on POSIX, as before
         // Publisher caught it; exit 130 on Windows.
         const end = process.platform === "win32" ? "exit:130" : "kill:SIGINT";
         expect(calls.indexOf("store")).toBeLessThan(calls.indexOf(end));
         expect(calls.at(-1)).toBe(end);
      } finally {
         // A failed expectation must not leave the real fallback exit armed.
         health.__cancelExitFallbackForTests();
      }
   });

   describe("interruptHandler", () => {
      function harness() {
         let clock = 0;
         const shutdowns: [number, number][] = [];
         const exits: number[] = [];
         return {
            shutdowns,
            exits,
            advance: (ms: number) => (clock += ms),
            deps: {
               shutdown: async (code: number) =>
                  void shutdowns.push([clock, code]),
               exit: (code: number) => void exits.push(code),
               now: () => clock,
            },
         };
      }

      it("begins the shutdown once, and ignores the same keypress forwarded by npm, npx or bun run", async () => {
         const health = await freshHealth();
         const h = harness();
         const onInterrupt = health.interruptHandler(h.deps);
         onInterrupt("SIGINT");
         // The terminal's copy and each wrapper's, a millisecond apart.
         h.advance(1);
         onInterrupt("SIGINT");
         onInterrupt("SIGINT");
         h.advance(health.REPEAT_INTERRUPT_WINDOW_MS - 2);
         onInterrupt("SIGINT");
         expect(h.shutdowns).toEqual([[0, 130]]);
         expect(h.exits).toEqual([]);
      });

      it("exits at once, 130, on a second Ctrl+C", async () => {
         const health = await freshHealth();
         const h = harness();
         const onInterrupt = health.interruptHandler(h.deps);
         onInterrupt("SIGINT");
         h.advance(health.REPEAT_INTERRUPT_WINDOW_MS);
         onInterrupt("SIGINT");
         expect(h.shutdowns).toEqual([[0, 130]]);
         expect(h.exits).toEqual([130]);
      });

      it("exits 149 on a second Ctrl+Break, and shares its first with Ctrl+C", async () => {
         const health = await freshHealth();
         const h = harness();
         const onInterrupt = health.interruptHandler(h.deps);
         onInterrupt("SIGINT");
         h.advance(5_000);
         onInterrupt("SIGBREAK");
         expect(h.shutdowns).toEqual([[0, 130]]);
         expect(h.exits).toEqual([149]);
      });
   });
});

describe("a shutdown waits for what its begin hooks started", () => {
   const idle = () => ({ listening: false }) as unknown as Server;

   it("closes the store only once a begin hook's work (the runs it interrupted) has settled", async () => {
      const health = await freshHealth();
      let finish!: () => void;
      health.onShutdownBegin(
         () =>
            new Promise<void>((resolve) => {
               finish = () => {
                  calls.push("runs settled");
                  resolve();
               };
            }),
      );
      // A hook whose work rejects is logged and waited for no further.
      health.onShutdownBegin(() => Promise.reject(new Error("hook failed")));
      const shutdown = health.drainAndShutdown(idle(), idle(), 0, 0, [], {
         close: async () => {
            calls.push("store");
         },
      });
      await new Promise((r) => setTimeout(r, 30));
      expect(calls).not.toContain("store");
      finish();
      await shutdown;

      expect(calls.indexOf("runs settled")).toBeGreaterThanOrEqual(0);
      expect(calls.indexOf("runs settled")).toBeLessThan(
         calls.indexOf("store"),
      );
      expect(logger.error).toHaveBeenCalledWith(
         "A shutdown-begin hook failed",
         expect.anything(),
      );
      expect(calls.at(-1)).toBe("exit:0");
   });
});

// Regression: winston printed "Attempt to write logs with no transports" for
// the "Waiting N seconds..." line because the logger was closed before it.
describe("performGracefulShutdownAfterDrain", () => {
   const idle = () => ({ listening: false }) as unknown as Server;

   it("exits with the code it is given, after closing the logger", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(
         idle(),
         idle(),
         0,
         [],
         undefined,
         1,
      );
      const close = calls.indexOf("close");
      expect(calls.slice(close + 1)).toEqual(["exit:1"]);
   });

   it("logs the graceful-close wait, then closes the logger once, then exits", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0.05);

      const waiting = calls.findIndex((c) => c.startsWith("info:Waiting"));
      const close = calls.indexOf("close");
      expect(waiting).toBeGreaterThanOrEqual(0);
      expect(waiting).toBeLessThan(close);
      expect(calls.filter((c) => c === "close")).toHaveLength(1);
      expect(calls.slice(close + 1)).toEqual(["exit:0"]);
   });

   it("writes an access record still waiting for its storage read before it closes the logger", async () => {
      const { withAccessRecord } = await import("../governance/access_record");
      let settle: (outcome: {
         storageReadUnavailable: "log_emptied";
      }) => void = () => undefined;
      await withAccessRecord(
         { environment: "env", package: "pkg", adHoc: true },
         undefined,
         async (audit) => {
            audit.storageRead = new Promise((resolve) => (settle = resolve));
         },
      );
      // The read settles a little after the last step before the logger
      // closes, so only a shutdown that waits for the record writes it.
      (logger.info as unknown as ReturnType<typeof spyOn>).mockImplementation(((
         msg: string,
      ) => {
         calls.push(`info:${msg}`);
         if (msg === "Package-load worker pool shut down") {
            setTimeout(
               () => settle({ storageReadUnavailable: "log_emptied" }),
               20,
            );
         }
         return logger;
      }) as never);
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0);

      const record = calls.indexOf("info:Access record");
      expect(record).toBeGreaterThanOrEqual(0);
      expect(record).toBeLessThan(calls.indexOf("close"));
   });

   it("writes a pending access record before it closes the store", async () => {
      const { withAccessRecord } = await import("../governance/access_record");
      let settle: (outcome: {
         storageReadUnavailable: "log_emptied";
      }) => void = () => undefined;
      await withAccessRecord(
         { environment: "env", package: "pkg", adHoc: true },
         undefined,
         async (audit) => {
            audit.storageRead = new Promise((resolve) => (settle = resolve));
         },
      );
      // The read settles after the pool shuts down: only a shutdown that waits
      // for the record before closing the store writes it first.
      (logger.info as unknown as ReturnType<typeof spyOn>).mockImplementation(((
         msg: string,
      ) => {
         calls.push(`info:${msg}`);
         if (msg === "Package-load worker pool shut down") {
            setTimeout(
               () => settle({ storageReadUnavailable: "log_emptied" }),
               20,
            );
         }
         return logger;
      }) as never);
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0, [], {
         close: async () => {
            calls.push("store");
         },
      });

      const record = calls.indexOf("info:Access record");
      expect(record).toBeGreaterThanOrEqual(0);
      expect(record).toBeLessThan(calls.indexOf("store"));
   });

   it("closes the store after the pool and the access records, before the logger", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0, [], {
         close: async () => {
            calls.push("store");
         },
      });

      const pool = calls.indexOf("info:Package-load worker pool shut down");
      const store = calls.indexOf("store");
      expect(pool).toBeGreaterThanOrEqual(0);
      expect(store).toBeGreaterThan(pool);
      expect(calls.slice(store + 1)).toEqual([
         "info:Publisher's own database closed",
         "close",
         "exit:0",
      ]);
   });

   it("exits when closing the store hangs past its bound, and says so", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0, [], {
         close: () => new Promise<void>(() => undefined),
         timeoutMs: 20,
      });

      expect(logger.warn).toHaveBeenCalledWith(
         "Publisher's own database did not close in time; exiting without it",
         expect.objectContaining({ code: "store_close_timeout" }),
      );
      expect(calls.slice(-2)).toEqual(["close", "exit:0"]);
   });

   it("exits when closing the store fails, and says so", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0, [], {
         close: async () => {
            throw new Error("boom");
         },
      });

      expect(logger.warn).toHaveBeenCalledWith(
         "Publisher's own database could not be closed; exiting without it",
         expect.objectContaining({ code: "store_close_failed" }),
      );
      expect(calls.slice(-2)).toEqual(["close", "exit:0"]);
   });

   it("skips the wait when the graceful-close timeout is 0", async () => {
      const health = await freshHealth();
      await health.performGracefulShutdownAfterDrain(idle(), idle(), 0);

      expect(calls.some((c) => c.startsWith("info:Waiting"))).toBe(false);
      expect(calls.slice(-2)).toEqual(["close", "exit:0"]);
   });
});

// The preload resets the store's fault after each test, so none leaks into the next.
describe("liveness when a DuckDB instance cannot be recovered", () => {
   /** The list `/status` reports under `unrecoverable`, injected as the server does. */
   const listed = [
      { environment: "sales", kind: "connection" as const, name: "lake" },
   ];
   const withList = (list: typeof listed) => ({ unrecoverable: () => list });

   it("answers 200 UP while nothing is unrecoverable", async () => {
      const res = await request(appFor(await freshHealth())).get(
         "/health/liveness",
      );
      expect([res.status, res.body]).toEqual([200, { status: "UP" }]);
   });

   it("stays 200 UP while the list is non-empty, and answers 503 under ?strict=true", async () => {
      const health = await freshHealth();
      health.markReady();
      const app = appFor(health, withList(listed));
      const plain = await request(app).get("/health/liveness");
      expect([plain.status, plain.body]).toEqual([200, { status: "UP" }]);
      const strict = await request(app).get("/health/liveness?strict=true");
      expect([strict.status, strict.body]).toEqual([
         503,
         { status: "DOWN", reason: "CONNECTION_UNRECOVERABLE" },
      ]);
   });

   it("answers 200 UP under ?strict=true once the list is empty", async () => {
      const health = await freshHealth();
      const entries = [...listed];
      const app = appFor(health, { unrecoverable: () => entries });
      expect(
         (await request(app).get("/health/liveness?strict=true")).status,
      ).toBe(503);
      entries.length = 0;
      expect(
         (await request(app).get("/health/liveness?strict=true")).status,
      ).toBe(200);
   });

   it("livenessFailure is the one rule the route applies", async () => {
      const health = await freshHealth();
      expect(health.livenessFailure(true, [])).toBeUndefined();
      expect(health.livenessFailure(false, listed)).toBeUndefined();
      expect(health.livenessFailure(true, listed)).toBe(
         "CONNECTION_UNRECOVERABLE",
      );
      markStoreUnrecoverable();
      expect(health.livenessFailure(false, [])).toBe("STORE_UNRECOVERABLE");
      expect(health.livenessFailure(true, listed)).toBe("STORE_UNRECOVERABLE");
   });

   it("answers 503 STORE_UNRECOVERABLE on the store, with or without ?strict=true", async () => {
      const health = await freshHealth();
      health.markReady();
      markStoreUnrecoverable();
      const app = appFor(health);
      for (const path of [
         "/health/liveness",
         "/health/liveness?strict=true",
         "/health/liveness?strict=false",
      ]) {
         const res = await request(app).get(path);
         expect([res.status, res.body]).toEqual([
            503,
            { status: "DOWN", reason: "STORE_UNRECOVERABLE" },
         ]);
      }
   });

   it("names the store under ?strict=true when a connection is down too", async () => {
      markStoreUnrecoverable();
      const res = await request(
         appFor(await freshHealth(), withList(listed)),
      ).get("/health/liveness?strict=true");
      expect(res.body).toEqual({
         status: "DOWN",
         reason: "STORE_UNRECOVERABLE",
      });
   });

   it("refuses a strict value other than true or false with a 400", async () => {
      const res = await request(appFor(await freshHealth())).get(
         "/health/liveness?strict=1",
      );
      expect(res.status).toBe(400);
   });

   it("leaves readiness as it was and /health at 200, with livenessState following the plain probe", async () => {
      const health = await freshHealth();
      health.markReady();
      const app = appFor(health, withList(listed));
      expect((await request(app).get("/health")).body.components).toEqual({
         livenessState: { status: "UP" },
         readinessState: { status: "UP" },
      });
      markStoreUnrecoverable();
      const probed = await request(app).get("/health");
      expect(probed.status).toBe(200);
      expect(probed.body.components).toEqual({
         livenessState: { status: "DOWN" },
         readinessState: { status: "UP" },
      });
      expect(probed.body.groups).toEqual(["livenessState", "readinessState"]);
      const readiness = await request(app).get("/health/readiness");
      expect([readiness.status, readiness.body]).toEqual([
         200,
         { status: "UP" },
      ]);
   });
});

describe("the shipped container healthchecks", () => {
   // One container serves one deployment, so a connection it cannot recover is worth a restart.
   it.each(["Dockerfile", "docker-compose.example.yml"])(
      "%s probes the strict liveness form",
      (file) => {
         const text = readFileSync(
            join(import.meta.dir, "../../../../..", file),
            "utf8",
         );
         expect(text).toContain("/health/liveness?strict=true");
         expect(text).not.toMatch(/\/health\/liveness(?!\?strict=true)/);
      },
   );
});
