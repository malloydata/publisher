// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { MaterializationConflictError } from "../../../errors";
import { logger } from "../../../logger";
import type { CronEvaluator } from "./cron_evaluator";
import type { EnvironmentStore } from "../../server_root/environment_store";
import type { VersionRef } from "../../core/identity";
import type { MaterializationService } from "./materialization_service";
import type { MaterializationSchedulerConfig } from "../../../config";
import { MaterializationScheduler } from "./materialization_scheduler";

// ── Fakes ────────────────────────────────────────────────────────────────

interface FakePkgOpts {
   schedule?: string | null;
   manifestLocation?: string | null;
   policyWarnings?: string[];
}

function fakePackage(name: string, opts: FakePkgOpts = {}) {
   const {
      schedule = null,
      manifestLocation = null,
      policyWarnings = [],
   } = opts;
   return {
      getPackageName: () => name,
      getPackageMetadata: () => ({
         materialization: schedule ? { schedule } : null,
         manifestLocation,
      }),
      persistencePolicyWarnings: () => policyWarnings,
   };
}

/** A published version, as the registry lists it. */
interface FakeVersion {
   packageName: string;
   versionId: string;
   dirName: string;
   archived: boolean;
   manifestPath: string | null;
   hostOwned?: boolean;
   /** Its publisher.json. */
   manifest: Record<string, unknown> | null;
}

function fakeVersion(
   versionId: string,
   manifest: Record<string, unknown> | null,
   overrides: Partial<FakeVersion> = {},
): FakeVersion {
   return {
      packageName: "v",
      versionId,
      dirName: versionId,
      archived: false,
      manifestPath: null,
      manifest,
      ...overrides,
   };
}

function fakeEnv(
   name: string,
   pkgs: ReturnType<typeof fakePackage>[],
   versions: FakeVersion[] | null = null,
   /** Each package's `latest`; a package not named has none. */
   latest: Record<string, string> = {},
) {
   return {
      getEnvironmentName: () => name,
      getLoadedPackages: () => pkgs,
      peekVersion: () => undefined,
      getVersionService: () =>
         versions === null
            ? null
            : {
                 activeVersions: async () =>
                    versions.filter((v) => !v.archived),
                 latestOf: async (packageName: string) =>
                    latest[packageName] ?? null,
                 publishedManifestOf: async (v: FakeVersion) => v.manifest,
              },
   };
}

function fakeStore(envs: ReturnType<typeof fakeEnv>[]): EnvironmentStore {
   return {
      getLoadedEnvironments: () => envs,
   } as unknown as EnvironmentStore;
}

interface FireCall {
   env: string;
   pkg: string;
   opts: { forceRefresh?: boolean; trigger?: string; versionId?: string };
}

function fakeService(
   opts: {
      throwConflict?: boolean;
      throwError?: boolean;
      // Newest recorded SCHEDULER fire, used by the restart-recovery anchor.
      lastFireAt?: Date | null;
   } = {},
) {
   const calls: FireCall[] = [];
   const service = {
      calls,
      createMaterialization: (
         env: string,
         pkg: string,
         o: {
            forceRefresh?: boolean;
            trigger?: string;
            versionId?: VersionRef;
         },
      ) => {
         // Recorded as the version it names.
         const { versionId, ...rest } = o;
         calls.push({
            env,
            pkg,
            opts: versionId
               ? { ...rest, versionId: versionId.toString() }
               : rest,
         });
         if (opts.throwConflict) {
            return Promise.reject(new MaterializationConflictError("busy"));
         }
         if (opts.throwError) {
            return Promise.reject(new Error("boom"));
         }
         return Promise.resolve({ id: `run-${calls.length}` });
      },
      // Each run it fired has committed by the next sweep.
      getMaterialization: (_env: string, _pkg: string, id: string) =>
         Promise.resolve({ id, status: "MANIFEST_FILE_READY", metadata: null }),
      anchorsAsked: [] as (string | undefined)[],
      getLatestScheduledFireAt: (
         _env: string,
         _pkg: string,
         versionId?: string,
      ) => {
         service.anchorsAsked.push(versionId);
         return Promise.resolve(opts.lastFireAt ?? null);
      },
   };
   return service as unknown as MaterializationService & {
      calls: FireCall[];
      anchorsAsked: (string | undefined)[];
   };
}

// A deterministic cron: nextAfter is always `from + 60s`; isValid configurable.
function fakeCron(
   isValid: (expr: string) => boolean = () => true,
): CronEvaluator {
   return {
      isValid,
      nextAfter: (_expr: string, from: Date) =>
         new Date(from.getTime() + 60_000),
   } as unknown as CronEvaluator;
}

const CONFIG: MaterializationSchedulerConfig = { tickIntervalMs: 60_000 };

function makeScheduler(
   pkgs: ReturnType<typeof fakePackage>[],
   service: ReturnType<typeof fakeService>,
   cron: CronEvaluator = fakeCron(),
   config = CONFIG,
) {
   const store = fakeStore([fakeEnv("env1", pkgs)]);
   return new MaterializationScheduler(store, service, config, cron);
}

// ── Tests ────────────────────────────────────────────────────────────────

describe("MaterializationScheduler", () => {
   const t0 = 1_000_000_000_000; // fixed epoch ms
   const dueLater = t0 + 60_001; // just past the armed nextFire (t0 + 60s)

   it("does not fire on the arming tick (nextFire is strictly future)", async () => {
      const service = fakeService();
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0);
      expect(service.calls.length).toBe(0);
   });

   it("recovers a missed occurrence on first arm, firing once then jumping forward", async () => {
      // A prior SCHEDULER fire well in the past: anchoring nextFire to
      // nextAfter(lastFire) lands before t0, so the occurrence missed during
      // "downtime" is due on the very first tick (a restart recovering).
      const service = fakeService({ lastFireAt: new Date(t0 - 10 * 60_000) });
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0);
      expect(service.calls.length).toBe(1); // one catch-up fire
      // Jumped forward to nextAfter(now); not due again on the next tick.
      await sched.tick(t0 + 1);
      expect(service.calls.length).toBe(1);
   });

   it("skips a tick while the one before it is still firing, so a due schedule fires once", async () => {
      // The first tick's fire is held, as a slow compile holds it: the
      // schedule stays due until that fire returns.
      const service = fakeService({ lastFireAt: new Date(t0 - 10 * 60_000) });
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let firing!: () => void;
      const fired = new Promise<void>((resolve) => (firing = resolve));
      const create = service.createMaterialization.bind(service);
      service.createMaterialization = (async (
         ...args: Parameters<typeof create>
      ) => {
         firing();
         await gate;
         return create(...args);
      }) as typeof create;
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      const first = sched.tick(t0);
      await fired;
      // The interval comes round while the first is still firing.
      const second = sched.tick(t0 + 1);
      release();
      await Promise.all([first, second]);
      expect(service.calls.length).toBe(1);
      // The next tick runs as usual.
      await sched.tick(t0 + 2);
      expect(service.calls.length).toBe(1);
   });

   it("fires nothing from a sweep that resumes after stop()", async () => {
      // A shutdown stops the scheduler while a sweep waits on its anchor read.
      const service = fakeService({ lastFireAt: new Date(t0 - 10 * 60_000) });
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const blocked = new Promise<void>((resolve) => (entered = resolve));
      const anchor = service.getLatestScheduledFireAt.bind(service);
      service.getLatestScheduledFireAt = (async (
         ...args: Parameters<typeof anchor>
      ) => {
         entered();
         await gate;
         return anchor(...args);
      }) as typeof anchor;
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      const sweep = sched.tick(t0);
      // Stopped while the sweep is blocked inside its anchor read, past the
      // checks that come before it.
      await blocked;
      sched.stop();
      release();
      await sweep;
      expect(service.calls.length).toBe(0);
   });

   it("reads nothing more once stopped mid-sweep: no later package's anchor, no version listing", async () => {
      const service = fakeService({ lastFireAt: new Date(t0 - 10 * 60_000) });
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const blocked = new Promise<void>((resolve) => (entered = resolve));
      const anchor = service.getLatestScheduledFireAt.bind(service);
      let first = true;
      service.getLatestScheduledFireAt = (async (
         ...args: Parameters<typeof anchor>
      ) => {
         const result = anchor(...args);
         if (first) {
            first = false;
            entered();
            await gate;
         }
         return result;
      }) as typeof anchor;
      let listed = 0;
      const env = fakeEnv(
         "env1",
         [
            fakePackage("p1", { schedule: "* * * * *" }),
            fakePackage("p2", { schedule: "* * * * *" }),
         ],
         [],
      );
      const versions = env.getVersionService()!;
      env.getVersionService = () => ({
         ...versions,
         activeVersions: async () => {
            listed += 1;
            return versions.activeVersions();
         },
      });
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         service,
         CONFIG,
         fakeCron(),
      );
      const sweep = sched.tick(t0);
      await blocked;
      sched.stop();
      release();
      await sweep;
      // Only p1's anchor, read before the stop.
      expect(service.anchorsAsked).toEqual([undefined]);
      expect(listed).toBe(0);
      expect(service.calls.length).toBe(0);
   });

   it("does not catch up a never-fired schedule on first arm", async () => {
      // No prior SCHEDULER fire on record -> anchor is now -> strictly future,
      // so a freshly-scheduled (never-fired) package does not fire on arm.
      const service = fakeService({ lastFireAt: null });
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0);
      expect(service.calls.length).toBe(0);
   });

   it("fires a due, valid, standalone package as SCHEDULER + forceRefresh", async () => {
      const service = fakeService();
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0); // arm
      await sched.tick(dueLater); // due -> fire
      expect(service.calls).toEqual([
         {
            env: "env1",
            pkg: "p",
            opts: { forceRefresh: true, trigger: "scheduler" },
         },
      ]);
   });

   it("skips a package with no schedule", async () => {
      const service = fakeService();
      const sched = makeScheduler([fakePackage("p", {})], service);
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.length).toBe(0);
   });

   it("skips an orchestrated package (manifestLocation set) — Guard 2", async () => {
      const service = fakeService();
      const sched = makeScheduler(
         [
            fakePackage("p", {
               schedule: "* * * * *",
               manifestLocation: "gs://cp/manifest.json",
            }),
         ],
         service,
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.length).toBe(0);
   });

   it("skips a package whose persistence policy is invalid", async () => {
      const service = fakeService();
      const sched = makeScheduler(
         [
            fakePackage("p", {
               schedule: "* * * * *",
               policyWarnings: ["schedule requires scope: version"],
            }),
         ],
         service,
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.length).toBe(0);
   });

   it("skips an invalid cron", async () => {
      const service = fakeService();
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "not a cron" })],
         service,
         fakeCron(() => false),
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.length).toBe(0);
   });

   it("keeps a conflict that names no run due, behind the create backoff (no throw)", async () => {
      const service = fakeService({ throwConflict: true });
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0);
      await sched.tick(dueLater); // due -> fire attempt -> conflict, swallowed
      expect(service.calls.length).toBe(1); // attempted once
      // Still due, but not tried again before the backoff has passed.
      await sched.tick(dueLater + 1);
      expect(service.calls.length).toBe(1);
   });

   it("logs each fire as an event: fired, skipped while a run is active, failed", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const events = () =>
            [...info.mock.calls, ...warn.mock.calls]
               .map((call) => call as unknown as [string, unknown])
               .filter(([message]) =>
                  message.startsWith("materialization.schedule."),
               );
         for (const opts of [
            {},
            { throwConflict: true },
            { throwError: true },
         ]) {
            const sched = makeScheduler(
               [fakePackage("p", { schedule: "* * * * *" })],
               fakeService(opts),
            );
            await sched.tick(t0);
            await sched.tick(dueLater);
         }
         expect(events()).toEqual([
            [
               "materialization.schedule.fired",
               { environmentName: "env1", packageName: "p" },
            ],
            [
               "materialization.schedule.skipped",
               {
                  reason: "run_active",
                  environmentName: "env1",
                  packageName: "p",
                  versionId: undefined,
               },
            ],
            [
               "materialization.schedule.failed",
               expect.objectContaining({
                  environmentName: "env1",
                  packageName: "p",
                  code: expect.any(String),
               }),
            ],
         ]);
      } finally {
         info.mockRestore();
         warn.mockRestore();
      }
   });

   it("logs its start as an event, without the retired fire cap", () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      const sched = makeScheduler([], fakeService());
      try {
         sched.start();
         expect(info.mock.calls as unknown[][]).toContainEqual([
            "materialization.schedule.started",
            { intervalMs: 60_000 },
         ]);
      } finally {
         sched.stop();
         info.mockRestore();
      }
   });

   it("isolates an unexpected fire error (sweep keeps going)", async () => {
      const service = fakeService({ throwError: true });
      const sched = makeScheduler(
         [fakePackage("p", { schedule: "* * * * *" })],
         service,
      );
      await sched.tick(t0);
      await expect(sched.tick(dueLater)).resolves.toBeUndefined();
      expect(service.calls.length).toBe(1);
   });

   it("caps fires per tick (stampede guard)", async () => {
      const service = fakeService();
      const pkgs = [
         fakePackage("a", { schedule: "* * * * *" }),
         fakePackage("b", { schedule: "* * * * *" }),
         fakePackage("c", { schedule: "* * * * *" }),
      ];
      const sched = makeScheduler(pkgs, service, fakeCron(), {
         tickIntervalMs: 60_000,
         maxFiresPerTick: 2,
      });
      await sched.tick(t0); // arm all
      await sched.tick(dueLater); // all due, but cap = 2
      expect(service.calls.length).toBe(2);
      // The capped one is still due and fires on the next tick.
      await sched.tick(dueLater + 1);
      expect(service.calls.length).toBe(3);
   });

   it("prunes arming state when a package unloads, then re-anchors on reload without a stale fire", async () => {
      // A never-fired schedule (fakeService default lastFireAt = null), so a
      // fresh arm anchors from `now` and does not catch up.
      const service = fakeService();
      const p = fakePackage("p", { schedule: "* * * * *" });
      // makeScheduler closes over this array via getLoadedPackages, so mutating
      // it simulates the package leaving and re-entering the loaded set.
      const loaded = [p];
      const sched = makeScheduler(loaded, service);

      await sched.tick(t0); // arm: nextFire = t0 + 60s

      // Unload: the package leaves the loaded set, so the sweep prunes its state
      // (tick's not-seen cleanup) instead of leaving a stale nextFire behind.
      loaded.length = 0;
      await sched.tick(dueLater); // past the old nextFire, but the package is gone
      expect(service.calls.length).toBe(0);

      // Reload: with the state pruned, arm is fresh — anchored from `now`, so the
      // pre-unload nextFire can't resurface as a spurious catch-up.
      loaded.push(p);
      await sched.tick(dueLater + 1); // now < fresh nextFire -> no fire
      expect(service.calls.length).toBe(0);

      // It is genuinely re-armed (not inert): the next occurrence still fires.
      await sched.tick(dueLater + 1 + 60_001);
      expect(service.calls.length).toBe(1);
   });
});

describe("MaterializationScheduler: published versions", () => {
   const t0 = 1_000_000_000_000;
   const dueLater = t0 + 60_001;
   const scheduled = (scope = "version") => ({
      name: "v",
      materialization: { scope, schedule: "* * * * *" },
   });

   function versionScheduler(
      versions: FakeVersion[],
      service: ReturnType<typeof fakeService>,
   ) {
      return new MaterializationScheduler(
         fakeStore([fakeEnv("env1", [], versions)]),
         service,
         CONFIG,
         fakeCron(),
      );
   }

   it("fires each version on its own schedule, naming it, without loading it first", async () => {
      const service = fakeService();
      const sched = versionScheduler(
         [fakeVersion("1.0.0", scheduled()), fakeVersion("2.0.0", scheduled())],
         service,
      );
      await sched.tick(t0);
      expect(service.calls).toEqual([]);
      await sched.tick(dueLater);
      expect(
         service.calls.map((c) => [c.pkg, c.opts.versionId, c.opts.trigger]),
      ).toEqual([
         ["v", "1.0.0", "scheduler"],
         ["v", "2.0.0", "scheduler"],
      ]);
      // Each version anchors on its own scheduled fires.
      expect(service.anchorsAsked).toEqual(["1.0.0", "2.0.0"]);
   });

   it("arms nothing once stopped while a version's manifest is read: no anchor read", async () => {
      const service = fakeService();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const blocked = new Promise<void>((resolve) => (entered = resolve));
      const env = fakeEnv("env1", [], [fakeVersion("1.0.0", scheduled())]);
      const versions = env.getVersionService()!;
      env.getVersionService = () => ({
         ...versions,
         publishedManifestOf: async (v: FakeVersion) => {
            entered();
            await gate;
            return versions.publishedManifestOf(v);
         },
      });
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         service,
         CONFIG,
         fakeCron(),
      );
      const sweep = sched.tick(t0);
      await blocked;
      sched.stop();
      release();
      await sweep;
      expect(service.anchorsAsked).toEqual([]);
      expect(service.calls).toEqual([]);
   });

   it("archiving a version stops its schedule, and unarchiving it arms it again", async () => {
      const service = fakeService();
      const v1 = fakeVersion("1.0.0", scheduled());
      const sched = versionScheduler([v1], service);
      await sched.tick(t0);

      v1.archived = true;
      await sched.tick(dueLater);
      expect(service.calls).toEqual([]);

      v1.archived = false;
      // Armed afresh: not due on the arming tick.
      await sched.tick(dueLater + 1);
      expect(service.calls).toEqual([]);
      await sched.tick(dueLater + 60_002);
      expect(service.calls.map((c) => c.opts.versionId)).toEqual(["1.0.0"]);
   });

   it("fires a version whose schedule is in scope package (freshness design v1)", async () => {
      const service = fakeService();
      const sched = versionScheduler(
         [fakeVersion("2.0.0", scheduled("package"))],
         service,
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.map((c) => c.opts.versionId)).toEqual(["2.0.0"]);
      expect(service.calls[0].opts.forceRefresh).toBe(true);
   });

   it("fires a scope-package schedule once, for the newest active version, and a scope-version one per version", async () => {
      // Under scope package the versions share their tables: one fire per
      // version would rebuild the same tables once per version.
      const shared = fakeService();
      const sharedSched = versionScheduler(
         [
            fakeVersion("1.0.0", scheduled("package")),
            fakeVersion("1.10.0", scheduled("package")),
            fakeVersion("1.2.0", scheduled("package")),
         ],
         shared,
      );
      await sharedSched.tick(t0);
      await sharedSched.tick(dueLater);
      expect(shared.calls.map((c) => c.opts.versionId)).toEqual(["1.10.0"]);

      const own = fakeService();
      const ownSched = versionScheduler(
         [
            fakeVersion("1.0.0", scheduled("version")),
            fakeVersion("1.10.0", scheduled("version")),
         ],
         own,
      );
      await ownSched.tick(t0);
      await ownSched.tick(dueLater);
      expect(own.calls.map((c) => c.opts.versionId).sort()).toEqual([
         "1.0.0",
         "1.10.0",
      ]);
   });

   it("fires a scope-package schedule for latest, not a newer version latest was moved back from", async () => {
      // A run of the package's shared tables builds `latest` only: an
      // auto-run of any other version is refused (VERSION_NOT_LATEST).
      const service = fakeService();
      const sched = new MaterializationScheduler(
         fakeStore([
            fakeEnv(
               "env1",
               [],
               [
                  fakeVersion("1.0.0", scheduled("package")),
                  fakeVersion("2.0.0", scheduled("package")),
               ],
               { v: "1.0.0" },
            ),
         ]),
         service,
         CONFIG,
         fakeCron(),
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.map((c) => c.opts.versionId)).toEqual(["1.0.0"]);
   });

   it("re-arms when latest moves: a sweep that read latest before the move fires nothing, and the next arms the new latest", async () => {
      const service = fakeService();
      const latest: Record<string, string> = { v: "1.0.0" };
      const env = fakeEnv(
         "env1",
         [],
         [
            fakeVersion("1.0.0", scheduled("package")),
            fakeVersion("2.0.0", scheduled("package")),
         ],
         latest,
      );
      const versions = env.getVersionService()!;
      let moveDuringRead = false;
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         service,
         CONFIG,
         fakeCron(),
      );
      env.getVersionService = () => ({
         ...versions,
         latestOf: async (name: string) => latest[name] ?? null,
         publishedManifestOf: async (v: FakeVersion) => {
            if (moveDuringRead) {
               // `PUT …/latest` lands while this sweep reads 1.0.0's
               // schedule, after it read `latest`.
               moveDuringRead = false;
               latest.v = "2.0.0";
               sched.latestMoved("env1", "v");
            }
            return v.manifest;
         },
      });
      await sched.tick(t0);
      moveDuringRead = true;
      await sched.tick(dueLater);
      expect(service.calls).toEqual([]);

      // Armed afresh for the new latest: not due on the arming tick.
      await sched.tick(dueLater + 1);
      expect(service.calls).toEqual([]);
      await sched.tick(dueLater + 60_002);
      expect(service.calls.map((c) => c.opts.versionId)).toEqual(["2.0.0"]);
   });

   it("fires nothing for a version latest moved away from after the sweep read latest, though its fresh arming is due at once", async () => {
      const latest: Record<string, string> = { v: "1.0.0" };
      const env = fakeEnv(
         "env1",
         [],
         [
            fakeVersion("1.0.0", scheduled("package")),
            fakeVersion("2.0.0", scheduled("package")),
         ],
         latest,
      );
      // Its last scheduled fire is long past: a fresh arming catches up at
      // once.
      const service = fakeService({ lastFireAt: new Date(t0 - 600_000) });
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         service,
         CONFIG,
         fakeCron(),
      );
      const anchor = service.getLatestScheduledFireAt.bind(service);
      service.getLatestScheduledFireAt = async (...args) => {
         // `PUT …/latest` lands while 1.0.0 is armed, after the sweep read
         // `latest`: the arming is stored after the move dropped the old.
         latest.v = "2.0.0";
         sched.latestMoved("env1", "v");
         return anchor(...args);
      };
      await sched.tick(t0);
      expect(service.calls).toEqual([]);
   });

   it("compares a move against every sweep running, however they overlap", async () => {
      const latest: Record<string, string> = { v: "1.0.0" };
      const env = fakeEnv(
         "env1",
         [],
         [fakeVersion("1.0.0", scheduled("package"))],
         latest,
      );
      const service = fakeService({ lastFireAt: new Date(t0 - 600_000) });
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         service,
         CONFIG,
         fakeCron(),
      );
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const blocked = new Promise<void>((resolve) => (entered = resolve));
      const anchor = service.getLatestScheduledFireAt.bind(service);
      service.getLatestScheduledFireAt = async (...args) => {
         entered();
         await gate;
         return anchor(...args);
      };
      // The first sweep read `latest` and waits while arming 1.0.0.
      const first = sched.tick(t0);
      await blocked;
      sched.latestMoved("env1", "v");
      // A second sweep, beside it, finishes first: the first's comparison
      // still sees the move.
      service.getLatestScheduledFireAt = anchor;
      await sched.tick(t0 + 1);
      const fired = service.calls.length;
      release();
      await first;
      expect(service.calls.length).toBe(fired);
   });

   it("fires no older scope-package version when the newest is the host's: the host builds the shared tables", async () => {
      for (const host of [
         { hostOwned: true },
         { manifestPath: "gs://bucket/m.json" },
      ]) {
         const service = fakeService();
         const sched = versionScheduler(
            [
               fakeVersion("1.0.0", scheduled("package")),
               fakeVersion("2.0.0", scheduled("package"), host),
            ],
            service,
         );
         await sched.tick(t0);
         await sched.tick(dueLater);
         expect(service.calls).toEqual([]);
      }
   });

   it("reads a loaded version's schedule and scope from the loaded copy", async () => {
      const loadedCopy = (scope: string) => ({
         ...fakePackage("v", { schedule: "* * * * *" }),
         getPackageMetadata: () => ({
            materialization: { scope, schedule: "* * * * *" },
            manifestLocation: null,
         }),
      });
      const run = async (scope: string) => {
         const service = fakeService();
         // Its publisher.json would arm nothing: only the loaded copy does.
         const env = fakeEnv(
            "env1",
            [],
            [fakeVersion("1.0.0", null), fakeVersion("2.0.0", null)],
         );
         env.peekVersion = (() => loadedCopy(scope)) as never;
         const sched = new MaterializationScheduler(
            fakeStore([env]),
            service,
            CONFIG,
            fakeCron(),
         );
         await sched.tick(t0);
         await sched.tick(dueLater);
         return service.calls.map((c) => c.opts.versionId).sort();
      };
      // Scope package: the newest loaded version only.
      expect(await run("package")).toEqual(["2.0.0"]);
      // Scope version: each loaded version.
      expect(await run("version")).toEqual(["1.0.0", "2.0.0"]);
   });

   it("skips a version with no schedule, with conflicting scopes, bound to a host's manifest, or bound by a host before", async () => {
      const service = fakeService();
      const sched = versionScheduler(
         [
            fakeVersion("1.0.0", { name: "v" }),
            fakeVersion("3.0.0", scheduled(), {
               manifestPath: "gs://bucket/m.json",
            }),
            fakeVersion("4.0.0", null),
            fakeVersion("6.0.0", scheduled(), { hostOwned: true }),
            fakeVersion("5.0.0", {
               name: "v",
               scope: "package",
               materialization: { scope: "version", schedule: "* * * * *" },
            }),
         ],
         service,
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls).toEqual([]);
   });

   it("warns once when a version's publisher.json cannot be read, and again after it was read", async () => {
      // A publish checked that file, so not reading it means the tree is
      // missing on disk. The version stays in the sweep, so the warning is
      // not repeated every tick.
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const service = fakeService();
         const v1 = fakeVersion("1.0.0", null);
         const sched = versionScheduler([v1], service);
         const unreadable = () =>
            (warn.mock.calls as unknown as unknown[][]).filter(
               ([message, fields]) =>
                  message === "materialization.schedule.skipped" &&
                  (fields as { reason?: string }).reason ===
                     "publisher_json_unreadable",
            );
         await sched.tick(t0);
         await sched.tick(dueLater);
         expect(service.calls).toEqual([]);
         expect(unreadable()).toHaveLength(1);
         expect(unreadable()[0][1]).toEqual({
            reason: "publisher_json_unreadable",
            environmentName: "env1",
            packageName: "v",
            versionId: "1.0.0",
         });

         v1.manifest = scheduled();
         await sched.tick(dueLater + 1);
         v1.manifest = null;
         await sched.tick(dueLater + 2);
         expect(unreadable()).toHaveLength(2);
      } finally {
         warn.mockRestore();
      }
   });

   it("reports a version whose publisher.json cannot be read as disarmed, with why, until it is read", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const v1 = fakeVersion("1.0.0", null);
         const sched = versionScheduler([v1], fakeService());
         const target = {
            environmentName: "env1",
            packageName: "v",
            versionId: "1.0.0",
         };
         await sched.tick(t0);
         expect(sched.scheduleStatus(target, "* * * * *")).toEqual({
            cron: "* * * * *",
            state: "disarmed",
            reason: "publisher_json_unreadable",
            failureStreak: 0,
         });
         expect(sched.schedulerStatus().schedules?.disarmed).toBe(1);

         v1.manifest = scheduled();
         await sched.tick(dueLater);
         expect(sched.scheduleStatus(target, "* * * * *").state).not.toBe(
            "disarmed",
         );
         expect(sched.schedulerStatus().schedules?.disarmed).toBe(0);
      } finally {
         warn.mockRestore();
      }
   });

   it("records a scope-package version that is not latest as not_latest, not counted disarmed, and arms it once latest moves to it", async () => {
      const latest: Record<string, string> = { v: "1.0.0" };
      const sched = new MaterializationScheduler(
         fakeStore([
            fakeEnv(
               "env1",
               [],
               [
                  fakeVersion("1.0.0", scheduled("package")),
                  fakeVersion("2.0.0", scheduled("package")),
               ],
               latest,
            ),
         ]),
         fakeService(),
         CONFIG,
         fakeCron(),
      );
      const v2 = {
         environmentName: "env1",
         packageName: "v",
         versionId: "2.0.0",
      };
      await sched.tick(t0);
      expect(sched.recordedSchedule(v2, "* * * * *")).toEqual({
         cron: "* * * * *",
         state: "disarmed",
         reason: "not_latest",
         failureStreak: 0,
      });
      // 1.0.0 is armed (due, by the status's own clock); 2.0.0 is not a
      // schedule of its own.
      const {
         armed = 0,
         due = 0,
         disarmed,
      } = sched.schedulerStatus().schedules ?? {};
      expect({ scheduled: armed + due, disarmed }).toEqual({
         scheduled: 1,
         disarmed: 0,
      });

      latest.v = "2.0.0";
      sched.latestMoved("env1", "v");
      // Until the next sweep it no longer claims which version is not
      // `latest`: the package's own view answers.
      expect(sched.recordedSchedule(v2, "* * * * *")).toBeUndefined();
      await sched.tick(t0 + 1);
      expect(sched.recordedSchedule(v2, "* * * * *")?.state).not.toBe(
         "disarmed",
      );
      expect(
         sched.recordedSchedule({ ...v2, versionId: "1.0.0" }, "* * * * *")
            ?.reason,
      ).toBe("not_latest");
   });

   it("records nothing it chose from a sweep that read latest before a move", async () => {
      const latest: Record<string, string> = { v: "1.0.0" };
      const env = fakeEnv(
         "env1",
         [],
         [
            fakeVersion("1.0.0", scheduled("package")),
            fakeVersion("2.0.0", scheduled("package")),
         ],
         latest,
      );
      const sched = new MaterializationScheduler(
         fakeStore([env]),
         fakeService(),
         CONFIG,
         fakeCron(),
      );
      // The move lands while the sweep reads the versions' publisher.json,
      // after it read `latest`.
      const versions = env.getVersionService()!;
      env.getVersionService = () => ({
         ...versions,
         publishedManifestOf: async (v: FakeVersion) => {
            if (latest.v === "1.0.0") {
               latest.v = "2.0.0";
               sched.latestMoved("env1", "v");
            }
            return versions.publishedManifestOf(v);
         },
      });
      await sched.tick(t0);
      // Neither the version it read as `latest` nor the one it read as not.
      for (const versionId of ["1.0.0", "2.0.0"]) {
         expect(
            sched.recordedSchedule(
               { environmentName: "env1", packageName: "v", versionId },
               "* * * * *",
            ),
         ).toBeUndefined();
      }
   });

   describe("a move of latest while a sweep is parked", () => {
      /** Two scope-package versions; `latest` starts at 1.0.0. */
      function moving(park: "manifest" | "anchor") {
         const latest: Record<string, string> = { v: "1.0.0" };
         const env = fakeEnv(
            "env1",
            [],
            [
               fakeVersion("1.0.0", scheduled("package")),
               fakeVersion("2.0.0", scheduled("package")),
            ],
            latest,
         );
         const service = fakeService();
         let release!: () => void;
         const gate = new Promise<void>((r) => (release = r));
         let first = true;
         /** Whether the parked sweep reached the gate. */
         const reached = () => !first;
         const parkOnce = async () => {
            if (first) {
               first = false;
               await gate;
            }
         };
         if (park === "manifest") {
            const versions = env.getVersionService()!;
            env.getVersionService = () => ({
               ...versions,
               publishedManifestOf: async (v: FakeVersion) => {
                  await parkOnce();
                  return versions.publishedManifestOf(v);
               },
            });
         } else {
            const read = service.getLatestScheduledFireAt;
            service.getLatestScheduledFireAt = async (
               ...args: Parameters<typeof read>
            ) => {
               await parkOnce();
               return read(...args);
            };
         }
         const sched = new MaterializationScheduler(
            fakeStore([env]),
            service,
            CONFIG,
            fakeCron(),
         );
         const at = (versionId: string) =>
            sched.recordedSchedule(
               { environmentName: "env1", packageName: "v", versionId },
               "* * * * *",
            );
         return {
            sched,
            at,
            /** Park a sweep, move `latest` (to 2.0.0), run a newer sweep. */
            async parkMoveAndSweep(moves: string[] = ["2.0.0"]) {
               const parked = sched.tick(t0);
               await new Promise((r) => setTimeout(r, 5));
               expect(reached()).toBe(true);
               for (const to of moves) {
                  latest.v = to;
                  sched.latestMoved("env1", "v");
               }
               await sched.tick(t0);
               // Wrapped: an async function returning the promise would
               // wait for it.
               return { parked };
            },
            release: () => release(),
         };
      }

      it("keeps what the newer sweep recorded when the parked one read a manifest", async () => {
         const m = moving("manifest");
         const { parked } = await m.parkMoveAndSweep();
         const v2 = m.at("2.0.0");
         expect(v2?.state).not.toBe("disarmed");
         expect(m.at("1.0.0")?.reason).toBe("not_latest");
         m.release();
         await parked;
         expect(m.at("2.0.0")).toEqual(v2);
         expect(m.at("1.0.0")?.reason).toBe("not_latest");
      });

      it("keeps what the newer sweep recorded when the parked one read its anchor", async () => {
         const m = moving("anchor");
         const { parked } = await m.parkMoveAndSweep();
         expect(m.at("1.0.0")?.reason).toBe("not_latest");
         m.release();
         await parked;
         expect(m.at("1.0.0")?.reason).toBe("not_latest");
         const { armed = 0, due = 0 } =
            m.sched.schedulerStatus().schedules ?? {};
         expect(armed + due).toBe(1);
      });

      it("keeps the newer sweep's arming when latest moved away and back during the parked one's anchor read", async () => {
         const m = moving("anchor");
         const { parked } = await m.parkMoveAndSweep(["2.0.0", "1.0.0"]);
         const v1 = m.at("1.0.0");
         expect(v1?.state).not.toBe("disarmed");
         expect(v1?.nextFireAt).toBeDefined();
         m.release();
         await parked;
         expect(m.at("1.0.0")).toEqual(v1);
      });
   });

   it("counts a version's invalid cron as its own, latest or not", async () => {
      const sched = new MaterializationScheduler(
         fakeStore([
            fakeEnv(
               "env1",
               [],
               [
                  fakeVersion("1.0.0", scheduled("package")),
                  fakeVersion("2.0.0", {
                     name: "v",
                     materialization: { scope: "package", schedule: "bad" },
                  }),
               ],
               { v: "1.0.0" },
            ),
         ]),
         fakeService(),
         CONFIG,
         fakeCron((expr) => expr !== "bad"),
      );
      await sched.tick(t0);
      expect(
         sched.recordedSchedule(
            { environmentName: "env1", packageName: "v", versionId: "2.0.0" },
            "bad",
         )?.reason,
      ).toBe("invalid_cron");
      expect(sched.schedulerStatus().schedules?.disarmed).toBe(1);
   });

   it("has no record of a schedule no sweep has reached", () => {
      const sched = versionScheduler([], fakeService());
      expect(
         sched.recordedSchedule(
            { environmentName: "env1", packageName: "v", versionId: "1.0.0" },
            "* * * * *",
         ),
      ).toBeUndefined();
   });

   it("leaves a package with no versions to the package sweep", async () => {
      const service = fakeService();
      const sched = new MaterializationScheduler(
         fakeStore([
            fakeEnv("env1", [fakePackage("p", { schedule: "* * * * *" })], []),
         ]),
         service,
         CONFIG,
         fakeCron(),
      );
      await sched.tick(t0);
      await sched.tick(dueLater);
      expect(service.calls.map((c) => [c.pkg, c.opts.versionId])).toEqual([
         ["p", undefined],
      ]);
   });

   it("a fire that never returns stalls only its own schedule; the others keep firing", async () => {
      // `b`'s fire hangs, as a fire waiting on a lock or a warehouse with no
      // bound would. Every later tick still fires `a`, and never `b` again.
      const service = fakeService({ lastFireAt: new Date(t0 - 10 * 60_000) });
      const fire = service.createMaterialization;
      service.createMaterialization = ((...args: Parameters<typeof fire>) => {
         const result = fire(...args);
         return args[1] === "b" ? new Promise(() => {}) : result;
      }) as typeof fire;
      const sched = makeScheduler(
         [
            fakePackage("a", { schedule: "* * * * *" }),
            fakePackage("b", { schedule: "* * * * *" }),
         ],
         service,
      );
      // Not awaited: it is the sweep that reached `b`, and stays there.
      void sched.tick(t0);
      await Bun.sleep(0);
      for (let i = 1; i <= 3; i++) await sched.tick(t0 + i * 61_000);
      expect(service.calls.map((c) => c.pkg)).toEqual([
         "a",
         "b",
         "a",
         "a",
         "a",
      ]);
   });

   it("warns once when a schedule is skipped behind its own fire that has not returned, and once more when it does", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const service = fakeService();
         let release: () => void = () => {};
         const held = new Promise<void>((resolve) => (release = resolve));
         const fire = service.createMaterialization;
         service.createMaterialization = ((
            ...args: Parameters<typeof fire>
         ) => {
            fire(...args);
            return held.then(() => ({ id: "run-held" }));
         }) as typeof fire;
         const sched = makeScheduler(
            [fakePackage("p", { schedule: "* * * * *" })],
            service,
         );
         const skipWarns = () =>
            (warn.mock.calls as unknown as unknown[][]).filter(([message]) =>
               String(message).includes("skipped a due schedule"),
            );
         const settledWarns = () =>
            (warn.mock.calls as unknown as unknown[][]).filter(([message]) =>
               String(message).includes("has finished"),
            );
         await sched.tick(t0);
         const stuck = sched.tick(dueLater);
         await sched.tick(dueLater + 1);
         await sched.tick(dueLater + 2);
         expect(service.calls).toHaveLength(1);
         expect(skipWarns()).toHaveLength(1);
         expect(skipWarns()[0][1]).toHaveProperty("runningForMs");
         expect(settledWarns()).toHaveLength(0);

         release();
         await stuck;
         expect(settledWarns()).toHaveLength(1);
         expect(settledWarns()[0][1]).toMatchObject({ skippedFires: 2 });
         await sched.tick(dueLater + 3);
         expect(settledWarns()).toHaveLength(1);
      } finally {
         warn.mockRestore();
      }
   });
});
