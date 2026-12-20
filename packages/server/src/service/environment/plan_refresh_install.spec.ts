// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection edit's plan refresh (`connectionsChanged`, server-domain.md
 * §3.2): the plan is derived with no lock held, and installed under the
 * package's lock, only while no later connection edit has landed. Real
 * packages loaded through a real Environment.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { Environment } from "./environment";
import { Package } from "../package/package";
import { parsePackageName } from "../core/identity";
import { UPSTREAM_CHECK_INCOMPLETE } from "../materialization/domain/omitted_sources";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";

const ENV_ID = "env-1";
const PKG = "sales";
const MODEL = `##! experimental.persistence
#(materialize) name="daily"
source: daily is duck.sql("SELECT 1 AS id, 2 AS amount") -> { select: id, amount }
`;

/** A DuckDB connection whose digest is `fingerprint`. */
function duck(fingerprint: string) {
   return {
      name: "duck",
      type: "duckdb",
      fingerprint,
      duckdbConnection: { setupSQL: "SELECT 1" },
   };
}

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let restoreSettings: () => void;
const opened: Environment[] = [];

beforeEach(async () => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   ({ root, envPath, db, repo } = await openTempStorage("plan-install-", {
      id: ENV_ID,
      name: "testEnv",
   }));
});

afterEach(async () => {
   mock.restore();
   for (const env of opened.splice(0)) await env.closeAllConnections();
   restoreSettings();
   await disposeTempStorage({ db, root });
});

async function publishedVersion(): Promise<{ env: Environment; v1: Package }> {
   const env = await Environment.create("testEnv", envPath, [
      duck("data-1") as never,
   ]);
   opened.push(env);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   const location = path.join(root, "sources", "1.0.0");
   writePackageFiles(
      location,
      { "model.malloy": MODEL },
      { manifest: { name: PKG, version: "1.0.0" } },
   );
   const { loaded } = await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion: "on-publish" },
   );
   return { env, v1: loaded };
}

async function editConnection(env: Environment, fingerprint: string) {
   await env.update({
      name: "testEnv",
      connections: [duck(fingerprint)],
   } as never);
}

/** The plan serving reads, by identity: a new one is a new install. */
function servingPlan(pkg: Package): unknown {
   return (
      pkg.materialization() as unknown as {
         plan: { servingPlan(): unknown };
      }
   ).plan.servingPlan();
}

function addresses(pkg: Package): string[] {
   return Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
      (s) => s.sourceEntityId,
   );
}

type RefreshOptions = NonNullable<Parameters<Package["refreshBuildPlan"]>[0]>;

describe("a connection edit's plan refresh", () => {
   it("installs the plan it derived under the package's lock, not while a load or bind holds it", async () => {
      const { env, v1 } = await publishedVersion();
      const before = servingPlan(v1);
      const original = Package.prototype.refreshBuildPlan;
      let derivedAt: (() => void) | undefined;
      const derived = new Promise<void>((resolve) => (derivedAt = resolve));
      spyOn(Package.prototype, "refreshBuildPlan").mockImplementation(function (
         this: Package,
         options?: RefreshOptions,
      ) {
         if (this !== v1 || !options?.install) {
            return original.call(this, options);
         }
         const install = options.install;
         return original.call(this, {
            ...options,
            install: (apply) => {
               derivedAt?.();
               return install(apply);
            },
         });
      });
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      let locked!: () => void;
      const lockTaken = new Promise<void>((resolve) => (locked = resolve));
      await editConnection(env, "data-2");
      const holding = env.withPackageLock(PKG, async () => {
         locked();
         await held;
      });
      await lockTaken;
      // The derivation finishes while the lock is held (or, without the
      // lock, the plan changes): either ends the wait.
      const deadline = Date.now() + 20_000;
      let installedEarly = false;
      await Promise.race([
         derived,
         (async () => {
            while (Date.now() < deadline) {
               if (servingPlan(v1) !== before) {
                  installedEarly = true;
                  return;
               }
               await new Promise((r) => setTimeout(r, 10));
            }
         })(),
      ]);
      await new Promise((r) => setTimeout(r, 100));
      expect(installedEarly).toBe(false);
      expect(servingPlan(v1)).toBe(before);

      release();
      await holding;
      await v1.whenBuildPlanCurrent();
      expect(servingPlan(v1)).not.toBe(before);
   }, 30_000);

   it("does not install a plan a later connection edit overtook; the later edit's refresh installs", async () => {
      const { env, v1 } = await publishedVersion();
      const before = servingPlan(v1);
      const beforeAddresses = addresses(v1);
      const original = Package.prototype.refreshBuildPlan;
      let calls = 0;
      let openSecond!: () => void;
      const second = new Promise<void>((resolve) => (openSecond = resolve));
      let firstDone!: (installed: boolean) => void;
      const first = new Promise<boolean>((resolve) => (firstDone = resolve));
      spyOn(Package.prototype, "refreshBuildPlan").mockImplementation(
         async function (this: Package, options?: RefreshOptions) {
            if (this !== v1 || !options?.install) {
               return original.call(this, options);
            }
            calls++;
            if (calls === 1) {
               const install = options.install;
               const installed = await original.call(this, {
                  ...options,
                  // Derived under data-2; another edit lands before it
                  // installs.
                  install: async (apply) => {
                     await editConnection(env, "data-3");
                     return install(apply);
                  },
               });
               firstDone(installed);
               return installed;
            }
            await second;
            return original.call(this, options);
         },
      );
      await editConnection(env, "data-2");
      expect(await first).toBe(false);
      // Still the pre-edit plan, still stale: readers wait rather than read
      // a plan derived for data-2, which no longer is.
      expect(servingPlan(v1)).toBe(before);
      expect(addresses(v1)).toEqual(beforeAddresses);
      expect(v1.materialization().plan.isStale()).toBe(true);

      openSecond();
      await v1.whenBuildPlanCurrent();
      expect(calls).toBe(2);
      expect(servingPlan(v1)).not.toBe(before);
      // A fingerprint feeds no stored address: the new plan's are the same.
      expect(addresses(v1)).toEqual(beforeAddresses);
   }, 30_000);

   it("is queued again, for every connection its plan builds on, when more edits landed meanwhile than are kept", async () => {
      const { env, v1 } = await publishedVersion();
      const before = servingPlan(v1);
      const original = Package.prototype.refreshBuildPlan;
      let calls = 0;
      spyOn(Package.prototype, "refreshBuildPlan").mockImplementation(
         async function (this: Package, options?: RefreshOptions) {
            if (this !== v1 || !options?.install) {
               return original.call(this, options);
            }
            calls++;
            if (calls > 1) return original.call(this, options);
            const install = options.install;
            return original.call(this, {
               ...options,
               install: async (apply) => {
                  // More edits than are kept, each of a connection this
                  // plan does not build on, so none queues it again.
                  const internals = env as unknown as {
                     refreshBuildPlans(changed: ReadonlySet<string>): void;
                  };
                  for (let i = 0; i < 70; i++) {
                     internals.refreshBuildPlans(new Set([`other_${i}`]));
                  }
                  return install(apply);
               },
            });
         },
      );
      await editConnection(env, "data-2");
      await v1.whenBuildPlanCurrent();
      expect(calls).toBe(2);
      expect(servingPlan(v1)).not.toBe(before);
   }, 30_000);
});

/** Hold `pkg`'s lock until released; resolves once it is held. */
async function holdPackageLock(
   env: Environment,
): Promise<{ release: () => void; held: Promise<void> }> {
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   let locked!: () => void;
   const taken = new Promise<void>((resolve) => (locked = resolve));
   const held = env.withPackageLock(PKG, async () => {
      locked();
      await gate;
   });
   await taken;
   return { release, held };
}

/** Whether `changed` turns true within a second (polled). */
async function becomes(changed: () => boolean): Promise<boolean> {
   const deadline = Date.now() + 1_000;
   while (Date.now() < deadline) {
      if (changed()) return true;
      await new Promise((r) => setTimeout(r, 10));
   }
   return changed();
}

describe("a plan refresh outside the connection-edit queue", () => {
   it("the timed re-derivation of an upstream check left incomplete installs under the package's lock", async () => {
      const env = await Environment.create("testEnv", envPath, [
         duck("data-1") as never,
      ]);
      opened.push(env);
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG } },
      );
      await env.addPackage(PKG);
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const before = servingPlan(pkg);
      // The plan left a source out because an upstream read was turned away.
      const getBuildPlan = pkg.getBuildPlan.bind(pkg) as (options?: {
         mechanism?: string;
      }) => ReturnType<Package["getBuildPlan"]>;
      const incomplete = spyOn(pkg, "getBuildPlan").mockImplementation(
         ((options?: { mechanism?: string }) => {
            const plan = getBuildPlan(options);
            return plan && options?.mechanism === "stored"
               ? {
                    ...plan,
                    omittedSources: [
                       { reason: UPSTREAM_CHECK_INCOMPLETE } as never,
                    ],
                 }
               : plan;
         }) as never,
      );
      const { release, held } = await holdPackageLock(env);
      const timers = env as unknown as {
         refusedRecheckBaseMs: number;
         refusedRecheckMaxMs: number;
         scheduleIncompleteUpstreamRefresh(pkg: Package): void;
      };
      timers.refusedRecheckBaseMs = 1;
      timers.refusedRecheckMaxMs = 1;
      timers.scheduleIncompleteUpstreamRefresh(pkg);
      // The re-derivation is quick; while the lock is held it installs
      // nothing.
      expect(await becomes(() => servingPlan(pkg) !== before)).toBe(false);
      incomplete.mockRestore();
      release();
      await held;
      expect(await becomes(() => servingPlan(pkg) !== before)).toBe(true);
   }, 30_000);

   it("the plan a rebind after drift derives installs under the package's lock", async () => {
      const env = await Environment.create("testEnv", envPath, [
         duck("data-1") as never,
      ]);
      opened.push(env);
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG } },
      );
      await env.addPackage(PKG);
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const before = servingPlan(pkg);
      const { release, held } = await holdPackageLock(env);
      // A stored read found a bound table not as its bind did: the tables
      // are read again, and the plan derived again from what that binds.
      (
         pkg.materialization() as unknown as {
            binding: { onIncompatible(handles: string[]): void };
         }
      ).binding.onIncompatible([]);
      expect(await becomes(() => servingPlan(pkg) !== before)).toBe(false);
      expect(pkg.materialization().plan.isStale()).toBe(true);
      release();
      await held;
      expect(await becomes(() => servingPlan(pkg) !== before)).toBe(true);
      expect(pkg.materialization().plan.isStale()).toBe(false);
   }, 30_000);
});
