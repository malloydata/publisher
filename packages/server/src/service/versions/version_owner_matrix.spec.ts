// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P0 characterization (docs/design/server-domain.md §1.4, §1.5): who owns a version
 * today, and where the binding's facts live. Today "host-owned" is answered
 * by four homes ORed together (Environment.isHostOwned: a bound manifest, the
 * copy's own mark, the environment's in-memory key set; and the row's
 * `hostOwned`, read at load), so ownership is inferred from binding state.
 * SD-P3's SD-H1 makes `ownerPolicy(versionSlot.owner)` the one reader and SD-H2
 * persists one
 * `owner`; the rows labelled below are what those phases change on purpose.
 *
 * One row per way a version reaches a state, each read through the same four
 * observations: the environment's answer for the resident copy, the copy's
 * own mark, the row, and the binding the copy reports.
 */

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import fsp from "fs/promises";
import path from "path";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";
import { parsePackageName } from "../core/identity";
import type { ManifestPreread } from "../materialization";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

interface Observed {
   envSaysHostOwned: boolean;
   copyMark: boolean;
   rowHostOwned: boolean | undefined;
   copyManifest: string | null;
   rowManifest: string | null;
}

async function observe(pkg: string, versionId: string): Promise<Observed> {
   const org = await server!.environment("org");
   const versions = org.getVersionService()!;
   const copy = (await versions.getLoaded(pkg, versionId))!.loaded;
   const row = (await versions.getVersion(pkg, versionId)) as {
      hostOwned?: boolean;
      manifestPath: string | null;
   };
   const shown = (p: string | null | undefined) =>
      p ? path.basename(p) : null;
   return {
      envSaysHostOwned: org.isHostOwned(copy),
      copyMark: copy.materialization().isHostOwned(),
      rowHostOwned: row.hostOwned,
      copyManifest: shown(copy.getManifestLocation()),
      rowManifest: shown(row.manifestPath),
   };
}

function manifestFile(name = "manifest.json"): string {
   const file = path.join(server!.root, name);
   fs.writeFileSync(
      file,
      JSON.stringify({ builtAt: "2026-01-01T00:00:00.000Z", entries: {} }),
   );
   return file;
}

async function boot(): Promise<DomainServer> {
   server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
   return server;
}

function publish(v: string, manifestLocation?: string) {
   return server!.packages.addPackage("org", {
      name: "sales",
      location: server!.source("sales", v),
      ...(manifestLocation ? { manifestLocation } : {}),
   });
}

const STANDALONE: Observed = {
   envSaysHostOwned: false,
   copyMark: false,
   rowHostOwned: false,
   copyManifest: null,
   rowManifest: null,
};

describe("the owner matrix", () => {
   it("a plain publish is standalone everywhere", async () => {
      await boot();
      await publish("1.0.0");
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   // characterizes current behaviour; SD-H4 changes this (a bind on a
   // standalone slot no longer adopts it). Until then it is the implicit
   // adopt, as host:legacy.
   it("a publish that binds a manifest makes the version host-owned in all four homes", async () => {
      await boot();
      await publish("1.0.0", manifestFile());
      expect(await observe("sales", "1.0.0")).toEqual({
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
         copyManifest: "manifest.json",
         rowManifest: "manifest.json",
      });
   });

   // characterizes current behaviour; SD-H4 changes this.
   it("a manifest put on a standalone version adopts it, and a clear keeps it host-owned, serving live", async () => {
      await boot();
      await publish("1.0.0");
      await server!.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: manifestFile(),
      });
      await server!.settle();
      expect((await observe("sales", "1.0.0")).envSaysHostOwned).toBe(true);
      await server!.versions.setManifest("org", "sales", "1.0.0", {
         manifestLocation: null,
      });
      await server!.settle();
      expect(await observe("sales", "1.0.0")).toEqual({
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
         copyManifest: null,
         rowManifest: null,
      });
   });

   it("an instructed run's commit marks the version host-owned without a manifest, and the row carries it across a restart", async () => {
      await boot();
      await publish("1.0.0");
      const org = await server!.environment("org");
      await org.markVersionHostOwned("sales", "1.0.0");
      expect(await observe("sales", "1.0.0")).toEqual({
         ...STANDALONE,
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
      });
      await server!.restart();
      await server!.settle();
      expect(await observe("sales", "1.0.0")).toEqual({
         ...STANDALONE,
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
      });
   });

   it("an eviction and a reload keep the mark: the next copy reads it from the row", async () => {
      await boot();
      await publish("1.0.0");
      await publish("1.1.0");
      const org = await server!.environment("org");
      await org.markVersionHostOwned("sales", "1.0.0");
      const versions = org.getVersionService()!;
      const before = versions.cache.peek("sales", "1.0.0");
      org.unloadVersionForMemory("sales", "1.0.0");
      await server!.settle();
      expect(versions.cache.peek("sales", "1.0.0")).toBeUndefined();
      const observed = await observe("sales", "1.0.0");
      expect(versions.cache.peek("sales", "1.0.0")).not.toBe(before);
      expect(observed).toEqual({
         ...STANDALONE,
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
      });
   });

   it("a version delete forgets the host mark: a republish under the same id is standalone", async () => {
      await boot();
      await publish("1.0.0");
      await publish("1.1.0");
      const org = await server!.environment("org");
      await org.markVersionHostOwned("sales", "1.0.0");
      await server!.versions.deleteVersion("org", "sales", "1.0.0");
      await server!.settle();
      await publish("1.0.0");
      await server!.settle();
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   // SD-P3-B(iii) changed this: the bind's adopt is written row first and
   // strictly (composite 9), so a bind whose row write fails is refused and
   // undone, and the memory-only state is no longer reachable this way.
   // Whether the bind binds the copy served or a copy it loads itself (one
   // bound as it loads, which marks leniently), it adopts strictly.
   /** A request's read of a signed manifest URL: bound from it, never fetched. */
   function signedRead(): ManifestPreread {
      return {
         location: manifestFile(),
         read: async () => ({
            tableNameManifest: {},
            extractEntries: {},
            digest: "signed",
         }),
      };
   }

   async function withRowWriteFailing(
      bind: () => Promise<unknown>,
   ): Promise<unknown> {
      const repository = (
         server!.store as unknown as {
            storageManager: { getRepository(): Record<string, unknown> };
         }
      ).storageManager.getRepository();
      const markSpy = spyOn(
         repository as { markVersionHostOwned(): Promise<void> },
         "markVersionHostOwned",
      ).mockImplementation(async () => {
         throw new Error("store busy");
      });
      try {
         const refused = await bind().catch((error: unknown) => error);
         await server!.settle();
         // The injected failure ran: without it the row write would succeed.
         expect(markSpy).toHaveBeenCalled();
         return refused;
      } finally {
         markSpy.mockRestore();
      }
   }

   function bindWithRowWriteFailing(): Promise<unknown> {
      return withRowWriteFailing(() =>
         server!.versions.setManifest("org", "sales", "1.0.0", {
            manifestLocation: manifestFile(),
         }),
      );
   }

   it("a bind whose host-owned row write fails is refused and leaves the version standalone everywhere", async () => {
      await boot();
      await publish("1.0.0");
      expect(await bindWithRowWriteFailing()).toBeInstanceOf(Error);
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   it("a bind of a version not loaded, whose host-owned row write fails, is refused and leaves it standalone everywhere", async () => {
      await boot();
      await publish("1.0.0");
      const org = await server!.environment("org");
      org.getVersionService()!.cache.evict("sales", "1.0.0");
      expect(await bindWithRowWriteFailing()).toBeInstanceOf(Error);
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   it("a signed-read bind of a version not loaded, whose host-owned row write fails, is refused and leaves it standalone everywhere", async () => {
      await boot();
      await publish("1.0.0");
      const versions = (await server!.environment("org")).getVersionService()!;
      versions.cache.evict("sales", "1.0.0");
      const preread = signedRead();
      const refused = await withRowWriteFailing(() =>
         versions.setManifest(
            "sales",
            "1.0.0",
            preread.location,
            undefined,
            undefined,
            preread,
         ),
      );
      expect(refused).toBeInstanceOf(Error);
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   it("a re-publish naming a signed read, of a version not loaded, whose host-owned row write fails, is refused and leaves it standalone everywhere", async () => {
      await boot();
      await publish("1.0.0");
      const versions = (await server!.environment("org")).getVersionService()!;
      versions.cache.evict("sales", "1.0.0");
      const preread = signedRead();
      const refused = await withRowWriteFailing(() =>
         versions.publish(
            "sales",
            async (stagingPath) => {
               await fsp.cp(server!.source("sales", "1.0.0"), stagingPath, {
                  recursive: true,
               });
            },
            {
               sourceLocation: server!.source("sales", "1.0.0"),
               manifestLocation: preread.location,
               manifestPreread: preread,
               promotion: "on-publish",
            },
         ),
      );
      expect(refused).toBeInstanceOf(Error);
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   // A bind of a version not loaded loads its copy before the version's
   // lock, under the manifest it names. That copy is adopted only by the
   // bind, under the lock: one refused there leaves no owner behind.
   async function coldBindRefusedUnderLock(
      landing: (versionId: string) => Promise<unknown>,
   ): Promise<string> {
      await boot();
      await publish("1.0.0");
      await publish("1.1.0");
      const versions = (await server!.environment("org")).getVersionService()!;
      const target = "1.0.0";
      versions.cache.evict("sales", target);
      const internals = versions as unknown as {
         withVersionWrite: (...args: unknown[]) => Promise<unknown>;
      };
      const original = internals.withVersionWrite;
      let landed = false;
      internals.withVersionWrite = async function (...args: unknown[]) {
         // Between the copy's load and the bind's lock.
         if (!landed) {
            landed = true;
            await landing(target);
         }
         return original.apply(versions, args);
      };
      let refused: unknown;
      try {
         refused = await versions
            .setManifest("sales", target, manifestFile())
            .catch((error: unknown) => error);
      } finally {
         internals.withVersionWrite = original;
      }
      await server!.settle();
      expect(landed).toBe(true);
      expect(refused).toBeInstanceOf(Error);
      return target;
   }

   it("a bind of a version not loaded, archived after its copy loaded and before the lock, is refused and leaves it standalone everywhere", async () => {
      const versions = () =>
         server!.environment("org").then((org) => org.getVersionService()!);
      const target = await coldBindRefusedUnderLock(async (v) =>
         (await versions()).setArchived("sales", v, true),
      );
      await (await versions()).setArchived("sales", target, false);
      expect(await observe("sales", target)).toEqual(STANDALONE);
   });

   it("a bind of a version not loaded, deleted while its copy binds before the lock, leaves nothing of the host for the same id published again", async () => {
      await boot();
      await publish("1.0.0");
      await publish("1.1.0");
      const org = await server!.environment("org");
      const versions = org.getVersionService()!;
      versions.cache.evict("sales", "1.0.0");
      // The delete lands as the copy loaded ahead of the lock binds the
      // manifest, before that bind could mark anything.
      const coordinator = (org as unknown as Record<string, unknown>)
         .bindingCoordinator as { apply: (...args: unknown[]) => unknown };
      const apply = coordinator.apply;
      let deleted = false;
      coordinator.apply = async function (...args: unknown[]) {
         if (!deleted && args[1] === "bindManifestUncounted") {
            deleted = true;
            await server!.versions.deleteVersion("org", "sales", "1.0.0");
         }
         return apply.apply(coordinator, args);
      };
      let refused: unknown;
      try {
         refused = await versions
            .setManifest("sales", "1.0.0", manifestFile())
            .catch((error: unknown) => error);
      } finally {
         coordinator.apply = apply;
      }
      await server!.settle();
      expect(deleted).toBe(true);
      expect(refused).toBeInstanceOf(Error);
      await publish("1.0.0");
      await server!.settle();
      expect(await observe("sales", "1.0.0")).toEqual(STANDALONE);
   });

   it("a bind of a version not loaded adopts it under the lock: host-owned everywhere", async () => {
      await boot();
      await publish("1.0.0");
      const versions = (await server!.environment("org")).getVersionService()!;
      versions.cache.evict("sales", "1.0.0");
      await versions.setManifest("sales", "1.0.0", manifestFile());
      await server!.settle();
      expect(await observe("sales", "1.0.0")).toEqual({
         envSaysHostOwned: true,
         copyMark: true,
         rowHostOwned: true,
         copyManifest: "manifest.json",
         rowManifest: "manifest.json",
      });
   });

   it("an unversioned package has no row and no mark: its bound manifest alone makes it host-owned, and a clear ends it", async () => {
      server = await bootDomainServer([{ name: "dev", packages: ["u"] }], {
         PUBLISHER_WATCH: "dev",
      });
      const dev = await server.environment("dev");
      const manifest = manifestFile();
      await server.packages.updatePackage("dev", "u", {
         name: "u",
         manifestLocation: manifest,
      });
      await server.settle();
      const bound = await dev.getPackage(parsePackageName("u"), false);
      expect([
         dev.isHostOwned(bound),
         bound.materialization().isHostOwned(),
      ]).toEqual([true, false]);
      await server.packages.updatePackage("dev", "u", {
         name: "u",
         manifestLocation: null,
      });
      await server.settle();
      const live = await dev.getPackage(parsePackageName("u"), false);
      expect([
         dev.isHostOwned(live),
         live.materialization().isHostOwned(),
      ]).toEqual([false, false]);
   });
});

describe("the binding's facts, per copy", () => {
   // characterizes current behaviour; SD-P6 (SD-K-D3) changes this (the
   // binding belongs to the VersionSlot; a Copy holds only the snapshot it compiled over).
   it("a re-check replaces the resident copy, and the new copy carries the binding again", async () => {
      await boot();
      await publish("1.0.0", manifestFile());
      const org = await server!.environment("org");
      const versions = org.getVersionService()!;
      const before = versions.cache.peek("sales", "1.0.0")!;
      await org.recheckVersion("sales", "1.0.0", "route");
      await server!.settle();
      const after = versions.cache.peek("sales", "1.0.0")!;
      expect(after).not.toBe(before);
      expect(path.basename(after.getManifestLocation() ?? "")).toBe(
         "manifest.json",
      );
      expect(path.basename(before.getManifestLocation() ?? "")).toBe(
         "manifest.json",
      );
      expect(after.materialization().isHostOwned()).toBe(true);
   });
});
