// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P0 characterization (docs/design/server-domain.md §1.2, §2.1): today's registries
 * and lock maps, their keys (case folding included), which of them outlive
 * what they key, and where an identity's object is replaced rather than
 * updated in place. SD-P1 (one object per identity) and SD-P2a (locks as
 * fields)
 * restructure all of this; each test labelled "characterizes current
 * behaviour" pins what a named phase or point fix changes on purpose.
 */

import { afterEach, describe, expect, it } from "bun:test";
import { EnvironmentNotFoundError } from "../errors";
import {
   bootDomainServer,
   type DomainServer,
   gate,
   settlesWithin,
} from "../test_helpers/domain_harness";
import { parseEnvironmentName } from "./identity";
import { KeyedLock } from "./locks";
import { TableClaims } from "./materialization/run/table_claims";
import { withOwnedNameLock } from "./materialization/run/table_ownership";
import { versionSpellingKey } from "./versions/semver";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

/** Whether `second` waits while `first` holds its lock. */
async function serializes(
   first: (fn: () => Promise<void>) => Promise<void>,
   second: (fn: () => Promise<void>) => Promise<void>,
): Promise<boolean> {
   const held = gate();
   const entered = gate();
   const holding = first(async () => {
      entered.open();
      await held.promise;
   });
   await entered.promise;
   const waiting = second(async () => {});
   // A lock taken by a trivial holder is granted at once when free.
   const waited = !(await settlesWithin(waiting, 200));
   held.open();
   await holding;
   await waiting;
   return waited;
}

function lockMapKeys(owner: object, field: string): string[] {
   return [...(owner as Record<string, Map<string, unknown>>)[field].keys()];
}

describe("the environment registry", () => {
   it("is keyed by the exact name: a case variant is not found", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await expect(
         server.store.getEnvironment(parseEnvironmentName("ORG"), false),
      ).rejects.toBeInstanceOf(EnvironmentNotFoundError);
   });

   it("refuses a case variant of a loaded environment on a create", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await expect(
         server.store.addEnvironment({ name: "Org", connections: [] } as never),
      ).rejects.toThrow();
      expect(server.store.peekEnvironment("Org")).toBeUndefined();
   });

   // SD-F8 (0.26.1, #2632): a create holds the environment's SD-L0, keyed by
   // the folded name, so the second of two concurrent case-variant creates
   // meets the first one's environment and is refused, as it is in turn.
   it("refuses the second of two concurrent case-variant creates", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const results = await Promise.allSettled([
         server.store.addEnvironment({
            name: "Sales",
            connections: [],
         } as never),
         server.store.addEnvironment({
            name: "sales",
            connections: [],
         } as never),
      ]);
      expect(results.map((r) => r.status)).toEqual(["fulfilled", "rejected"]);
      expect(server.store.peekEnvironment("Sales")).toBeDefined();
      expect(server.store.peekEnvironment("sales")).toBeUndefined();
   });

   it("keeps one object across a PATCH and a reload", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const before = await server.environment("org");
      await server.store.updateEnvironment("org", {
         name: "org",
         readme: "patched",
      } as never);
      expect(server.store.peekEnvironment("org")).toBe(before);
   });

   it("keeps one object across a reload=true (the reload updates it in place)", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const before = await server.environment("org");
      const after = await server.store.getEnvironment(
         parseEnvironmentName("org"),
         true,
      );
      expect(after).toBe(before);
   });

   // characterizes current behaviour; SD-P1 changes this (a delete marks the
   // object dead; a create of the name is a new object, and the old one
   // answers Gone).
   it("a delete and a create of one name leave two objects over one directory, the old one unmarked", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.store.addEnvironment({
         name: "temp",
         connections: [],
      } as never);
      const old = server.store.peekEnvironment("temp")!;
      await server.store.deleteEnvironment("temp");
      expect(server.store.peekEnvironment("temp")).toBeUndefined();
      await server.store.addEnvironment({
         name: "temp",
         connections: [],
      } as never);
      const recreated = server.store.peekEnvironment("temp")!;
      expect(recreated).not.toBe(old);
      expect(recreated.getEnvironmentPath()).toBe(old.getEnvironmentPath());
      // Nothing says the old one is gone: it still answers.
      expect(old.getEnvironmentName()).toBe("temp");
      expect(old.catalogId()).not.toBe(recreated.catalogId());
   });

   it("a recreated environment inherits none of the deleted one's packages or versions", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.store.addEnvironment({
         name: "temp",
         connections: [],
      } as never);
      await server.packages.addPackage("temp", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      await server.settle();
      await server.store.deleteEnvironment("temp");
      await server.store.addEnvironment({
         name: "temp",
         connections: [],
      } as never);
      await server.settle();
      expect(await server.packages.listPackages("temp")).toEqual([]);
      const versions = await server.versionService("temp");
      expect(await versions.isVersioned("sales")).toBe(false);
   });

   it("drops an environment's SD-L0 mutex once nobody holds or waits for it", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.store.getEnvironment(parseEnvironmentName("org"), true);
      await Promise.resolve();
      expect(lockMapKeys(server.store, "environmentMutexes")).toEqual([]);
   });
});

describe("the version rules' object", () => {
   // SD-P2a (SD-Q6, Appendix F's rebindRow): one object for the
   // environment's whole life, rebound in place when the row id changes.
   it("is kept, and rebound in place, when the environment is bound to another row id", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const before = org.getVersionService()!;
      const registry = (
         before as unknown as {
            registry: Parameters<typeof org.bindVersions>[0];
         }
      ).registry;
      const hooks = { downloaderFor: () => async () => {} };
      expect(org.bindVersions(registry, org.catalogId()!, hooks)).toBe(before);
      const rebound = org.bindVersions(registry, "another-row-id", hooks);
      expect(rebound).toBe(before);
      expect(org.getVersionService()).toBe(before);
      expect(org.catalogId()).toBe("another-row-id");
      expect(
         (before as unknown as { environmentId: string }).environmentId,
      ).toBe("another-row-id");
   });

   // SD-P2a (SD-Q6, Appendix F): a labelled behaviour change.
   it("across a row-id change, keeps its version locks and pending rebinds, forgets the old row's records and releases its copies", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const before = org.getVersionService()!;
      await before.cache.get("anchor", "1.0.0");
      const state = before as unknown as {
         registry: Parameters<typeof org.bindVersions>[0];
         pendingRebinds: Map<string, unknown>;
         records: Map<string, unknown>;
         latestSeen: Map<string, unknown>;
      };
      await before.latestOf("anchor");
      expect(state.records.size).toBeGreaterThan(0);
      state.pendingRebinds.set("anchor@1.0.0", {});
      const hooks = { downloaderFor: () => async () => {} };
      // A lock held across the rebind still excludes the rebound object.
      const held = gate();
      const entered = gate();
      const holding = before.withVersionLock("anchor", "1.0.0", async () => {
         entered.open();
         await held.promise;
      });
      await entered.promise;
      const rebound = org.bindVersions(state.registry, "another-row-id", hooks);
      const waiting = rebound.withVersionLock(
         "anchor",
         "1.0.0",
         async () => {},
      );
      expect(await settlesWithin(waiting, 200)).toBe(false);
      held.open();
      await holding;
      await waiting;
      expect(state.pendingRebinds.has("anchor@1.0.0")).toBe(true);
      state.pendingRebinds.delete("anchor@1.0.0");
      expect(state.records.size).toBe(0);
      expect(state.latestSeen.size).toBe(0);
      expect(before.cache.loadedVersionsOf("anchor")).toEqual([]);
   });
});

describe("the package and version lock keys", () => {
   // SD-F12 (0.26.1, #2632): the package part of SD-L2, SD-L3 and SD-L3' is folded
   // (lockKeyOf).
   it("SD-L2 is keyed by the folded package name: Sales and sales serialize", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      expect(
         await serializes(
            (fn) => org.withPackageLock("Sales", fn),
            (fn) => org.withPackageLock("sales", fn),
         ),
      ).toBe(true);
      expect(
         await serializes(
            (fn) => org.withPackageLock("sales", fn),
            (fn) => org.withPackageLock("other", fn),
         ),
      ).toBe(false);
      expect(lockMapKeys(org, "packageMutexes")).not.toContain("Sales");
   });

   it("SD-L3 folds the package name and the version's spelling", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const versions = await server.versionService("org");
      const lock = (pkg: string, v: string) => (fn: () => Promise<void>) =>
         versions.withVersionLock(pkg, v, fn);
      expect(
         await serializes(
            lock("sales", "1.0.0-RC1"),
            lock("sales", "1.0.0-rc1"),
         ),
      ).toBe(true);
      expect(
         await serializes(lock("sales", "01.0.0"), lock("sales", "1.0.0")),
      ).toBe(true);
      // SD-F12 (#2632).
      expect(
         await serializes(lock("Sales", "1.0.0"), lock("sales", "1.0.0")),
      ).toBe(true);
      expect(
         lockMapKeys(versions, "versionLocks")
            .filter((k) => k.toLowerCase().startsWith("sales@"))
            .sort(),
      ).toEqual(["sales@1.0.0", "sales@1.0.0-rc1"]);
   });

   it("the version spelling key (today's slot key) folds case and numeric padding, and keeps build metadata", () => {
      expect(
         [
            "1.0.0",
            "01.0.0",
            "1.0.0-RC1",
            "1.0.0-rc.01",
            "1.0.0+Build.7",
            "1.0.0-Beta+exp.SHA",
         ].map(versionSpellingKey),
      ).toEqual([
         "1.0.0",
         "1.0.0",
         "1.0.0-rc1",
         "1.0.0-rc.1",
         "1.0.0+build.7",
         "1.0.0-beta+exp.sha",
      ]);
   });

   it("SD-L4 (the package's table lock) is keyed by environment id and package name as spelled", async () => {
      const claims = new TableClaims(() => {
         throw new Error("no store is read under the lock alone");
      });
      const lock = (env: string, pkg: string) => (fn: () => Promise<void>) =>
         claims.withTableLock(env, pkg, fn);
      expect(await serializes(lock("e1", "sales"), lock("e1", "sales"))).toBe(
         true,
      );
      // characterizes current behaviour; v1's storage changes this (its
      // track B1: one active run per Slot, a unique key in the catalog).
      expect(await serializes(lock("e1", "Sales"), lock("e1", "sales"))).toBe(
         false,
      );
      expect(await serializes(lock("e1", "sales"), lock("e2", "sales"))).toBe(
         false,
      );
   });

   // characterizes current behaviour; SD-B5 step 2 (with addressing D15)
   // changes this (an exact TableLocation claim).
   it("SD-L5 (the owned-name lock) is keyed by the folded leaf alone: one leaf in two schemas serializes", async () => {
      const lock = (name: string) => (fn: () => Promise<void>) =>
         withOwnedNameLock(name, fn);
      expect(await serializes(lock("a.Orders"), lock("b.orders"))).toBe(true);
      expect(await serializes(lock("a.orders"), lock("a.items"))).toBe(false);
   });
});

describe("the lock maps' lifetimes", () => {
   // characterizes current behaviour; SD-P2a changes this (every lock is a field
   // of its aggregate, so no map outlives what it keys).
   it("SD-L2 keeps a mutex for every package name ever locked, after its delete", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      await server.settle();
      await server.packages.deletePackage("org", "sales");
      await server.settle();
      const org = await server.environment("org");
      for (const name of ["x1", "x2", "x3"]) {
         await org.withPackageLock(name, async () => {});
      }
      expect(lockMapKeys(org, "packageMutexes")).toEqual(
         expect.arrayContaining(["sales", "x1", "x2", "x3"]),
      );
   });

   // characterizes current behaviour; SD-P2a changes this.
   it("SD-L3 and SD-L3' keep a deleted version's mutexes", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const sales = (v: string) =>
         server!.packages.addPackage("org", {
            name: "sales",
            location: server!.source("sales", v),
         });
      await sales("1.0.0");
      await sales("1.1.0");
      await server.settle();
      // 1.1.0 is latest (on-publish promotion), so the older one goes.
      await server.versions.deleteVersion("org", "sales", "1.0.0");
      await server.settle();
      const versions = await server.versionService("org");
      expect(lockMapKeys(versions, "versionLocks")).toContain("sales@1.0.0");
      expect(lockMapKeys(versions, "filesLocks")).toContain("sales@1.0.0");
   });

   it("SD-L4 and SD-L5 (KeyedLocks) drop a key once nobody holds or waits for it", async () => {
      const keyed = new KeyedLock("tableSet");
      await keyed.withLock("k", async () => {
         expect(keyed.size).toBe(1);
      });
      expect(keyed.size).toBe(0);
   });
});
