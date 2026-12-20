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
 *
 * A long-term golden, so it runs in the nightly suite, not on every pull
 * request (test_helpers/nightly.ts): `PUBLISHER_TEST_NIGHTLY=true` runs it.
 */

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { EnvironmentNotFoundError } from "../../errors";
import {
   bootDomainServer,
   type DomainServer,
   gate,
   settlesWithin,
} from "../../test_helpers/domain_harness";
import { parseEnvironmentName } from "../core/identity";
import { EnvironmentRegistry } from "./environment_node";
import { KeyedLock } from "../locks";
import { TableClaims } from "../materialization/run/table_claims";
import { withOwnedNameLock } from "../materialization/run/table_ownership";
import { versionSpellingKey } from "../../semver";
import { NIGHTLY } from "../../test_helpers/nightly";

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

/** A registry's nodes by key, read past its privacy. */
function registryNodes(
   owner: object,
   field: string,
): Map<string, { life: string; lock: { kind: string } }> {
   return (
      owner as unknown as Record<
         string,
         { nodes: Map<string, { life: string; lock: { kind: string } }> }
      >
   )[field].nodes;
}

describe.skipIf(!NIGHTLY)("the environment registry", () => {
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

   // SD-F8 (0.26.1, #2632), kept by SD-P2a (SD-Q14): a create holds SD-L0,
   // a field of the folded name's node, so the second of two concurrent
   // case-variant creates waits, meets the first one's environment and is
   // refused, as it is in turn.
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

   // SD-F8 (0.26.1, #2632), kept by SD-P2a (SD-Q14): SD-L0 is a field of
   // one node per folded name, so `Prod` and `prod`, one folder on a
   // case-insensitive disk, never run a load, reload, PATCH or delete side
   // by side.
   it("folds SD-L0: a lock held under one spelling holds back a reload of another", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const store = server.store as unknown as {
         withEnvironmentLock(
            name: string,
            fn: () => Promise<void>,
         ): Promise<void>;
      };
      const held = gate();
      const entered = gate();
      const holding = store.withEnvironmentLock("ORG", async () => {
         entered.open();
         await held.promise;
      });
      await entered.promise;
      const reload = server.store.getEnvironment(
         parseEnvironmentName("org"),
         true,
      );
      expect(await settlesWithin(reload, 200)).toBe(false);
      held.open();
      await holding;
      await reload;
      // The node outlives the ORG lock: a spelling of it is registered.
      expect(
         registryNodes(server.store, "environmentNodes").get("org")?.life,
      ).toBe("live");
   });

   it("keeps an environment's lock node live while any spelling of it is registered", async () => {
      const registry = new EnvironmentRegistry((key) => key === "prod");
      const nodes = registryNodes({ registry }, "registry");
      expect(
         await serializes(
            (fn) => registry.run("Prod", fn),
            (fn) => registry.run("prod", fn),
         ),
      ).toBe(true);
      expect(nodes.get("prod")?.life).toBe("live");
      await registry.run("Other", async () => {});
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect([...nodes.keys()]).toEqual(["prod"]);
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

   // SD-P2a (SD-Q14): SD-L0 is a field of the environment's node, which
   // lives while the environment is registered; a name that never resolves
   // leaves no node behind.
   it("keeps SD-L0 on the environment's node, and leaves none for a name that never resolves", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.store.getEnvironment(parseEnvironmentName("org"), true);
      const nodes = registryNodes(server.store, "environmentNodes");
      const org = nodes.get("org")!;
      expect(org.life).toBe("live");
      expect(org.lock.kind).toBe("environment");
      await expect(
         server.store.getEnvironment(parseEnvironmentName("nowhere"), false),
      ).rejects.toBeInstanceOf(EnvironmentNotFoundError);
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect([...nodes.keys()]).toEqual(["org"]);
      await server.store.getEnvironment(parseEnvironmentName("org"), true);
      expect(nodes.get("org")).toBe(org);
   });
});

describe.skipIf(!NIGHTLY)("the version rules' object", () => {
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

describe.skipIf(!NIGHTLY)("a rebind's release of a copy a build holds", () => {
   type Retiring = {
      retireConnectionGeneration: (
         label: string,
         close: () => Promise<void>,
      ) => void;
   };

   // SD-P2a review: the rebind releases the old row's copies, and a copy a
   // registered build still runs on is held until the build settles, as
   // takeOutOfService holds one, rather than drained under the build.
   it("keeps the copy's connections until the build settles, then releases them", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const versions = org.getVersionService()!;
      const copy = await versions.cache.get("anchor", "1.0.0");
      const closed = spyOn(copy, "releaseConnections").mockImplementation(
         async () => {},
      );
      const retire = spyOn(
         org as unknown as Retiring,
         "retireConnectionGeneration",
      ).mockImplementation((_label, close) => void close());
      const settle = org.registerVersionBuild("anchor", "1.0.0");
      try {
         const registry = (
            versions as unknown as {
               registry: Parameters<typeof org.bindVersions>[0];
            }
         ).registry;
         org.bindVersions(registry, "another-row-id", {
            downloaderFor: () => async () => {},
         });
         expect(versions.cache.loadedVersionsOf("anchor")).toEqual([]);
         expect(retire).not.toHaveBeenCalled();
         expect(closed).not.toHaveBeenCalled();
      } finally {
         settle();
      }
      expect(retire).toHaveBeenCalledTimes(1);
      expect(closed).toHaveBeenCalledTimes(1);
      retire.mockRestore();
      closed.mockRestore();
   });

   it("closes a held copy at once when the environment closes, and not again when the build settles", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const versions = org.getVersionService()!;
      const copy = await versions.cache.get("anchor", "1.0.0");
      const closed = spyOn(copy, "releaseConnections").mockImplementation(
         async () => {},
      );
      const settle = org.registerVersionBuild("anchor", "1.0.0");
      const registry = (
         versions as unknown as {
            registry: Parameters<typeof org.bindVersions>[0];
         }
      ).registry;
      org.bindVersions(registry, "another-row-id", {
         downloaderFor: () => async () => {},
      });
      expect(closed).not.toHaveBeenCalled();
      await org.closeAllConnections();
      expect(closed).toHaveBeenCalledTimes(1);
      settle();
      await new Promise((r) => setTimeout(r, 0));
      expect(closed).toHaveBeenCalledTimes(1);
      closed.mockRestore();
   });
});

describe.skipIf(!NIGHTLY)("the package and version lock keys", () => {
   // SD-F12 (0.26.1, #2632): the package part of SD-L2, SD-L3 and SD-L3' is folded:
   // the locks live on the package's node, keyed by the folded name (SD-A6).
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

describe.skipIf(!NIGHTLY)("the locks' lifetimes", () => {
   // SD-P2a (SD-Q14): SD-L2 is a field of the package's node, so nothing
   // outlives what it locks: a name locked and never registered leaves no
   // node, and a deleted package's node dies.
   it("SD-L2 lives on the package's node, which goes with the package", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      await server.settle();
      const org = await server.environment("org");
      const node = org.packageNode("sales")!;
      expect(node.lock.kind).toBe("package");
      await server.packages.deletePackage("org", "sales");
      await server.settle();
      expect(node.life).toBe("dead");
      for (const name of ["x1", "x2", "x3"]) {
         await org.withPackageLock(name, async () => {});
      }
      await new Promise((resolve) => setTimeout(resolve, 0));
      expect([...registryNodes(org, "packageNodes").keys()]).toEqual([
         "anchor",
      ]);
   });

   // SD-P2a (SD-Q14): SD-L3 and SD-L3' are fields of the version's slot on
   // its package's node. A slot is let go once neither lock is held or
   // awaited and it holds no state (SD-P3: a served version's phase is its
   // state, so its slot stays, one object), so version strings that name
   // nothing leave no lock behind.
   it("SD-L3 and SD-L3' live on the version's slot, which goes once idle", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      await server.settle();
      const org = await server.environment("org");
      const versions = await server.versionService("org");
      const node = org.packageNode("sales")!;
      const held = gate();
      const entered = gate();
      const holding = versions.withVersionLock("sales", "1.0.0", async () => {
         entered.open();
         await held.promise;
      });
      await entered.promise;
      const slot = node.versionSlot("1.0.0");
      expect([slot.lock.kind, slot.filesLock.kind]).toEqual([
         "versionSlot",
         "versionSlotFiles",
      ]);
      expect(slot.lock.isLocked()).toBe(true);
      held.open();
      await holding;
      expect(node.slotCount).toBe(1);
      expect(node.peekVersionSlot("1.0.0")).toBe(slot);
      expect(slot.phase.kind).toBe("serving");
      for (let i = 0; i < 20; i++) {
         await versions.withVersionLock("sales", `9.9.${i}`, async () => {});
         await versions.withVersionLock(
            "sales",
            `9.9.${i}-RC${i}`,
            async () => {},
         );
      }
      expect(node.slotCount).toBe(1);
   });

   it("SD-L4 and SD-L5 (KeyedLocks) drop a key once nobody holds or waits for it", async () => {
      const keyed = new KeyedLock("tableSet");
      await keyed.withLock("k", async () => {
         expect(keyed.size).toBe(1);
      });
      expect(keyed.size).toBe(0);
   });
});
