// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SD-P1 (docs/design/server-domain.md §1.1, §1.2, §5.2): the registry keys and
 * the package registry. The environment codec keeps the name as spelled in
 * 0.27.0 (SD-Q1); the package codec folds it (SD-A6, switching SD-Q2's); a
 * package has one node while it is registered, updated in place, and a node
 * that leaves is dead for good. Its `scope` is its latest version's, set at
 * publish and when latest moves (SD-K-D5); a bare node has none.
 */

import fs from "fs";
import path from "path";
import { afterEach, describe, expect, it } from "bun:test";
import {
   bootDomainServer,
   type DomainServer,
   settlesWithin,
} from "../../test_helpers/domain_harness";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { PackageRegistry } from "./package_node";
import { environmentKeyOf, packageKeyOf } from "../core/registry_keys";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

describe("the registry keys", () => {
   it("keep environment names as spelled and fold package names (SD-A6)", () => {
      expect(environmentKeyOf("Org") as string).toBe("Org");
      expect(environmentKeyOf("Org")).not.toBe(environmentKeyOf("org"));
      expect(packageKeyOf("Sales") as string).toBe("sales");
      expect(packageKeyOf("Sales")).toBe(packageKeyOf("sales"));
   });
});

describe("the package registry", () => {
   it("keeps one node per name until it is removed, then marks it dead", () => {
      const registry = new PackageRegistry();
      const node = registry.ensure("sales");
      expect(registry.ensure("sales")).toBe(node);
      expect(registry.get("sales")).toBe(node);
      expect(node.life).toBe("live");
      expect(node.name).toBe("sales");
      expect(node.scope).toBeUndefined();
      // Keyed by the folded name (SD-A6): a case variant meets this node,
      // which keeps its spelling, and cannot end it.
      expect(registry.get("Sales")).toBe(node);
      expect(registry.ensure("Sales")).toBe(node);
      registry.remove("Sales");
      expect(node.life).toBe("live");
      expect(registry.get("sales")).toBe(node);

      registry.remove("sales");
      expect(node.life).toBe("dead");
      expect(registry.get("sales")).toBeUndefined();
      const again = registry.ensure("sales");
      expect(again).not.toBe(node);
      expect(again.life).toBe("live");
      expect(node.life).toBe("dead");
   });

   it("marks every node dead when the environment closes", () => {
      const registry = new PackageRegistry();
      const a = registry.ensure("a");
      const b = registry.ensure("b");
      registry.removeAll();
      expect([a.life, b.life]).toEqual(["dead", "dead"]);
      expect(registry.get("a")).toBeUndefined();
   });

   // SD-P2a review: a node whose lock is held when the environment closes
   // is not dead yet, so a later lock of the name still waits for it.
   it("keeps a held node deleting when the environment closes, until its last release", async () => {
      const registry = new PackageRegistry();
      const held = registry.ensure("a");
      const idle = registry.ensure("b");
      const first = await registry.acquire("a");
      const release = await first.granted;
      registry.removeAll();
      expect(held.life).toBe("deleting");
      expect(idle.life).toBe("dead");
      const second = await registry.acquire("a");
      expect(second.node).toBe(held);
      expect(await settlesWithin(second.granted, 100)).toBe(false);
      release();
      registry.settle(held);
      expect(held.life).toBe("deleting");
      const releaseSecond = await second.granted;
      releaseSecond();
      registry.settle(held);
      expect(held.life).toBe("dead");
   });
   // #2345's placement lock is a field of the node (SD-P2a): held, it keeps a
   // removed node deleting, so a later placement of the name still waits.
   it("keeps a node whose placement lock is held deleting, until its release", async () => {
      const registry = new PackageRegistry();
      const node = registry.ensure("sales");
      const release = await node.placementLock.acquire();
      expect(node.inUse).toBe(true);
      registry.remove("sales");
      expect(node.life).toBe("deleting");
      release();
      registry.settle(node);
      expect(node.life).toBe("dead");
   });

   // SD-P2a review: a node still deleting (its lock held) that a publish of
   // another spelling registers again takes that spelling, so the package is
   // found under the name it was published as. A live node keeps its own.
   it("gives a deleting node the spelling that registers it again", async () => {
      const registry = new PackageRegistry();
      const node = registry.ensure("Sales");
      const held = await registry.acquire("Sales");
      const release = await held.granted;
      registry.remove("Sales");
      expect(node.life).toBe("deleting");

      expect(registry.ensure("sales")).toBe(node);
      expect(node.life).toBe("live");
      expect(node.name).toBe("sales");
      expect(registry.ensure("SALES")).toBe(node);
      expect(node.name).toBe("sales");
      release();
   });
});

describe("an environment's package nodes", () => {
   it("give a versioned package one node across publishes, set latest and archive, with its latest's scope", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      await server.settle();
      const node = org.packageNode("anchor")!;
      expect(node).toBeDefined();
      expect(node.life).toBe("live");
      expect(node.scope).toBe("package");

      await server.packages.addPackage("org", {
         name: "anchor",
         location: server.source("anchor", "1.1.0"),
      });
      await server.versions.setLatest("org", "anchor", { version: "1.0.0" });
      await server.versions.updateVersion("org", "anchor", "1.1.0", {
         archived: true,
      });
      await server.settle();
      expect(org.packageNode("anchor")).toBe(node);
      expect(node.life).toBe("live");
      expect(node.scope).toBe("package");
   });

   it("let a deleted package's node die, and give its republish a new one", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      const publish = () =>
         server!.packages.addPackage("org", {
            name: "sales",
            location: server!.source("sales", "1.0.0"),
         });
      await publish();
      await server.settle();
      const node = org.packageNode("sales")!;
      expect(node.life).toBe("live");

      await server.packages.deletePackage("org", "sales");
      await server.settle();
      expect(node.life).toBe("dead");
      expect(org.packageNode("sales")).toBeUndefined();

      await publish();
      await server.settle();
      const republished = org.packageNode("sales")!;
      expect(republished).not.toBe(node);
      expect(republished.life).toBe("live");
      expect(node.life).toBe("dead");
   });

   it("give an unversioned package one node across reloads", async () => {
      server = await bootDomainServer([{ name: "dev", packages: ["a"] }], {
         PUBLISHER_WATCH: "dev",
      });
      const dev = await server.environment("dev");
      await server.packages.reloadPackage("dev", "a");
      await server.settle();
      const node = dev.packageNode("a")!;
      expect(node.life).toBe("live");
      fs.appendFileSync(path.join(dev.packageRoot("a"), "model.malloy"), "\n");
      await server.packages.reloadPackage("dev", "a");
      await server.settle();
      expect(dev.packageNode("a")).toBe(node);
   });

   // Follows today's registration (package_lifecycle.ts): an unversioned
   // unload unregisters the package, so its node dies, and the read that
   // loads it again registers a new one. SD-Q9: revisited with SD-P3's VersionSlot state.
   it("let an unversioned unload end the node, as it ends the registration", async () => {
      server = await bootDomainServer([{ name: "dev", packages: ["a"] }], {
         PUBLISHER_WATCH: "dev",
      });
      const dev = await server.environment("dev");
      await server.packages.reloadPackage("dev", "a");
      await server.settle();
      const node = dev.packageNode("a")!;
      await dev.unloadPackage("a");
      expect(node.life).toBe("dead");
      expect(dev.packageNode("a")).toBeUndefined();
   });

   it("are all dead once the environment closes", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      const org = await server.environment("org");
      await server.settle();
      const node = org.packageNode("anchor")!;
      await org.closeAllConnections();
      // A check of the version's inputs still running keeps it until it ends.
      await inputChecksSettled(org, "anchor", "1.0.0");
      expect(node.life).toBe("dead");
      expect(org.packageNode("anchor")).toBeUndefined();
   });
});
