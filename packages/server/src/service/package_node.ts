// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Lock, locks, type Release } from "./locks";
import { versionSpellingKey } from "../semver";
import { packageKeyOf, type PackageKey } from "./registry_keys";

/**
 * Where an aggregate is in its life (docs/design/server-domain.md §1.2,
 * SD-Q14). `creating`: reserved under its parent's registry lock and not yet
 * registered. `live`: registered. `deleting`: let go by the registry while
 * its locks are still held or awaited. `dead`: terminal; its registry entry
 * goes, and a later need of the name makes a new object.
 */
export type Life = "creating" | "live" | "deleting" | "dead";

/** A package's materialization scope (SD-K-D5). */
export type PackageScope = "package" | "version";

/**
 * One version of a package (§1.5, SD-Q14): the lock on its rows and copy
 * (`versionSlot`, SD-L3) and the lock on its folder (`versionSlotFiles`,
 * SD-L3′). Keyed in its package by the version's spelling key, so two
 * spellings of one version (`1.0.0-RC1`, `1.0.0-rc1`) meet at one slot.
 * Made when one of its locks is first asked for, and let go once neither is
 * held or awaited ({@link PackageNode.releaseSlot}), so version strings that
 * name nothing leave no lock behind.
 */
export class VersionSlot {
   readonly lock: Lock;
   readonly filesLock: Lock;

   constructor(
      /** The package node's key and the version's spelling key. */
      readonly key: string,
   ) {
      this.lock = new Lock("versionSlot", key);
      this.filesLock = new Lock("versionSlotFiles", key);
   }

   /** Whether either lock is held or awaited. */
   get inUse(): boolean {
      return this.lock.isLocked() || this.filesLock.isLocked();
   }
}

/**
 * The package aggregate (§1.1, SD-A8): one object per package in an
 * environment, updated in place and never replaced while it lives. Distinct
 * from the `Package` class, which is one compiled copy of it.
 *
 * It carries the package's lock (`package`, SD-L2) and its version slots
 * (SD-Q14): a node is made, `creating`, when its name is first needed (a
 * load, a publish, a delete, a read that finds nothing), is `live` while the
 * package is registered, and dies once it is neither registered nor locked.
 * `scope` is its `latest` version's materialization scope (SD-K-D5), set at
 * publish and when `latest` moves; a version declaring another scope is
 * refused while the package has a `latest`. Each copy still reads its own
 * publisher.json to serve (materialization/domain/serving_line.ts,
 * ownedVersionOf), which the refusal keeps in agreement with this.
 */
export class PackageNode {
   private lifeNow: Life = "creating";
   /**
    * The package's materialization scope: its `latest` version's (SD-K-D5).
    * Unset for an unversioned package, and until a publish or a move of
    * `latest` sets it.
    */
   scope: PackageScope | undefined = undefined;
   /** SD-L2: the package's directory, unversioned copy, versions and `latest`. */
   readonly lock: Lock;
   /**
    * The package's placement (#2345, rank 47): held by a placement of a new
    * version's folder, and by a package delete from moving the package's
    * folder aside until its rows' delete settles, so no placement lands in a
    * fresh `<pkg>/` between the two.
    */
   readonly placementLock: Lock;
   /** Its versions' slots in use, by spelling key. */
   private readonly slots = new Map<string, VersionSlot>();

   constructor(
      readonly key: PackageKey,
      /**
       * The name as the package was registered, for display; while the node
       * is only reserved, the spelling that reserved it.
       */
      public name: string,
   ) {
      this.lock = new Lock("package", key);
      this.placementLock = new Lock("packagePlacement", key);
   }

   get life(): Life {
      return this.lifeNow;
   }

   /** Whether its lock, or a version slot's, is held or awaited. */
   get inUse(): boolean {
      if (this.lock.isLocked() || this.placementLock.isLocked()) return true;
      for (const slot of this.slots.values()) if (slot.inUse) return true;
      return false;
   }

   /**
    * The slot of `versionId`, made when there is none. Synchronous, so a
    * check and its insert never interleave with another's.
    */
   versionSlot(versionId: string): VersionSlot {
      const key = versionSpellingKey(versionId);
      let slot = this.slots.get(key);
      if (!slot) {
         slot = new VersionSlot(`${this.key}@${key}`);
         this.slots.set(key, slot);
      }
      return slot;
   }

   /**
    * After one of `slot`'s locks was let go: an idle slot leaves the node.
    * Taking a slot's lock is one turn with looking it up, so no one is
    * between the two when it goes.
    */
   releaseSlot(slot: VersionSlot): void {
      if (slot.inUse) return;
      const key = slot.key.slice(this.key.length + 1);
      if (this.slots.get(key) === slot) this.slots.delete(key);
   }

   /** How many slots the node holds: for specs. */
   get slotCount(): number {
      return this.slots.size;
   }

   /**
    * Registered (from `creating`, or `deleting` again under its lock). A node
    * that was not live takes the spelling that registers it, which may be
    * another case than the one it was deleted under (SD-A6); a live node
    * keeps its own.
    */
   markLive(name: string): void {
      if (this.lifeNow === "dead")
         throw new Error("a dead node is never revived");
      if (this.lifeNow !== "live") this.name = name;
      this.lifeNow = "live";
   }

   /** Let go by the registry while still in use. */
   markDeleting(): void {
      if (this.lifeNow !== "dead") this.lifeNow = "deleting";
   }

   /** Terminal. */
   markDead(): void {
      this.lifeNow = "dead";
   }
}

/**
 * An environment's registry of its packages, keyed by {@link packageKeyOf},
 * the folded name (SD-A6): one node per package, whatever the case. Its
 * `packages` lock (SD-Q14) guards the creates and removals of entries; a
 * node's own lock guards everything else about it. Lock order follows the
 * tree: `packages` (25) is taken only to reserve a node, and a node's lock
 * (30) is taken before `packages` is let go.
 */
export class PackageRegistry {
   private readonly nodes = new Map<PackageKey, PackageNode>();
   /** The registry's lock: creates and removals of its entries. */
   readonly lock: Lock;

   constructor(environmentName = "") {
      this.lock = new Lock("packages", environmentName);
   }

   /**
    * The node under `name`'s folded key while it is registered (`live`), or
    * undefined. Its `name` may be another spelling (SD-A6).
    */
   get(name: string): PackageNode | undefined {
      const node = this.nodes.get(packageKeyOf(name));
      return node?.life === "live" ? node : undefined;
   }

   /** The node under `name`'s folded key, unless none or dead. */
   private usable(name: string): PackageNode | undefined {
      const node = this.nodes.get(packageKeyOf(name));
      return node !== undefined && node.life !== "dead" ? node : undefined;
   }

   /**
    * A package became registered: its node is `live`, made when there is
    * none.
    */
   ensure(name: string): PackageNode {
      const node = this.usable(name) ?? this.insert(name);
      node.markLive(name);
      return node;
   }

   /**
    * A package left the registration under exactly `name`. Its node dies,
    * or, while its locks are held or awaited, is `deleting` until they are
    * let go ({@link settle}). A no-op when there is none, or when the node
    * under the folded key is another spelling's (SD-A6).
    */
   remove(name: string): void {
      const node = this.usable(name);
      if (!node || node.name !== name || node.life !== "live") return;
      node.markDeleting();
      this.settle(node);
   }

   /**
    * Let every node go: the environment is closing. An idle node dies at
    * once; one whose lock or a slot's is held or awaited is `deleting`, and
    * stays in the registry, so a later lock of its name still waits for its
    * holders, until the last release lets it die ({@link settle}).
    */
   removeAll(): void {
      for (const [key, node] of [...this.nodes]) {
         if (node.life === "dead") continue;
         if (node.inUse) {
            node.markDeleting();
            continue;
         }
         node.markDead();
         this.nodes.delete(key);
      }
   }

   /**
    * Take `name`'s package lock and the node it lives on (SD-Q14). An
    * existing node is used as it is; when there is none, one is reserved,
    * `creating`, under the registry's lock, and its lock is taken before
    * that is let go. A node is never left dead while one of these waits on
    * it: the wait is what keeps it in use.
    */
   async acquire(
      name: string,
   ): Promise<{ node: PackageNode; granted: Promise<Release> }> {
      // Before any await: the lookup and the acquire are one turn, so the
      // node cannot die between them.
      const node = this.usable(name);
      if (node) return { node, granted: node.lock.acquire() };
      return this.lock.run(async () => {
         const reserved = this.usable(name) ?? this.insert(name);
         // Wrapped: a promise returned from run's work would be adopted.
         return { node: reserved, granted: reserved.lock.acquire() };
      });
   }

   /**
    * The node a version slot of `name` hangs on, reserving one under the
    * registry's lock when there is none. Not locked: take the slot's lock in
    * the same turn, which keeps the node in use.
    */
   async nodeFor(name: string): Promise<PackageNode> {
      const node = this.usable(name);
      if (node) return node;
      return this.lock.run(async () => this.usable(name) ?? this.insert(name));
   }

   /**
    * After a lock of `node` was let go: a node that is not registered and no
    * longer in use dies, and its entry is removed under the registry's lock.
    */
   settle(node: PackageNode): void {
      if (node.life === "live" || node.life === "dead" || node.inUse) return;
      node.markDead();
      locks.detach(() =>
         this.lock.run(async () => {
            if (this.nodes.get(node.key) === node) this.nodes.delete(node.key);
         }),
      );
   }

   private insert(name: string): PackageNode {
      const node = new PackageNode(packageKeyOf(name), name);
      this.nodes.set(node.key, node);
      return node;
   }
}
