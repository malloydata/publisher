// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Lock, locks, type Release } from "../locks";
import { versionSpellingKey } from "../../semver";
import { packageKeyOf, type PackageKey } from "../core/registry_keys";
import { VersionSlot, type Life } from "./version_slot";

export { VersionSlot, type Life } from "./version_slot";

/** A package's materialization scope (SD-K-D5). */
export type PackageScope = "package" | "version";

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
export class PackageNode<C extends object = object> {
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
   private readonly slots = new Map<string, VersionSlot<C>>();
   /**
    * The slot of the package's unversioned copy (SD-RS-D2): its state (a
    * first load's transient retry, a manifest bind's) and no phase, which is
    * the package's lifecycle. Its locks are never taken.
    */
   readonly unversioned: VersionSlot<C>;

   constructor(
      readonly key: PackageKey,
      /**
       * The name as the package was registered, for display; while the node
       * is only reserved, the spelling that reserved it.
       */
      public name: string,
      /**
       * Its locks' identity: `key` within its environment, so one operation
       * can hold two environments' packages of one name in order.
       */
      private readonly lockKey: string = key,
   ) {
      this.lock = new Lock("package", lockKey);
      this.placementLock = new Lock("packagePlacement", lockKey);
      this.unversioned = new VersionSlot<C>(`${lockKey}@`, undefined);
   }

   get life(): Life {
      return this.lifeNow;
   }

   /**
    * Whether its lock, or a version slot's, is held or awaited, or a slot
    * holds state: a node is never let go while it does.
    */
   get inUse(): boolean {
      if (this.lock.isLocked() || this.placementLock.isLocked()) return true;
      if (this.unversioned.holdsState) return true;
      for (const slot of this.slots.values()) if (slot.inUse) return true;
      return false;
   }

   /** The slot of `versionId` when there is one; never makes one. */
   peekVersionSlot(versionId: string): VersionSlot<C> | undefined {
      return this.slots.get(versionSpellingKey(versionId));
   }

   /** Every version slot it holds now, the unversioned one excluded. */
   versionSlots(): VersionSlot<C>[] {
      return [...this.slots.values()];
   }

   /** Let every idle slot go: after a cleanup that may have emptied some. */
   releaseIdleSlots(): void {
      for (const slot of [...this.slots.values()]) this.releaseSlot(slot);
   }

   /**
    * The slot of `versionId`, made when there is none. Synchronous, so a
    * check and its insert never interleave with another's.
    */
   versionSlot(versionId: string): VersionSlot<C> {
      const key = versionSpellingKey(versionId);
      let slot = this.slots.get(key);
      if (!slot) {
         slot = new VersionSlot<C>(`${this.lockKey}@${key}`, versionId);
         this.slots.set(key, slot);
      }
      return slot;
   }

   /**
    * After one of `slot`'s locks was let go: an idle slot leaves the node.
    * Taking a slot's lock is one turn with looking it up, so no one is
    * between the two when it goes.
    */
   releaseSlot(slot: VersionSlot<C>): void {
      if (slot.inUse) return;
      const key = slot.key.slice(this.lockKey.length + 1);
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
export class PackageRegistry<C extends object = object> {
   private readonly nodes = new Map<PackageKey, PackageNode<C>>();
   /** The registry's lock: creates and removals of its entries. */
   readonly lock: Lock;

   constructor(private readonly environmentName = "") {
      this.lock = new Lock("packages", environmentName);
   }

   /**
    * The node under `name`'s folded key while it is registered (`live`), or
    * undefined. Its `name` may be another spelling (SD-A6).
    */
   get(name: string): PackageNode<C> | undefined {
      const node = this.nodes.get(packageKeyOf(name));
      return node?.life === "live" ? node : undefined;
   }

   /** The node under `name`'s folded key, unless none or dead. */
   private usable(name: string): PackageNode<C> | undefined {
      const node = this.nodes.get(packageKeyOf(name));
      return node !== undefined && node.life !== "dead" ? node : undefined;
   }

   /**
    * A package became registered: its node is `live`, made when there is
    * none.
    */
   ensure(name: string): PackageNode<C> {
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
   ): Promise<{ node: PackageNode<C>; granted: Promise<Release> }> {
      // Before any await: the lookup and the acquire are one turn, so the
      // node cannot die between them.
      const node = this.usable(name);
      if (node) return { node, granted: node.lock.acquire() };
      // Wrapped: a promise returned from run's work would be adopted.
      return this.lock.run(async () => this.reserve(name));
   }

   /**
    * `name`'s node, reserved where there is none, and its lock asked for.
    * Call it holding the registry's lock.
    */
   reserve(name: string): {
      node: PackageNode<C>;
      granted: Promise<Release>;
   } {
      const node = this.usable(name) ?? this.insert(name);
      return { node, granted: node.lock.acquire() };
   }

   /**
    * The node a version slot of `name` hangs on, reserving one under the
    * registry's lock when there is none. Not locked: take the slot's lock in
    * the same turn, which keeps the node in use.
    */
   async nodeFor(name: string): Promise<PackageNode<C>> {
      const node = this.usable(name);
      if (node) return node;
      return this.lock.run(async () => this.usable(name) ?? this.insert(name));
   }

   /**
    * The node a version's state lives on, reserving one when there is none.
    * Synchronous, for state written outside any lock, as the maps it
    * replaces were: the check and the insert are one turn, and a node
    * reserved here holds state, so no settle lets it die while it does.
    */
   nodeForState(name: string): PackageNode<C> {
      return this.usable(name) ?? this.insert(name);
   }

   /** The node under `name`'s folded key, unless none or dead; never makes one. */
   peek(name: string): PackageNode<C> | undefined {
      return this.usable(name);
   }

   /** Every node not dead: for state read across packages. */
   allNodes(): PackageNode<C>[] {
      return [...this.nodes.values()].filter((node) => node.life !== "dead");
   }

   /**
    * After a lock of `node` was let go: a node that is not registered and no
    * longer in use dies, and its entry is removed under the registry's lock.
    */
   settle(node: PackageNode<C>): void {
      if (node.life === "live" || node.life === "dead" || node.inUse) return;
      node.markDead();
      locks.detach(() =>
         this.lock.run(async () => {
            if (this.nodes.get(node.key) === node) this.nodes.delete(node.key);
         }),
      );
   }

   private insert(name: string): PackageNode<C> {
      const key = packageKeyOf(name);
      const node = new PackageNode<C>(
         key,
         name,
         `${this.environmentName}/${key}`,
      );
      this.nodes.set(node.key, node);
      return node;
   }
}
