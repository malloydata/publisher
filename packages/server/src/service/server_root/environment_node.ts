// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Lock, locks } from "../locks";
import type { Life } from "../environment/package_node";

/**
 * The node an environment's lock (`environment`, SD-L0) is a field of, in the
 * server's registry (docs/design/server-domain.md §1.2, SD-Q14). One node per
 * folded name, used for locking only: environments are registered as spelled
 * (SD-Q1), but `Prod` and `prod` resolve to one directory on a
 * case-insensitive disk, so their loads, reloads, creates, PATCHes and
 * deletes take one lock, as SD-L0 has since #2632 (SD-F8). Distinct from the
 * `Environment` class, which is built only once a create or a load has read
 * its config: a node is made, `creating`, when a name is first locked, is
 * `live` while any spelling of it is registered, and dies once none is and
 * its lock is free.
 */
export class EnvironmentNode {
   private lifeNow: Life = "creating";
   /** SD-L0: the environment's load, reload, create, PATCH and delete. */
   readonly lock: Lock;

   constructor(
      /** The folded name. */
      readonly key: string,
   ) {
      this.lock = new Lock("environment", key);
   }

   get life(): Life {
      return this.lifeNow;
   }

   markLive(): void {
      if (this.lifeNow === "dead") {
         throw new Error("a dead node is never revived");
      }
      this.lifeNow = "live";
   }

   markDeleting(): void {
      if (this.lifeNow !== "dead") this.lifeNow = "deleting";
   }

   markDead(): void {
      this.lifeNow = "dead";
   }
}

/** The key of an environment's lock node: the folded name. */
export function environmentLockKeyOf(name: string): string {
   return name.toLowerCase();
}

/**
 * The server's registry of environment lock nodes, keyed by the folded name.
 * Its own lock (`server`, rank 5) reserves a node and removes a dead one; a
 * node's lock is taken before the registry's is let go.
 */
export class EnvironmentRegistry {
   readonly lock = new Lock("server");
   private readonly nodes = new Map<string, EnvironmentNode>();

   constructor(
      /** Whether an `Environment` is registered under any spelling of `key`. */
      private readonly registered: (key: string) => boolean,
   ) {}

   /** Run `fn` holding the lock of `name`'s folded node. */
   async run<T>(name: string, fn: () => Promise<T>): Promise<T> {
      const { node, granted } = await this.acquire(name);
      const release = await granted;
      try {
         return await node.lock.holding(fn);
      } finally {
         release();
         this.settle(node);
      }
   }

   /** Mark `name`'s node deleting: call it holding its lock. */
   markDeleting(name: string): void {
      this.nodes.get(environmentLockKeyOf(name))?.markDeleting();
   }

   private async acquire(name: string): Promise<{
      node: EnvironmentNode;
      granted: Promise<() => void>;
   }> {
      // One turn from lookup to acquire: the node cannot die between.
      const node = this.usable(name);
      if (node) return { node, granted: node.lock.acquire() };
      return this.lock.run(async () => {
         const reserved = this.usable(name) ?? this.insert(name);
         // Wrapped: a promise returned from run's work would be adopted.
         return { node: reserved, granted: reserved.lock.acquire() };
      });
   }

   /**
    * After the node's lock was let go: `live` while any spelling is
    * registered; otherwise, once no one holds or waits on its lock, dead,
    * and removed under the registry's lock.
    */
   private settle(node: EnvironmentNode): void {
      if (node.life === "dead") return;
      if (this.registered(node.key)) {
         node.markLive();
         return;
      }
      if (node.lock.isLocked()) return;
      node.markDead();
      locks.detach(() =>
         this.lock.run(async () => {
            if (this.nodes.get(node.key) === node) this.nodes.delete(node.key);
         }),
      );
   }

   private usable(name: string): EnvironmentNode | undefined {
      const node = this.nodes.get(environmentLockKeyOf(name));
      return node !== undefined && node.life !== "dead" ? node : undefined;
   }

   private insert(name: string): EnvironmentNode {
      const node = new EnvironmentNode(environmentLockKeyOf(name));
      this.nodes.set(node.key, node);
      return node;
   }
}
