// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Lock, locks } from "./locks";
import type { Life } from "./package_node";
import { environmentKeyOf, type EnvironmentKey } from "./registry_keys";

/**
 * An environment's identity in the server's registry (docs/design/server-domain.md
 * §1.2, SD-Q14), and the object its lock (`environment`, SD-L0) is a field
 * of. Distinct from the `Environment` class, which is built only once a
 * create or a load has read its config and connections: a node is made,
 * `creating`, when its name is first locked, is `live` while an
 * `Environment` is registered under the name, and dies once it is neither
 * registered nor locked.
 */
export class EnvironmentNode {
   private lifeNow: Life = "creating";
   /** SD-L0: the environment's load, reload, create, PATCH and delete. */
   readonly lock: Lock;
   /** Reserved by a create, which refuses a case variant of it (SD-F8). */
   reservedByCreate = false;

   constructor(
      readonly key: EnvironmentKey,
      readonly name: string,
   ) {
      this.lock = new Lock("environment", key);
   }

   get life(): Life {
      return this.lifeNow;
   }

   markLive(): void {
      if (this.lifeNow === "dead")
         throw new Error("a dead node is never revived");
      this.lifeNow = "live";
   }

   markDeleting(): void {
      if (this.lifeNow !== "dead") this.lifeNow = "deleting";
   }

   markDead(): void {
      this.lifeNow = "dead";
   }
}

/**
 * The server's registry of environment nodes, keyed by the name as spelled
 * (SD-Q1): `Prod` and `prod` are two nodes and two locks, so they serialize
 * only through this registry's own lock (`server`, rank 5), which a create
 * takes to refuse a case variant (SD-F8) and to reserve its node. A
 * node's lock is taken before the registry's is let go; a removal is under
 * the registry's lock too.
 */
export class EnvironmentRegistry {
   readonly lock = new Lock("server");
   private readonly nodes = new Map<EnvironmentKey, EnvironmentNode>();

   constructor(
      /** Whether an `Environment` is registered under `name`. */
      private readonly registered: (name: string) => boolean,
   ) {}

   /**
    * Run `fn` holding `name`'s environment lock. A create passes `create`:
    * it runs under the registry's lock with the names of the other
    * environments being created, before the node is reserved, so it can
    * refuse one a concurrent create holds.
    */
   async run<T>(
      name: string,
      fn: () => Promise<T>,
      create?: (beingCreated: string[]) => void,
   ): Promise<T> {
      const { node, granted } = await this.acquire(name, create);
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
      this.nodes.get(environmentKeyOf(name))?.markDeleting();
   }

   private async acquire(
      name: string,
      create: ((beingCreated: string[]) => void) | undefined,
   ): Promise<{
      node: EnvironmentNode;
      granted: Promise<() => void>;
   }> {
      if (create === undefined) {
         // One turn from lookup to acquire: the node cannot die between.
         const node = this.usable(name);
         if (node) return { node, granted: node.lock.acquire() };
      }
      return this.lock.run(async () => {
         let node = this.usable(name);
         if (create !== undefined && node?.life !== "live") {
            create(
               [...this.nodes.values()]
                  .filter(
                     (other) =>
                        other !== node &&
                        other.reservedByCreate &&
                        other.life === "creating",
                  )
                  .map((other) => other.name),
            );
         }
         node ??= this.insert(name);
         if (create !== undefined && node.life === "creating") {
            node.reservedByCreate = true;
         }
         // Wrapped: a promise returned from run's work would be adopted.
         return { node, granted: node.lock.acquire() };
      });
   }

   /**
    * After the node's lock was let go: `live` while an environment is
    * registered under it; otherwise, once no one holds or waits on its lock,
    * dead, and removed under the registry's lock.
    */
   private settle(node: EnvironmentNode): void {
      if (node.life === "dead") return;
      if (this.registered(node.name)) {
         node.markLive();
         node.reservedByCreate = false;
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
      const node = this.nodes.get(environmentKeyOf(name));
      return node !== undefined && node.life !== "dead" ? node : undefined;
   }

   private insert(name: string): EnvironmentNode {
      const node = new EnvironmentNode(environmentKeyOf(name), name);
      this.nodes.set(node.key, node);
      return node;
   }
}
