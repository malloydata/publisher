// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { packageKeyOf, type PackageKey } from "./registry_keys";

/**
 * Where an aggregate is in its life (docs/design/server-domain.md §1.2).
 * SD-P1 uses `live` and `dead`; `creating` and `deleting` come with SD-P2a's create
 * and delete protocol.
 */
export type Life = "creating" | "live" | "deleting" | "dead";

/** A package's materialization scope (SD-K-D5). */
export type PackageScope = "package" | "version";

/**
 * The package aggregate (§1.1, SD-A8): one object per package in an
 * environment, for as long as the package is registered there, updated in
 * place and never replaced. Distinct from the `Package` class, which is one
 * compiled copy of it.
 *
 * SD-P1 gives it its identity and its attributes; state moves onto it in later
 * phases. `scope` is its `latest` version's materialization scope (SD-K-D5),
 * set at publish and when `latest` moves; a version declaring another scope
 * is refused while the package has a `latest`. Each copy still reads its own
 * publisher.json to serve (materialization/domain/serving_line.ts,
 * ownedVersionOf), which the refusal keeps in agreement with this.
 */
export class PackageNode {
   private lifeNow: Life = "live";
   /**
    * The package's materialization scope: its `latest` version's (SD-K-D5).
    * Unset for an unversioned package, and until a publish or a move of
    * `latest` sets it.
    */
   scope: PackageScope | undefined = undefined;

   constructor(
      readonly key: PackageKey,
      /** The name as the package was first registered, for display. */
      readonly name: string,
   ) {}

   get life(): Life {
      return this.lifeNow;
   }

   /** Terminal: the registry has let the package go. */
   markDead(): void {
      this.lifeNow = "dead";
   }
}

/**
 * An environment's registry of its packages, keyed by {@link packageKeyOf},
 * the folded name (SD-A6): one node per package, whatever the case.
 * A package is in it exactly while the environment's lifecycle has it
 * registered (Environment.transition keeps the two in step); a package that
 * leaves is marked dead and never revived, so registering the name again
 * makes a new node.
 */
export class PackageRegistry {
   private readonly nodes = new Map<PackageKey, PackageNode>();

   /**
    * The live node under `name`'s folded key, or undefined when none is
    * registered. Its `name` may be another spelling (SD-A6).
    */
   get(name: string): PackageNode | undefined {
      return this.nodes.get(packageKeyOf(name));
   }

   /** The node for `name`, made when there is none. */
   ensure(name: string): PackageNode {
      const key = packageKeyOf(name);
      let node = this.nodes.get(key);
      if (!node) {
         node = new PackageNode(key, name);
         this.nodes.set(key, node);
      }
      return node;
   }

   /**
    * Let `name`'s node go, marking it dead. A no-op when there is none, or
    * when the node under the folded key is another spelling's (SD-A6): that
    * package is not this name's to end.
    */
   remove(name: string): void {
      const key = packageKeyOf(name);
      const node = this.nodes.get(key);
      if (!node || node.name !== name) return;
      this.nodes.delete(key);
      node.markDead();
   }

   /** Let every node go, marking each dead: the environment is closing. */
   removeAll(): void {
      for (const node of this.nodes.values()) node.markDead();
      this.nodes.clear();
   }
}
