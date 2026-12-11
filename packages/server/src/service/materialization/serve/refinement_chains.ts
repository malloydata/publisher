// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which sources a source refines, across the package's files: the one
 * definition the served copy's reach, the rollup router and the serve
 * verdict read, so they agree on what a query on a source can be answered
 * from.
 *
 * A model's own compile does not always say. Malloy imports are not
 * transitive and record no edge for an extension of a table-backed source,
 * so a curated `index.malloy` that imports only `ext.malloy`, where
 * `t3 is t2 extend { … }` is declared, holds no node for `t2` and no edge
 * from `t3` to it. The chain is read across files instead
 * ({@link keptAncestorChainOrDeclared}): each recorded `extend` or rename
 * hop, in whichever package model declares the next source, and a missing
 * edge (an `extend` or `include` of a table-backed source) read from the
 * declaring file's parse tree and resolved in that file's own compile. It
 * ends where
 * {@link SourceMap.refinementChain} does: at a query-shaped hop, whose rows
 * are its own.
 */

import {
   detachedNode,
   type SourceMap,
   type SourceNode,
} from "../text/source_map";
import {
   keptAncestorChainOrDeclared,
   type DeclaringModelLookup,
} from "../text/kept_ancestors";
import { authorModelLiftContext } from "../text/author_model";
import { compiledTextReader } from "../../../utils";

/** A declaration from whichever package model holds it, by `sourceID`. */
export type DeclarationLookup = (sourceID: string) => unknown;

/** One model's chains, for one package directory and declaration lookup. */
export class RefinementChains {
   private static readonly memo = new WeakMap<SourceMap, RefinementChains>();
   private readonly chains = new Map<string, readonly string[]>();
   private fileText?: (url: string) => string | undefined;

   private constructor(
      private readonly map: SourceMap,
      private readonly packagePath: string | undefined,
      private readonly declarationOf: DeclarationLookup | undefined,
      private readonly declaringModelOf: DeclaringModelLookup | undefined,
   ) {}

   /** The chains of `map`'s model, built once per model and context. */
   static of(
      map: SourceMap,
      packagePath: string | undefined,
      declarationOf: DeclarationLookup | undefined,
      /** The compiled model of the file declaring a source, by `sourceID`. */
      declaringModelOf?: DeclaringModelLookup,
   ): RefinementChains {
      const held = RefinementChains.memo.get(map);
      if (
         held &&
         held.packagePath === packagePath &&
         held.declarationOf === declarationOf &&
         held.declaringModelOf === declaringModelOf
      ) {
         return held;
      }
      const built = new RefinementChains(
         map,
         packagePath,
         declarationOf,
         declaringModelOf,
      );
      RefinementChains.memo.set(map, built);
      return built;
   }

   /**
    * `sourceID` and the sources it refines, nearest first, across files.
    * `sourceID` itself is always first. A source with no declaring file
    * (none of this package's) reads the model's own chain.
    */
   chain(sourceID: string): readonly string[] {
      const cached = this.chains.get(sourceID);
      if (cached) return cached;
      const url = (this.node(sourceID)?.def as { location?: { url?: unknown } })
         ?.location?.url;
      const own = this.map.refinementChain(sourceID);
      let chain: readonly string[] = own;
      if (typeof url === "string") {
         this.fileText ??= authorModelLiftContext(
            this.map.model(),
            compiledTextReader(this.map.model(), this.packagePath),
         ).fileText;
         const across = [
            sourceID,
            ...keptAncestorChainOrDeclared(
               this.map,
               sourceID,
               url,
               this.fileText,
               this.declarationOf,
               this.declaringModelOf,
               // Only the ancestors' ids are kept: no renames to read.
               { aliases: false },
            ).map((a) => a.sourceID),
         ];
         // The walk across files reads each hop the model's own chain
         // reads, and continues where that one ends for want of a node or
         // an edge; never shorter.
         if (across.length > own.length) chain = across;
      }
      this.chains.set(sourceID, chain);
      return chain;
   }

   /** The node for `sourceID`: this model's, else the package model's that declares it. */
   node(sourceID: string): SourceNode | undefined {
      return (
         this.map.node(sourceID) ?? detachedNode(this.declarationOf?.(sourceID))
      );
   }
}
