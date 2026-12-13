// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run's one walk of its build graph (docs/materialization-architecture.md,
 * "One run walk"): every table the run builds, whatever its mechanism, in one
 * topological order over every node's upstreams, each handed to its
 * mechanism's builder (a stored table to the database build, an extract to
 * its generation build). So a table is built after every table of this run
 * it reads, whatever their kinds: an extract over a stored table reads the
 * table this run rebuilt, and its `dataAsOf` is that build's. A pipeline
 * (a dbt relation built in place) is one more builder whose nodes the
 * readers' edges name, built before them.
 *
 * The walk is serial, as each builder's own loop was. A builder records its
 * node's failure itself and returns, so one failed table stops only the
 * tables that read it (each builder refuses a node whose upstream failed);
 * it throws only to stop the run. A stop requested on the run's signal
 * stops the walk before its next node, of any kind.
 *
 * Effects: none of its own; each builder's.
 */

import { BuildCancelledError } from "../domain/build_cancelled";
import type { ManifestEntry, SourceFailure } from "../domain/types";

/** One table of the walk (name pending: Kyle). */
export interface WalkNode {
   /**
    * What other nodes' `upstreams` call it, each prefixed by its mechanism's
    * namespace (`stored:<sourceID>`, `extract:<target>`).
    */
   readonly keys: readonly string[];
   /**
    * The keys of the nodes it reads. One no node of this run answers to is
    * not built in this run (carried, referenced or live) and orders nothing.
    */
   readonly upstreams: readonly string[];
}

/** The builder of one mechanism's nodes (name pending: Kyle). */
export interface MechanismBuilder<N extends WalkNode = WalkNode> {
   readonly mechanism: string;
   /** Its nodes, in its own order: the walk keeps it where the graph allows. */
   nodes(): readonly N[];
   /** Build one node, recording its outcome. Throws only to stop the run. */
   build(node: N): Promise<void>;
   /** How many tables it has built so far in this run. */
   built(): number;
   /** The manifest entry of each table it built, by `sourceEntityId`. */
   entries(): Readonly<Record<string, ManifestEntry>>;
   /** Each node it failed, by `sourceEntityId`. */
   failures(): Readonly<Record<string, SourceFailure>>;
}

/**
 * The walk's key of the stored table of `sourceID`, the build graph's node:
 * what a reader names as its upstream (`StoredUpstreamPlan.sourceID`).
 */
export function storedKey(sourceID: string): string {
   return `stored:${sourceID}`;
}

/** The walk's key of the extract of `target` (any case). */
export function extractKey(target: string): string {
   return `extract:${target.toLowerCase()}`;
}

/** A node in the walk's order, with the builder it goes to. */
export interface WalkStep {
   readonly builder: MechanismBuilder;
   readonly node: WalkNode;
}

/**
 * Every builder's nodes in one order where each node follows every node of
 * the walk it reads. Otherwise stable: the builders' order, then each
 * builder's own, so the graph alone moves a node. A cycle, which no plan
 * has, is broken by taking the first node still pending in that stable
 * order, its upstreams in the cycle not yet built, rather than dropping a
 * node.
 */
export function walkOrder(builders: readonly MechanismBuilder[]): WalkStep[] {
   const pending: WalkStep[] = builders.flatMap((builder) =>
      builder.nodes().map((node) => ({ builder, node })),
   );
   // An upstream is ready once a node answering to it is placed (a source
   // named by several builds, at the first), or when no node of the walk
   // answers to it.
   const inWalk = new Set(pending.flatMap(({ node }) => node.keys));
   const placed = new Set<string>();
   const ready = (step: WalkStep) =>
      step.node.upstreams.every(
         (u) => step.node.keys.includes(u) || placed.has(u) || !inWalk.has(u),
      );
   const out: WalkStep[] = [];
   while (pending.length > 0) {
      let at = pending.findIndex(ready);
      if (at < 0) at = 0;
      const [step] = pending.splice(at, 1);
      out.push(step);
      for (const key of step.node.keys) placed.add(key);
   }
   return out;
}

/** How many tables `builders` built in this run. */
export function builtByAll(builders: readonly MechanismBuilder[]): number {
   return builders.reduce((n, b) => n + b.built(), 0);
}

/**
 * Build every node of `builders` in {@link walkOrder}. Throws
 * `BuildCancelledError` once `signal` is aborted, before the next node of
 * any mechanism: a cancelled run builds nothing more and settles CANCELLED.
 */
export async function walkBuildGraph(
   builders: readonly MechanismBuilder[],
   signal?: AbortSignal,
): Promise<void> {
   for (const { builder, node } of walkOrder(builders)) {
      if (signal?.aborted) throw new BuildCancelledError();
      await builder.build(node);
   }
}
