// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a read served from a storage destination is metered, bound to the
 * destination generation it runs on. A leaf: the environment registers each
 * generation as it builds it, the served copy's config binds its connection
 * lookup to the generation it was compiled over
 * (materialization/serve/served_copy_config.ts), and statement metering reads
 * that binding at prepare (query_execution.ts), none of them importing another.
 */

import type { MalloyConfig } from "@malloydata/malloy";
import type { MeteredSource } from "./statement_usage";

/**
 * Each generation of an environment's storage destinations (the config its
 * attaches are built from, see `Environment.rebuildDestinationMalloyConfig`):
 * where a read through it is metered, by destination name, as that generation
 * was built. Weak, so a retired generation is forgotten once nothing holds it.
 */
const generationSources = new WeakMap<
   MalloyConfig,
   ReadonlyMap<string, MeteredSource>
>();

/**
 * Record where a read through destination generation `generation` is metered:
 * each destination by its configured name, with the catalog of the config that
 * generation attaches. Called once per generation, as it is built.
 */
export function registerDestinationGeneration(
   generation: MalloyConfig,
   sources: ReadonlyMap<string, MeteredSource>,
): void {
   generationSources.set(generation, sources);
}

/** What {@link registerDestinationGeneration} recorded for `generation`, if anything. */
export function destinationGenerationSources(
   generation: MalloyConfig,
): ReadonlyMap<string, MeteredSource> | undefined {
   return generationSources.get(generation);
}

/**
 * For each served copy's connection lookup (the object a Runtime over its
 * config runs with), where a statement on one of its aliases is metered: the
 * destination generation the lookup binds the alias to, fixed when the
 * served copy was compiled.
 */
const servedSources = new WeakMap<
   object,
   (connectionName: string) => MeteredSource | undefined
>();

/** Bind a served copy's connection lookup to where its aliases are metered. */
export function bindServedCopyMetering(
   connections: object,
   sourceOf: (connectionName: string) => MeteredSource | undefined,
): void {
   servedSources.set(connections, sourceOf);
}

/**
 * Where a statement run through `connections` on `connectionName` is metered,
 * when `connections` is a served copy's lookup and the name one of its
 * aliases: the destination, with the catalog of the generation the statement
 * runs on, whatever the environment's list says now. A cutover after compile
 * does not move it, and a destination removed since still has it. Undefined
 * for any other lookup or name, and for a served copy compiled over a
 * destination config no environment registered.
 */
export function servedCopyMeteredSource(
   connections: object,
   connectionName: string,
): MeteredSource | undefined {
   return servedSources.get(connections)?.(connectionName);
}
