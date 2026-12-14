// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The facts the planner records for the freshness checks
 * (plan/freshness_checks.ts), beside the wire plan: plain data, so they
 * cross the package-load worker with the plan. Recorded by
 * plan/freshness_facts.ts.
 *
 * Pure.
 */

import type { DeclaredFreshness } from "./freshness";

/**
 * One hop of a planned source's base chain, read from its own definition
 * at plan (plan/freshness_facts.ts, `baseChainOf`): the source it reaches,
 * and whether the hop passes through a query (`query`) rather than an
 * `extend` or rename.
 */
export interface BaseChainHop {
   sourceID: string;
   query: boolean;
}

/**
 * One link a stored reader has to a stored table it is built from, as the
 * planner classified it: `certain` when the reader is built directly on the
 * table (an `extend` or rename chain), structural when the link passes
 * through a view, a named query or a rollup's join. A reference join or an
 * inlined join is no link: neither builds the reader from the joined table.
 */
export interface FreshnessLink {
   upstream: string;
   certain: boolean;
}

/**
 * A source with no table of its own, served from a stored base's table
 * (an extension), with the freshness keys it writes of its own, if any.
 */
export interface FollowingExtension {
   name: string;
   model?: string;
   /** The stored base whose table it is served from, by name. */
   table: string;
   /** The freshness keys it writes, as `freshness.window="1h"`; none: empty. */
   keys: string[];
}

/**
 * What the planner records for the freshness checks, beside the wire plan:
 * plain data, so it crosses the package-load worker with the plan.
 */
export interface FreshnessFacts {
   /** Each planned table's own declaration, when it writes one, by sourceID. */
   declared: Record<string, DeclaredFreshness>;
   /** Each rollup over a stored base: the base's sourceID, by the rollup's. */
   follows: Record<string, string>;
   /** Each stored reader's links to the stored tables it is built from. */
   links: Record<string, FreshnessLink[]>;
   /** Every extension served from a base's table. */
   extensions: FollowingExtension[];
}

/** No facts: a plan with nothing recorded. */
export function noFreshnessFacts(): FreshnessFacts {
   return { declared: {}, follows: {}, links: {}, extensions: [] };
}

/** One `#(index)` dimension, as the checks read it. */
export interface IndexFreshnessFact {
   model?: string;
   /** The source the dimension is on, by name. */
   source: string;
   /** The dimension, by its path in the source. */
   field: string;
   /** Whether its source has a stored table (its own, or its base's). */
   stored: boolean;
   refresh?: string;
   window?: string;
   fallback?: string;
}
