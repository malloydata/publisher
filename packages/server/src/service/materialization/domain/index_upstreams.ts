// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The planned tables an `#(index)` dimension's queries may be answered from,
 * as the build plan lists them (`BuildPlan.indexes`), and the shapes the
 * load records them in on the way.
 *
 * A reach is an over-approximation by design: an extra source costs a host
 * one needless re-embed, a missing one leaves an index stale. Whatever part
 * of it cannot be read makes it unknown, which the wire says as `null`
 * ("re-embed after every run").
 *
 * Pure.
 */

/**
 * Why an index's reach is not known, one code per cause, as the load's
 * counter labels it:
 *
 * - `threw`: recording Malloy's lookups, or the walk, threw;
 * - `digest_missing`: a persistent struct's connection has no digest, so
 *   Malloy's lookup skips it;
 * - `build_id`: a persistent struct whose build ID cannot be computed (its
 *   relation reads a given, or its compile fails);
 * - `composite`: a `compose(...)` source anywhere on the reach, which routes
 *   to a member per query;
 * - `unmatched`: a build ID no planned source is filed under (a refused
 *   build, a given-reading relation);
 * - `unresolved_root`: the indexed source did not resolve in its model;
 * - `unresolved_source`: a source on the reach did not resolve in the file
 *   that declares it, so what it reads in turn is not known;
 * - `depth_limit`: a walk stopped at its depth limit;
 * - `not_planned`: a source the reach names is no longer planned, and not
 *   refused or skipped either (omitted, or gone), or was never addressed.
 */
export const INDEX_UPSTREAMS_UNKNOWN = [
   "threw",
   "digest_missing",
   "build_id",
   "composite",
   "unmatched",
   "unresolved_root",
   "unresolved_source",
   "depth_limit",
   "not_planned",
] as const;

export type IndexUpstreamsUnknown = (typeof INDEX_UPSTREAMS_UNKNOWN)[number];

/**
 * Malloy's own manifest lookups while compiling a dimension's fingerprint
 * query with a manifest that answers none (the recorded lookups): the build ID of every
 * persistent struct the SQL emits, transitively.
 */
export type RecordedBuildIds =
   | { buildIds: string[] }
   | { unknown: IndexUpstreamsUnknown };

/** One fingerprinted `#(index)` dimension, as `/entities` reports it. */
export interface IndexedDimension {
   modelPath: string;
   /** The runnable source, as the field's `source` on `/entities`. */
   sourceName: string;
   /** As the field's `name` on `/entities`: a path through a join is dotted. */
   fieldName: string;
   sqlHash: string;
   requiredFilterDimensions: string[];
   /** The recorded lookups; absent when the fingerprint compile recorded none. */
   recorded?: RecordedBuildIds;
}

/**
 * A dimension's reach, by sourceID, which a connection edit does not move:
 * the plan renders each one's current content address whenever it is read.
 */
export type IndexReach =
   | {
        /**
         * The planned sources filed under a build ID Malloy may substitute
         * (the recorded lookups and the struct walk), matched against the load's plan, with the
         * connection each builds on. Each must still be planned, refused or
         * skipped (its connection did not resolve) when the plan is read.
         */
        bound: { sourceID: string; connectionName: string }[];
        /**
         * Every sourceID the indexed source reaches by its declared edges
         * (the declared reach), whatever it is: the plan lists those it plans, and the
         * rollups over any of them.
         */
        reachable: string[];
        /** See {@link RootReach}'s `tables`. */
        tables?: string[];
     }
   | { unknown: IndexUpstreamsUnknown };

/** A dimension and its reach, as the load holds them. */
export interface IndexUpstreamsEntry {
   dimension: Omit<IndexedDimension, "recorded">;
   reach: IndexReach;
}

/**
 * What an indexed source itself reaches, whatever field is indexed: the
 * build IDs of the persistent structs beneath it, every sourceID it
 * reaches by its declared edges, and the tables it reads. Plain data, so the load worker computes it
 * and sends it to the main thread with the load (`RootReaches`, plan/index_upstreams.ts).
 */
export type RootReach =
   | {
        buildIds: string[];
        reachable: string[];
        /**
         * The last name of every table it reads, lower case: an extract's
         * reader compiles to a table named by the extract's address, so the
         * plan lists the extracts whose address is among them. Absent when
         * it reads none.
         */
        tables?: string[];
     }
   | { unknown: IndexUpstreamsUnknown };

/**
 * The load worker's reach of each indexed source of a load, sent with its
 * result, and what it was computed against: the digests of the worker's
 * plan, and whether that plan stores nothing.
 */
export interface WorkerIndexReach {
   connectionDigests: Record<string, string>;
   storesNothing: boolean;
   /** Each indexed source's reach, by `rootReachKey`. */
   roots: [string, RootReach][];
}
