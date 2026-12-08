// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a build needs from the plan about its stored upstreams: the plan's
 * facts ({@link ChainedPlanFacts}, {@link chainedPlanFacts}) and the manifest
 * the compiler renders over ({@link manifestForCompiler},
 * {@link upstreamReuseFromManifest}); which upstream entries are current for
 * their source, and the refusal of one a host supplied that the build cannot
 * use ({@link HostSuppliedWrongTierError}); the environment surface a build
 * reads ({@link BuildEnvironment}); and a run's results named
 * package-relative.
 */

import { underCompilerKeys } from "../domain/binding";
import { readsTable } from "../domain/table_name";
import {
   compiledSourceIDOf,
   compilerBuildId,
   generatedNameOwner,
   plannedAddressOf,
   type PlanAddresses,
   withheldKeysOf,
   withoutWithheldKeys,
} from "./run_plan";
import { type MaterializePlan } from "../domain/table_plans";
import type { PersistSource } from "@malloydata/malloy";
import { Manifest } from "@malloydata/malloy";
import {
   ChainedShapeNotCarriedError,
   UpstreamConnectionUnprovenError,
} from "../../../errors";
import { logger } from "../../../logger";
import {
   ManifestEntry,
   RefusedSource,
   SourceFailure,
   entryDestination,
} from "../domain/types";
import { groupAliasesByName, planSourceIds } from "../domain/source_aliases";
import type { ApiConnection } from "../../model";
import { packageRelativeText } from "../../../package_relative_text";

/**
 * What a build needs from the plan about stored tables: which reached sources
 * are stored and whether their tables are at hand. These are the PLAN's facts,
 * not a definition's: `#@ persist` is inherited and `extend` keeps the SQL, so
 * an extension or rename shares the base's table, and a definition does not
 * say which name wrote the annotation. Every name whose SQL hashes to one
 * content address is that table (`aliasesBySourceName`).
 */
export interface ChainedPlanFacts {
   /**
    * Every persist source's `sourceID`, inheritors and renames included. By id
    * because a name is not unique across a package's models.
    */
   persistSourceIds: ReadonlySet<string>;
   /** The names sharing one table, keyed by each of them (groupAliasesByName). */
   aliasesBySourceName: Record<string, string[]>;
   /**
    * Each source's content address (its manifest key) by `sourceID`. Absent
    * when the source's SQL could not be rendered.
    */
   addressBySourceId: Record<string, string | undefined>;
   /**
    * Each source's key as the compiler computes it (`compilerBuildId`),
    * which differs from its address only where the publisher folds more into
    * the address, and under which alone the compiler finds its entry.
    */
   compilerKeyBySourceId: Record<string, string | undefined>;
   /**
    * The plan's own sourceIDs for a source name at a content address
    * ({@link planSourceIds}), so a chained build rebinds an upstream only where
    * the downstream's model means that source. Absent without a plan, which
    * leaves upstreams matched by name.
    */
   sourceIDsFor?: (sourceName: string, sourceEntityId: string) => string[];
   /**
    * The plan's source names at each content address, for messages; an
    * address it holds is one the plan knows ({@link upstreamEntryIsCurrent}).
    * Absent without a plan, which leaves every entry trusted.
    */
   namesByAddress?: Record<string, readonly string[]>;
   /**
    * The connections the plan's sources at each content address are on. An
    * entry built on another connection is not their table
    * ({@link upstreamEntryIsCurrent}). Absent without a plan.
    */
   connectionsByAddress?: Record<string, readonly string[]>;
   /**
    * The keys the plan withheld because sources on two connections share
    * them (`withheldKeysOf`): no manifest handed to the compiler holds one
    * ({@link manifestForCompiler}), since Malloy substitutes a table by its
    * key alone.
    */
   withheldKeys?: ReadonlySet<string>;
   /**
    * The configured connections that may share a digest with another
    * (connection_digest_peers.ts): an entry that names no connection is never
    * read as an upstream on one ({@link upstreamEntryIsCurrent}).
    */
   digestSharedConnections?: {
      has(connectionName: string): boolean;
      unread?(connectionName: string): boolean;
   };
   /**
    * Whether the host instructed this run (orchestrated), supplying its
    * manifest and references. A host-supplied upstream entry the build
    * cannot use is then refused by name ({@link HostSuppliedWrongTierError}):
    * a host that hands a build such a table (two workers with separate
    * stores sharing one config) is a case the host must prevent. A
    * self-instructed run's build that reads one fails its strict render.
    * Absent means self-instructed.
    */
   hostInstructed?: boolean;
   /** The plan's `#(materialize)` plans by sourceID. */
   materializePlans?: Readonly<Record<string, MaterializePlan>>;
}

/** A build with no plan to consult: nothing is known to be stored. */
export const NO_PLAN_FACTS: ChainedPlanFacts = {
   persistSourceIds: new Set(),
   aliasesBySourceName: {},
   addressBySourceId: {},
   compilerKeyBySourceId: {},
};

/**
 * The run's manifest as the compiler must see it: the entry of a source whose
 * address folds in its destination also under the compiler's own key, since `persistedTableFor` looks it up by
 * that key and would otherwise inline (or strictly miss) the upstream. Only for
 * the compiler's renders; the ledger stays keyed by address.
 *
 * Sources folded apart share one compiler key. `reached`, the persisted
 * sources the rendered source can read (by sourceID, through every upstream
 * the render may inline: {@link persistedReach}), decides which of them may
 * fill it: a key a reached source maps to holds only a reached source's own
 * entry, or none, never a same-SQL sibling's, whose table may be of another
 * age. Absent, the first source with an entry fills it.
 */
export function manifestForCompiler(
   given: Manifest["buildManifest"],
   planFacts: Pick<
      ChainedPlanFacts,
      "addressBySourceId" | "compilerKeyBySourceId" | "withheldKeys"
   >,
   reached?: ReadonlySet<string>,
): Manifest["buildManifest"] {
   // A key sources on two connections share is never handed to the
   // compiler: it would substitute one connection's table for the other's.
   const withheld = planFacts.withheldKeys ?? new Set<string>();
   const kept = withoutWithheldKeys(given.entries, withheld);
   const full = kept === given.entries ? given : { ...given, entries: kept };
   const entries = { ...full.entries };
   let changed = false;
   // A reached source's key holds a reached source's own table, or nothing:
   // a sibling's entry under it (filed below, or a sibling whose address IS
   // the key) is never read in its place. Every reached source with an entry
   // fills its key first; only a key none of them filled is cleared.
   const claimed = new Set<string>();
   if (reached !== undefined) {
      const filled = new Set<string>();
      for (const sourceID of reached) {
         const key = planFacts.compilerKeyBySourceId[sourceID];
         const address = planFacts.addressBySourceId[sourceID];
         if (key === undefined || address === undefined) continue;
         claimed.add(key);
         if (!(address in full.entries)) continue;
         filled.add(key);
         if (key !== address) {
            entries[key] = full.entries[address];
            changed = true;
         }
      }
      for (const key of claimed) {
         if (!filled.has(key) && key in entries) {
            delete entries[key];
            changed = true;
         }
      }
   }
   const keyed = changed ? { ...full, entries } : full;
   // Every other key: the first source with an entry fills it, as every
   // manifest handed to Malloy is filed (underCompilerKeys).
   return underCompilerKeys(
      keyed,
      Object.entries(planFacts.addressBySourceId).flatMap(
         ([sourceID, address]) => {
            const key = planFacts.compilerKeyBySourceId[sourceID];
            return address === undefined || key === undefined
               ? []
               : [[address, key] as const];
         },
      ),
      claimed,
   );
}

/**
 * How a build read the stored tables its source depends on, decided from the
 * compiler's own lookup: an upstream was read from its table exactly when its
 * address is in `substituted` (the manifest the build SQL was rendered with),
 * whatever the entry is called (a by-reference entry has no `sourceName`).
 *
 * - `inManifestOnly`: upstreams whose entry `manifestExcludingStorage`
 *   drops (one in a storage destination, or one that is not current); a
 *   build that read one would recompute it (`inlined`).
 * A stop at `rootAddress` is the table being built (an extension shares its
 * base's address), not an upstream. An upstream with no address is skipped;
 * a build that truly reads it fails on its own render.
 *
 * - `inlined`: why the build SQL would recompute an upstream from its
 *   definition rather than read its table. No build may: the caller refuses
 *   the build when any is listed ({@link refuseInlinedUpstreams}).
 *
 * `sqlInlinesStored` is a floor under the walk: it compares the build SQL with
 * one rendered with every stored entry available, catching a join declared on
 * a stored stop itself (`daily` with `join_one: c is daily_counts`, the latter
 * excluded) that only the compiler reaches.
 *
 * `upstreamReuse` is `reused` whenever the build reads a stored upstream;
 * nothing writes `recomputed` (retained in the schema for older entries).
 */
export function upstreamReuseFromManifest(params: {
   reached: readonly { name: string; sourceID: string }[];
   addressBySourceId: Record<string, string | undefined>;
   /** The manifest the compiler substituted from (excluded entries left out). */
   substituted: Record<string, unknown>;
   /** The run's whole manifest, excluded entries included. */
   full: Record<string, unknown>;
   /** The run's entries so far, by id, for a storage entry's destination. */
   builtEntries: Record<string, ManifestEntry>;
   /** The build SQL differs from the SQL rendered with every stored entry available. */
   sqlInlinesStored: boolean;
   /** The content address of the source being built; a stop sharing it is its own table. */
   rootAddress?: string;
   /**
    * The upstreams left out because their table moved since its build, by
    * address: why, for one the build reads, else undefined (not read).
    */
   moved?: ReadonlyMap<string, string | undefined>;
   /**
    * The source is a persisted view's or named query's build source, whose
    * companion blanks every source-level `#@` line: the compiler substitutes
    * no upstream's table, so each upstream would be read through its
    * definition, whatever the manifest holds (`inlined`). The plan builds
    * such a source over its upstreams' tables or refuses it, so this is an
    * invariant's input, never a path.
    */
   readsDefinitions?: boolean;
}): {
   fields: Pick<ManifestEntry, "upstreamReuse">;
   inManifestOnly: string[];
   inlined: string[];
} {
   const inManifestOnly: string[] = [];
   const inlined: string[] = [];
   let upstreams = 0;
   for (const { name, sourceID } of params.reached) {
      const address = params.addressBySourceId[sourceID];
      if (address !== undefined && address === params.rootAddress) continue;
      // No address: had this build read it, its own render would have failed.
      if (address === undefined) continue;
      upstreams++;
      if (params.readsDefinitions) {
         const why =
            `persisted upstream '${name}' is not read from its table: a ` +
            `persisted view or query builds from its source's definition`;
         if (!inlined.includes(why)) inlined.push(why);
         continue;
      }
      if (address in params.substituted) continue;
      if (params.moved?.has(address)) {
         // Its table moved since its build: the build refused it if read
         // (refuseMovedRead), else it is unused.
         const why = params.moved.get(address);
         if (why !== undefined) inlined.push(why);
         continue;
      }
      if (address in params.full) {
         // Excluded from the warehouse manifest. Read only if the compare
         // says a stored table was inlined; otherwise an unused join.
         if (!params.sqlInlinesStored) continue;
         inManifestOnly.push(name);
         const built = params.builtEntries[address];
         const destination = built && entryDestination(built);
         inlined.push(
            destination
               ? `persisted upstream '${name}' is materialized in storage ` +
                    `destination '${destination}', which a warehouse build cannot read`
               : `persisted upstream '${name}''s manifest entry is not a ` +
                    `table a warehouse build can read`,
         );
         continue;
      }
      // In no manifest: a join the query never reads, or one a strict
      // render misses.
   }
   // A stored table was inlined and no walk stop accounts for it: a join on a
   // stored stop's own definition, which only the compiler reached.
   if (
      params.sqlInlinesStored &&
      inlined.length === 0 &&
      inManifestOnly.length === 0
   ) {
      inlined.push(
         `the build SQL inlines a stored table reached through a refinement ` +
            `declared on a stored upstream (a join the walk does not follow)`,
      );
   }
   const fields: Pick<ManifestEntry, "upstreamReuse"> =
      upstreams === 0 && !params.sqlInlinesStored
         ? {}
         : { upstreamReuse: "reused" };
   return { fields, inManifestOnly, inlined };
}

/**
 * The invariant every build holds: none recomputes a persisted upstream from
 * its definition. The plan refuses each shape that would (a persisted result
 * not over its upstreams' tables, a database build over a stored table), and
 * a strict render or the moved-upstream check refuses the rest, so `inlined`
 * ({@link upstreamReuseFromManifest}) is expected empty. Should one get
 * through, the build is refused loudly (logged with `reason:
 * upstream_inlined`, failed as `chained_shape_not_carried`), never written.
 */
export function refuseInlinedUpstreams(
   sourceName: string,
   inlined: readonly string[],
): void {
   if (inlined.length === 0) return;
   logger.error(
      "A build would recompute a persisted upstream from its definition; refused",
      { sourceName, reason: "upstream_inlined", reasons: inlined },
   );
   throw new ChainedShapeNotCarriedError(
      `Failed to materialize source '${sourceName}': ${inlined.join("; ")}, ` +
         `and a build never recomputes a persisted upstream from its ` +
         `definition`,
   );
}

/**
 * A compiler strict manifest miss, recognized by its `code` (the contract),
 * with the `sourceID` parsed from the message when it has the shape the
 * real-compiler spec pins. A reworded message yields a miss of an unnamed
 * source, not no miss. The id belongs on the error object, which Malloy does
 * not put there.
 */
export function strictMissSourceId(
   err: unknown,
): { sourceID?: string } | undefined {
   const e = err as { code?: unknown; message?: unknown } | null;
   if (e?.code !== "runtime-manifest-strict-miss") return undefined;
   const sourceID =
      typeof e.message === "string"
         ? /Persisted source '([^']+)' not found in manifest/.exec(
              e.message,
           )?.[1]
         : undefined;
   return { sourceID };
}

/**
 * The name a reason gives a source: a name only a `#(materialize)` source's
 * generated files declare (`<src>__mat`, in a file the package never shows)
 * by the author's source it stands for ({@link generatedNameOwner}), any
 * other as it is.
 */
export function presentedSourceName(
   name: string,
   planFacts: Pick<ChainedPlanFacts, "materializePlans">,
): string {
   return (
      generatedNameOwner(
         name,
         Object.values(planFacts.materializePlans ?? {}),
      ) ?? name
   );
}

/**
 * Derive {@link ChainedPlanFacts} from the compiled plan.
 *
 * Each source is addressed as its plan recorded it (`plannedAddressOf`),
 * which `build_targets_address_equality.spec.ts` pins equal to
 * `target.buildId` where the address folds in nothing more. The compiler's
 * key is kept beside it (`compilerKeyBySourceId`, read by
 * `manifestForCompiler`).
 */
export function chainedPlanFacts(
   /** The plan's tables, with what it addresses them by. */
   plan: Parameters<typeof plannedAddressOf>[0] & {
      tables: Readonly<Record<string, { source: PersistSource }>>;
   },
): ChainedPlanFacts {
   const planSources: { name: string; sourceEntityId?: string }[] = [];
   const planSourcesById: Record<
      string,
      { name: string; sourceEntityId?: string }
   > = {};
   const addressBySourceId: Record<string, string | undefined> = {};
   const compilerKeyBySourceId: Record<string, string | undefined> = {};
   const namesByAddress: Record<string, string[]> = {};
   const connectionsByAddress: Record<string, string[]> = {};
   const { tables } = plan;
   for (const [sourceID, { source }] of Object.entries(tables)) {
      let sourceEntityId: string | undefined;
      try {
         sourceEntityId = plannedAddressOf(plan, sourceID, source);
         compilerKeyBySourceId[sourceID] = compilerBuildId(source);
      } catch {
         // Unrenderable (unbound parameter, given): no address to group by.
         // The eligibility gate refuses it on its own path.
      }
      planSources.push({ name: source.name, sourceEntityId });
      planSourcesById[sourceID] = { name: source.name, sourceEntityId };
      addressBySourceId[sourceID] = sourceEntityId;
      // A `#(materialize)` table under the sourceID its build source was
      // compiled under too, which a downstream compiled over the table reads
      // it by (a view or rollup re-rooting it), so its chained build finds
      // the upstream's address and key as for any other.
      const compiledID = compiledSourceIDOf(source);
      if (compiledID !== undefined && !(compiledID in tables)) {
         planSourcesById[compiledID] = { name: source.name, sourceEntityId };
         addressBySourceId[compiledID] = sourceEntityId;
         compilerKeyBySourceId[compiledID] = compilerKeyBySourceId[sourceID];
      }
      if (sourceEntityId !== undefined) {
         (namesByAddress[sourceEntityId] ??= []).push(source.name);
         const connections = (connectionsByAddress[sourceEntityId] ??= []);
         if (!connections.includes(source.connectionName)) {
            connections.push(source.connectionName);
         }
      }
   }
   return {
      // With each `#(materialize)` table's compiled sourceID, as above.
      persistSourceIds: new Set(Object.keys(planSourcesById)),
      aliasesBySourceName: groupAliasesByName(planSources),
      addressBySourceId,
      compilerKeyBySourceId,
      sourceIDsFor: planSourceIds(planSourcesById),
      namesByAddress,
      connectionsByAddress,
      withheldKeys: withheldKeysOf(
         (plan as { addresses?: PlanAddresses }).addresses,
      ),
   };
}

/**
 * Whether a manifest entry describes the table its source has NOW (pinned by
 * build_upstreams.spec.ts): a warehouse table on a connection the address's
 * sources are on. An entry that names a storage destination (written by an
 * older release, or a host's) keeps its source's content address but is no
 * table a warehouse build reads, so it is never used as an upstream. An
 * address the plan does not know, or a run with no plan, keeps every entry.
 */
export function upstreamEntryIsCurrent(
   address: string,
   entry: Pick<
      ManifestEntry,
      "destination" | "storageDestinationName" | "connectionName"
   >,
   planFacts: Pick<
      ChainedPlanFacts,
      | "namesByAddress"
      | "connectionsByAddress"
      | "withheldKeys"
      | "digestSharedConnections"
   >,
): boolean {
   // An address sources on two connections share names neither's table.
   if (planFacts.withheldKeys?.has(address)) return false;
   // Built on a connection none of the address's sources is on: another
   // connection's table, whatever its tier.
   const connections = planFacts.connectionsByAddress?.[address];
   if (
      connections &&
      entry.connectionName !== undefined &&
      !connections.includes(entry.connectionName)
   ) {
      return false;
   }
   // Naming no connection, on a connection whose digest another may share:
   // its address does not say which connection built it.
   if (
      entry.connectionName === undefined &&
      connections?.some((c) => planFacts.digestSharedConnections?.has(c))
   ) {
      return false;
   }
   if (!planFacts.namesByAddress?.[address]) return true;
   return !entryDestination(entry);
}

/**
 * Why `entry`, the run's entry for the upstream `name` at `address`, does not
 * prove it was built on the connection the plan's sources there are on, or
 * undefined when it does or the plan does not know the address: it names
 * another connection, or none while another configured connection may share
 * that connection's digest, or the address is withheld. The cases
 * {@link upstreamEntryIsCurrent} leaves out for their connection.
 */
export function upstreamConnectionUnproven(
   name: string,
   address: string,
   entry: Pick<ManifestEntry, "connectionName">,
   planFacts: Pick<
      ChainedPlanFacts,
      "connectionsByAddress" | "withheldKeys" | "digestSharedConnections"
   >,
): string | undefined {
   if (planFacts.withheldKeys?.has(address)) {
      return (
         `'${name}' shares its content address with a source on another ` +
         `connection, so no stored table at it is told apart by connection`
      );
   }
   const connections = planFacts.connectionsByAddress?.[address];
   if (!connections) return undefined;
   if (
      entry.connectionName !== undefined &&
      !connections.includes(entry.connectionName)
   ) {
      return (
         `'${name}' is read on ${connections.map((c) => `'${c}'`).join(" or ")}, ` +
         `but its manifest entry was built on '${entry.connectionName}'`
      );
   }
   if (
      entry.connectionName === undefined &&
      connections.some((c) => planFacts.digestSharedConnections?.has(c))
   ) {
      if (digestUnread(connections, planFacts)) {
         return (
            `'${name}''s manifest entry names no connectionName, and the ` +
            `digest of a connection that could share ` +
            `${connections.map((c) => `'${c}'`).join(" or ")}'s could not be ` +
            `read, so its address does not say which connection built it ` +
            `(a later run reads the digests again)`
         );
      }
      return (
         `'${name}''s manifest entry names no connectionName, and another ` +
         `configured connection may share the digest of ` +
         `${connections.map((c) => `'${c}'`).join(" or ")}, so its address ` +
         `does not say which connection built it`
      );
   }
   return undefined;
}

/**
 * Whether `connections` have peers only because a digest could not be read
 * (`DigestPeers.unread`).
 */
function digestUnread(
   connections: readonly string[],
   planFacts: Pick<ChainedPlanFacts, "digestSharedConnections">,
): boolean {
   const peers = planFacts.digestSharedConnections;
   return connections.some(
      (c) => peers?.has(c) && (peers.unread?.(c) ?? false),
   );
}

/**
 * Refuse a build that reads an upstream whose entry does not prove its
 * connection ({@link upstreamConnectionUnproven}), with
 * {@link UpstreamConnectionUnprovenError}: never a recompute, never a read of
 * another connection's rows.
 */
export function refuseUnprovenUpstreams(
   sourceName: string,
   reached: readonly { name: string; sourceID: string }[],
   builtEntries: Readonly<Record<string, ManifestEntry>>,
   planFacts: Pick<
      ChainedPlanFacts,
      | "addressBySourceId"
      | "connectionsByAddress"
      | "withheldKeys"
      | "digestSharedConnections"
   >,
): void {
   const unproven: {
      name: string;
      detail: string;
      address: string;
      unread: boolean;
   }[] = [];
   for (const { name, sourceID } of reached) {
      const address = planFacts.addressBySourceId[sourceID];
      if (address === undefined) continue;
      const entry = builtEntries[address];
      if (!entry) continue;
      const detail = upstreamConnectionUnproven(
         name,
         address,
         entry,
         planFacts,
      );
      if (detail !== undefined) {
         const connections = planFacts.connectionsByAddress?.[address] ?? [];
         unproven.push({
            name,
            detail,
            address,
            unread:
               entry.connectionName === undefined &&
               !planFacts.withheldKeys?.has(address) &&
               digestUnread(connections, planFacts),
         });
      }
   }
   if (unproven.length > 0) {
      throw new UpstreamConnectionUnprovenError(
         sourceName,
         unproven,
         [...new Set(unproven.map((u) => u.address))].sort(),
         unproven.every((u) => u.unread),
      );
   }
}

/**
 * A host-instructed build refused because the host supplied an upstream's
 * entry that is not a table the build can use ({@link wrongTierDetail}).
 * Deterministic:
 * the same instructions fail the same way, so `retryable: false`
 * (build_failure_class.ts), and the host sees why.
 */
export class HostSuppliedWrongTierError extends Error {
   readonly missing: readonly string[];

   constructor(
      sourceName: string,
      upstreams: readonly { name: string; detail: string }[],
   ) {
      super(
         `Failed to materialize source '${sourceName}': the host supplied an ` +
            `upstream entry this build cannot use: ` +
            upstreams.map((u) => u.detail).join("; ") +
            `. An instructed build refuses rather than recomputing that ` +
            `upstream from raw; supply the entry for the table the upstream ` +
            `has now.`,
      );
      this.name = "HostSuppliedWrongTierError";
      this.missing = upstreams.map((u) => u.name);
   }
}

/**
 * Why an upstream's entry is not current ({@link upstreamEntryIsCurrent}): it
 * names a storage destination, shares its address with a source on another
 * connection, names another connection, or names none where another
 * connection may share its connection's digest.
 */
export function wrongTierDetail(
   name: string,
   address: string,
   entry: Pick<
      ManifestEntry,
      "destination" | "storageDestinationName" | "connectionName"
   >,
   planFacts: Pick<
      ChainedPlanFacts,
      "connectionsByAddress" | "withheldKeys" | "digestSharedConnections"
   >,
): string {
   const destination = entryDestination(entry);
   if (destination) {
      return (
         `'${name}''s manifest entry is a table in storage destination ` +
         `'${destination}', which a warehouse build cannot ` +
         `read, so this build does not use it`
      );
   }
   if (planFacts.withheldKeys?.has(address)) {
      return (
         `'${name}' shares its content address with a source on another ` +
         `connection, so no stored table is told apart by connection and ` +
         `this build does not use its manifest entry`
      );
   }
   const connections = planFacts.connectionsByAddress?.[address];
   if (
      connections &&
      entry.connectionName !== undefined &&
      !connections.includes(entry.connectionName)
   ) {
      return (
         `'${name}' is read on ${connections.map((c) => `'${c}'`).join(" or ")}, ` +
         `but its manifest entry was built on '${entry.connectionName}', so ` +
         `this build does not use it`
      );
   }
   return (
      `'${name}''s manifest entry names no connection, and another ` +
      `configured connection may share its connection's digest, so this ` +
      `build does not use it`
   );
}

/**
 * The narrow environment surface the build path needs, plus the environment
 * root (for a plain-DuckDB destination's file path).
 *
 * The two lookups are separate on purpose, and that is the security property:
 * `getApiConnection` resolves the SOURCE read from, `getStorageDestination`
 * where an extract or an admin drop WRITES. They read disjoint lists, so a
 * write can never be steered into a connection by naming it.
 */
export interface BuildEnvironment {
   getApiConnection(connectionName: string): ApiConnection;
   getStorageDestination(destinationName: string): ApiConnection;
   /**
    * Every configured storage destination: a managed connection's tables
    * are written with the credentials of the one over its catalog
    * (managed_build.ts). Absent in test doubles: none.
    */
   listStorageDestinations?(): readonly ApiConnection[];
   getEnvironmentPath(): string;
   /**
    * The configured connections that may share a digest with another
    * (connection_digest_peers.ts). Absent in test doubles: none.
    */
   digestSharedConnections?(): Promise<{
      has(connectionName: string): boolean;
      unread?(connectionName: string): boolean;
   }>;
   /**
    * The scope managed connection `connectionName`'s storage secret was built
    * with when it attached (`managedScopeOf`), attaching it first; undefined
    * when none is recorded. A build on a managed catalog holds the files it
    * reads to it (managed_build.ts). Absent in test doubles: such a build
    * that reads a table is refused.
    */
   managedStorageScope?(
      connectionName: string,
   ): Promise<readonly string[] | undefined>;
   /** For the usage record a metered build emits. */
   getEnvironmentName(): string;
   /**
    * The root of the package being built, which the build's reads of author
    * files stay inside. Absent in test doubles: those reads are then confined
    * to the files the model compiled from alone.
    */
   getPackagePath?(): string;
   /**
    * The drift handler, for a build that found an upstream's table not as
    * its plan recorded it (SchemaIncompatibleError): the package reads its
    * tables and derives its plan again. Absent in test doubles.
    */
   reportIncompatible?(handles: readonly string[]): void;
}

/**
 * `environment` scoped to one run of `pkg`: its root and its drift handler.
 * The environment itself is left as it is.
 */
export function withPackageScope<E extends BuildEnvironment>(
   environment: E,
   pkg: {
      getPackagePath(): string;
      reportIncompatible?(handles: readonly string[]): void;
   },
): E {
   const scoped = Object.create(environment) as E;
   const packagePath = pkg.getPackagePath();
   scoped.getPackagePath = () => packagePath;
   if (pkg.reportIncompatible) {
      scoped.reportIncompatible = (handles) => pkg.reportIncompatible!(handles);
   }
   return scoped;
}

/**
 * The build manifest a warehouse build renders over, with every entry it
 * cannot read removed: one in a storage destination, or one that is not
 * current ({@link upstreamEntryIsCurrent}). Dropping them makes the compiler
 * INLINE the upstream (or strictly miss) instead of emitting a cross-engine
 * reference. Database entries keep their dialect-quoted table path so the
 * downstream FROM resolves a case-preserved table on a case-folding engine.
 * Preserves `strict`.
 */
export function manifestExcludingStorage(
   manifest: Manifest,
   builtEntries: Record<string, ManifestEntry>,
   planFacts: Pick<
      ChainedPlanFacts,
      | "namesByAddress"
      | "connectionsByAddress"
      | "withheldKeys"
      | "digestSharedConnections"
   > = NO_PLAN_FACTS,
): Manifest["buildManifest"] {
   const reduced = new Manifest();
   reduced.strict = manifest.strict;
   // Reuse the already dialect-quoted names, not the raw physical names.
   const quoted = manifest.buildManifest.entries;
   for (const [id, entry] of Object.entries(builtEntries)) {
      if (
         !entryDestination(entry) &&
         quoted[id] &&
         upstreamEntryIsCurrent(id, entry, planFacts)
      ) {
         if (planFacts.namesByAddress && !(id in planFacts.namesByAddress)) {
            // Kept: the plan does not know this address, so nothing
            // says whether it is current. Logged, since an unlabeled reference
            // here could still be a stored table's name.
            logger.debug(
               "Kept an unlabeled manifest entry for an address the plan does not know",
               { sourceEntityId: id, sourceName: entry.sourceName },
            );
         }
         reduced.update(id, { tableName: quoted[id].tableName });
      }
   }
   return reduced.buildManifest;
}

/**
 * A run's results with every message a reader of the run sees (a failure's
 * reason, an entry's error or recompute reason, a refusal's message) naming
 * the package's files package-relative, never by where the server keeps
 * them: a compile error names its file by the URL it was loaded from.
 */
export function packageRelativeRun(
   run: {
      entries: Record<string, ManifestEntry>;
      failures: Record<string, SourceFailure>;
      refused: Record<string, RefusedSource>;
   },
   packagePath: string,
): {
   entries: Record<string, ManifestEntry>;
   failures: Record<string, SourceFailure>;
   refused: Record<string, RefusedSource>;
} {
   const rel = (text: string) => packageRelativeText(text, packagePath);
   const each = <T>(
      record: Record<string, T>,
      map: (value: T) => T,
   ): Record<string, T> =>
      Object.fromEntries(Object.entries(record).map(([k, v]) => [k, map(v)]));
   return {
      entries: each(run.entries, (e) => ({
         ...e,
         ...(typeof e.error === "string" ? { error: rel(e.error) } : {}),
      })),
      failures: each(run.failures, (f) => ({ ...f, reason: rel(f.reason) })),
      refused: each(run.refused, (r) =>
         typeof r.message === "string" ? { ...r, message: rel(r.message) } : r,
      ),
   };
}

/**
 * The stored upstream tables a database build's SQL reads, as
 * `ManifestEntry.builtFrom` records them: each entry of the run's manifest,
 * other than the table being built (`rootAddress`), whose table the SQL reads
 * by its whole name ({@link readsTable}), with its entry's `builtAt`. Sorted
 * by address. Undefined when it reads none.
 */
export function builtFromOf(
   buildSQL: string,
   /** Absent for a build given no manifest (a direct call): it read none. */
   manifest: Manifest["buildManifest"] | undefined,
   builtEntries: Readonly<Record<string, ManifestEntry>>,
   rootAddress: string | undefined,
): ManifestEntry["builtFrom"] {
   return builtFromAddresses(
      Object.entries(manifest?.entries ?? {}).flatMap(
         ([address, { tableName }]) =>
            address !== rootAddress &&
            tableName &&
            readsTable(buildSQL, tableName)
               ? [address]
               : [],
      ),
      builtEntries,
   );
}

/**
 * `ManifestEntry.builtFrom` for the stored tables at `addresses` a build
 * read, each with its entry's `builtAt`. Sorted by address. Undefined when
 * none has a table.
 */
function builtFromAddresses(
   addresses: readonly string[],
   builtEntries: Readonly<Record<string, ManifestEntry>>,
): ManifestEntry["builtFrom"] {
   const out: NonNullable<ManifestEntry["builtFrom"]> = [];
   for (const address of new Set(addresses)) {
      const entry = builtEntries[address];
      if (!entry?.physicalTableName) continue;
      out.push({
         sourceEntityId: address,
         physicalTableName: entry.physicalTableName,
         ...(entryDestination(entry)
            ? { storageDestinationName: entryDestination(entry) }
            : {}),
         ...(entry.builtAt ? { builtAt: entry.builtAt } : {}),
         // An incremental upstream's boundary as read: an extension's range
         // ends no later (incremental_upstream.ts).
         ...(entry.ledger
            ? { coveredThrough: entry.ledger.coveredThrough }
            : {}),
      });
   }
   out.sort((a, b) =>
      a.sourceEntityId < b.sourceEntityId
         ? -1
         : a.sourceEntityId > b.sourceEntityId
           ? 1
           : 0,
   );
   return out.length > 0 ? out : undefined;
}
