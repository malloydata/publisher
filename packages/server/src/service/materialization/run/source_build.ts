// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One source's build ({@link SourceBuilder}): render its build SQL over the
 * run's manifest, decide once how its stored upstreams are read, resolve the
 * query metadata every statement carries, then hand it to the database tier's
 * adapter (tier.ts). Called by the instructed build, and replaceable as one
 * of the service's run collaborators.
 *
 * Refuses an upstream a host supplied that the build cannot use and names a
 * strict miss by the author's source.
 */

import { parseSourceID } from "../../core/source_identity";
import { errorCodeOf } from "../../../error_code";
import { plannedModelDefOf } from "../../model/ir/compiled_model";
import { versionFact } from "../../model/version_facts";
import type {
   Connection as MalloyConnection,
   Manifest,
   PersistSource,
} from "@malloydata/malloy";
import {
   ChainedUpstreamMissingError,
   ConnectionError,
   SchemaIncompatibleError,
} from "../../../errors";
import { logger } from "../../../logger";
import { recordUpstreamReadUnchecked } from "./run_telemetry";
import {
   mergeQueryMetadata,
   type QueryMetadata,
} from "../../connections/query_metadata";
import {
   buildSQLOf,
   compiledSourceIDOf,
   resolveQueryMetadata,
} from "./run_plan";
import { authorModelLiftContext, withEverySource } from "../text/author_model";
import { reachPersisted } from "../text/source_map";
import {
   BuildInstruction,
   ManifestEntry,
   entryDestination,
} from "../domain/types";
import { isPersistedResultSourceID } from "../domain/table_plans";
import type { ExtensionParent } from "./incremental_apply";
import type { DatabaseBuildRequest } from "./tier";
import type { TargetCheckpoint } from "./target_checkpoints";
import { DatabaseTier } from "./database_build_strategy";
import { extractScopeOf } from "../../connections/connection_type";
import { isManagedCatalog, withManagedBuildSession } from "./managed_build";
import {
   sourceIncrementalRefresh,
   type IncrementalRunContext,
} from "./incremental_build";
import {
   BuildEnvironment,
   builtFromOf,
   ChainedPlanFacts,
   HostSuppliedWrongTierError,
   manifestExcludingStorage,
   NO_PLAN_FACTS,
   presentedSourceName,
   refuseInlinedUpstreams,
   strictMissSourceId,
   refuseUnprovenUpstreams,
   upstreamReuseFromManifest,
} from "./build_upstreams";
import {
   pinBuild,
   refusedForConnection,
   type BuildPin,
} from "../domain/build_resolution";
import {
   BuildQueryMetadata,
   connectionMetadataLayers,
   withPublisherRun,
} from "./build_query_tag";
import { compiledTextReader } from "../../../utils";
import { movedSinceBuild, type UpstreamMove } from "./database_column_read";

type LiftContext = ReturnType<typeof authorModelLiftContext>;
const LIFT_CONTEXT = versionFact<LiftContext>("lift context");

/**
 * The persisted sources `persistSource` reads, from the author's model
 * (`reachPersisted`), with the lift context the walk used: `reached`, the
 * stored tables a build stacks on or reports, and `reachedIds`, those and
 * every persisted source below them, which alone may fill a compiler key
 * they map to (`BuildPin.compilerManifest`).
 */
export function persistedReach(
   persistSource: PersistSource,
   environment: Pick<BuildEnvironment, "getPackagePath" | "modelFacts">,
   planFacts: Pick<
      ChainedPlanFacts,
      | "persistSourceIds"
      | "originalsSourceIds"
      | "compilerKeyBySourceId"
      | "materializePlans"
   >,
): {
   lift: LiftContext;
   reached: ReturnType<typeof reachPersisted>;
   reachedIds: ReadonlySet<string>;
} {
   const plannedDef = plannedModelDefOf(persistSource);
   const build = () =>
      authorModelLiftContext(
         plannedDef,
         compiledTextReader(plannedDef, environment.getPackagePath?.()),
      );
   // Once for the run, so each author file is read once.
   const facts = plannedDef
      ? environment.modelFacts?.of(plannedDef)
      : undefined;
   const lift = facts ? facts.getOrMake(LIFT_CONTEXT, build) : build();
   // Which stored tables this source reads, and whether the substituted
   // manifest holds each, decided once. It drives the refusal of a missing
   // upstream and the entry's `upstreamReuse`.
   const isPersisted = (_name: string, sourceID: string) =>
      planFacts.persistSourceIds.has(sourceID);
   // The model of a `#(materialize)` source's build declares it under a
   // generated name.
   const every = withEverySource(lift, plannedDef);
   const declared = every.sourceNameById.get(
      compiledSourceIDOf(persistSource) ?? persistSource.sourceID,
   );
   const walked = reachPersisted(
      every,
      declared ?? persistSource.name,
      isPersisted,
   );
   const reached = planFacts.originalsSourceIds?.has(persistSource.sourceID)
      ? { ...walked, persisted: [] }
      : walked;
   // An upstream the render inlines (its table absent) is compiled through to
   // what it reads, so the compiler can look up any persisted source below
   // it: those keys belong to this source's reach too, except a key that a
   // source nearer to this one has, whose table is read before them.
   const reachedIds = new Set<string>();
   const keys = new Set<string | undefined>();
   const parent = extensionParentChecked(persistSource.sourceID, planFacts);
   let level = reached.persisted;
   if (level.length === 0 && parent)
      level = [{ ...parent, name: parent.sourceName }];
   while (level.length > 0) {
      const next = level.filter(
         ({ sourceID }) =>
            !reachedIds.has(sourceID) &&
            !keys.has(planFacts.compilerKeyBySourceId[sourceID]),
      );
      for (const { sourceID } of next) {
         reachedIds.add(sourceID);
         const key = planFacts.compilerKeyBySourceId[sourceID];
         if (key !== undefined) keys.add(key);
      }
      level = next.flatMap(
         ({ name }) => reachPersisted(every, name, isPersisted).persisted,
      );
   }
   // A reason names an upstream by its author's name.
   const persisted = reached.persisted.map((upstream) => ({
      ...upstream,
      name: presentedSourceName(
         // A name only its sourceID gives is that ID.
         parseSourceID(upstream.name)?.name ?? upstream.name,
         planFacts,
      ),
   }));
   return { lift, reached: { ...reached, persisted }, reachedIds };
}

/**
 * The persisted sources a chained build's drift check reads the tables of:
 * those the build reaches through the author's model (`reached`), and, for
 * a `#(materialize)` extension, the parent whose table its build reads
 * ({@link extensionParentChecked}). The extension's author text names the
 * parent, not the generated build source its build compiles, so the walk
 * never reaches the parent: without it, an extension would be built over a
 * parent table retyped since the parent's build, unchecked.
 */
export function driftCheckedSourceIds(
   reached: ReadonlySet<string>,
   sourceID: string,
   planFacts: Pick<ChainedPlanFacts, "materializePlans">,
): ReadonlySet<string> {
   const parent = extensionParentChecked(sourceID, planFacts);
   if (!parent || reached.has(parent.sourceID)) return reached;
   return new Set([...reached, parent.sourceID]);
}

/**
 * The parent of a `#(materialize)` extension, whose table its build reads,
 * which the build's drift check holds to the parent's recorded columns
 * ({@link movedUpstreams}). Undefined for any other source.
 */
function extensionParentChecked(
   sourceID: string,
   planFacts: Pick<ChainedPlanFacts, "materializePlans">,
) {
   return planFacts.materializePlans?.[sourceID]?.buildsOver;
}

/**
 * The stored upstreams, by address, whose table holds other columns
 * than its build recorded ({@link movedSinceBuild}): retyped or dropped in
 * the warehouse since, or never checkable. A build must not read such a
 * table in place of its source, whose address and recorded types say it is
 * built from what that source computes, so the render leaves its entry out
 * and the build, when it reads it, is refused ({@link refuseMovedRead}).
 *
 * Only the entries the source can read are checked
 * ({@link driftCheckedSourceIds}), each table once, and never one this run
 * built (`builtThisRun`), whose columns were captured moments ago: each a
 * database table on the build's own connection, which is the one its SQL
 * reads them through. An entry in a storage destination is never read by a
 * warehouse build (`manifestExcludingStorage`), so it is not checked.
 *
 * A table whose build recorded no column types cannot be checked. One that a
 * `#(materialize)` source is built over counts as moved; one that it only
 * joins is read, with a warning.
 */
async function movedUpstreams(args: {
   reach: ReturnType<typeof persistedReach>;
   manifest: Manifest;
   builtEntries: Record<string, ManifestEntry>;
   planFacts: ChainedPlanFacts;
   connection: MalloyConnection;
   builtThisRun?: ReadonlySet<string>;
   rootAddress?: string;
   /** The name its warnings give the source built. */
   sourceName: string;
   /** The source built: an extension's parent is checked too. */
   sourceID: string;
   /**
    * The source built is a rollup: its build reads its base through a
    * generated alias (`<base>__rollup_base`), so an upstream is named by the
    * source whose build wrote its table instead.
    */
   rollup?: boolean;
}): Promise<MovedUpstreams> {
   const { reach, manifest, builtEntries, planFacts } = args;
   const tables = new Map<
      string,
      { name: string; entry: ManifestEntry; joined: boolean }
   >();
   const parent = extensionParentChecked(args.sourceID, planFacts);
   const parentAddress = parent && planFacts.addressBySourceId[parent.sourceID];
   const materialized = planFacts.materializePlans?.[args.sourceID];
   for (const sourceID of driftCheckedSourceIds(
      reach.reachedIds,
      args.sourceID,
      planFacts,
   )) {
      const address = planFacts.addressBySourceId[sourceID];
      if (address === undefined || address === args.rootAddress) continue;
      if (tables.has(address) || args.builtThisRun?.has(address)) continue;
      const entry = builtEntries[address];
      if (!entry || !(address in manifest.buildManifest.entries)) continue;
      if (entryDestination(entry)) continue;
      tables.set(address, {
         name: driftCheckedUpstreamName({
            sourceID,
            address,
            entry,
            lifted: reach.lift.sourceNameById.get(sourceID),
            parent,
            planFacts,
            rollup: args.rollup === true,
         }),
         entry,
         joined: materialized !== undefined && address !== parentAddress,
      });
   }
   if (tables.size === 0) return new Map();
   const reasons = await movedSinceBuild(
      new Map([...tables].map(([address, { entry }]) => [address, entry])),
      args.connection,
   );
   const moved = new Map<string, { name: string } & UpstreamMove>();
   for (const [address, move] of reasons) {
      const { name, joined } = tables.get(address)!;
      if (move.kind === "types_unrecorded" && planFacts.hostInstructed) {
         noteUntypedReference(args.sourceName, name, "chained");
         continue;
      }
      if (move.kind === "types_unrecorded" && joined) {
         logger.warn(
            "A build joins a stored source's table unchecked: the table's own build recorded no column types, so a column altered since cannot be seen; build that source again to record them",
            { sourceName: args.sourceName, upstream: name },
         );
         recordUpstreamReadUnchecked("chained");
         continue;
      }
      moved.set(address, { name, ...move });
   }
   return moved;
}

/**
 * The name a drift check's warning or refusal gives an upstream it holds:
 * as the build's model names it (`lifted`), else an extension's parent by
 * its author's name, else as its entry records it. A rollup's build reads
 * its base through a generated alias (`<base>__rollup_base`), so for a
 * rollup it is the source whose build wrote the table, as its entry or the
 * plan records it.
 */
export function driftCheckedUpstreamName(args: {
   sourceID: string;
   address: string;
   entry: Pick<ManifestEntry, "sourceName">;
   lifted: string | undefined;
   parent: { sourceID: string; sourceName: string } | undefined;
   planFacts: Pick<ChainedPlanFacts, "namesByAddress" | "materializePlans">;
   rollup: boolean;
}): string {
   const { sourceID, address, entry, parent } = args;
   const recorded =
      entry.sourceName ?? args.planFacts.namesByAddress?.[address]?.[0];
   return (
      (args.rollup ? recorded : undefined) ??
      (args.lifted && presentedSourceName(args.lifted, args.planFacts)) ??
      (sourceID === parent?.sourceID ? parent.sourceName : undefined) ??
      entry.sourceName ??
      address
   );
}

/**
 * Logs and counts an upstream table read unchecked: a host's reference with
 * no `nativeSchema`, whose columns cannot be checked against its build, is
 * read as before, since no build reads its definition instead. A build's own entry
 * without types is refused instead (movedUpstreams).
 */
export function noteUntypedReference(
   sourceName: string,
   upstream: string,
   build: "chained" | "rollup",
): void {
   logger.warn(
      "A strict build reads a referenced upstream table unchecked: the reference carries no nativeSchema, so a column altered since its build cannot be seen; send nativeSchema on each reference",
      { sourceName, upstream },
   );
   recordUpstreamReadUnchecked(build);
}

/** {@link movedUpstreams}: each moved upstream's name and why, by address. */
type MovedUpstreams = ReadonlyMap<string, { name: string } & UpstreamMove>;

/** What a build says of a stored upstream whose table moved since its build. */
function movedDetail(name: string, reason: string): string {
   return (
      `persisted upstream '${name}' was not read from its table, since ` +
      `${reason}`
   );
}

/**
 * The build SQL, rendered strictly, so that a missing upstream is refused;
 * the manifest it was rendered over; and `readable`, the upstreams whose
 * tables it may read. A build that reads two upstreams with one compiler key
 * is rendered with neither's table, over what they are built from.
 */
function renderStrict(
   persistSource: PersistSource,
   quoted: Manifest["buildManifest"],
   planFacts: Pick<ChainedPlanFacts, "compilerKeyBySourceId">,
   { reached, reachedIds }: ReturnType<typeof persistedReach>,
   pin: BuildPin,
) {
   const buildManifest = pin.compilerManifest(quoted, reachedIds);
   const filled = pin.compilerManifest(quoted, reachedIds, { twins: "any" });
   const buildSQL = buildSQLOf(persistSource, filled);
   const withheld =
      Object.keys(filled.entries).length !==
      Object.keys(buildManifest.entries).length;
   const live = { ...buildManifest, strict: false };
   const liveSQL = withheld ? buildSQLOf(persistSource, live) : buildSQL;
   if (liveSQL === buildSQL) {
      return { buildSQL, buildManifest, readable: reached.persisted };
   }
   logger.warn(
      "A build reads a table that stored sources with the same SQL share a key for, and cannot tell which source it reads: it reads what they are built from instead",
      { sourceName: persistSource.name },
   );
   return {
      buildSQL: liveSQL,
      buildManifest: live,
      readable: reached.persisted.filter(({ sourceID }) => {
         const key = planFacts.compilerKeyBySourceId[sourceID];
         return key !== undefined && key in live.entries;
      }),
   };
}

/**
 * Render a source's build SQL over the run's manifest, refusing an upstream a
 * host supplied that the build cannot use and naming a strict miss by the
 * author's source; with what the later stages read from the render.
 */
function renderBuildSQL(
   persistSource: PersistSource,
   manifest: Manifest,
   builtEntries: Record<string, ManifestEntry>,
   planFacts: ChainedPlanFacts,
   reach: ReturnType<typeof persistedReach>,
   moved: MovedUpstreams,
   pin: BuildPin,
) {
   // Warehouse-executed build SQL cannot see a table in a storage
   // destination, so such an entry is excluded from the build manifest, and
   // a render that reads one inlines it. The build renders strictly: its
   // buildSQL is what runs.
   //
   // `reducedManifest` is keyed by address only, as the ledger is; the
   // compiler looks an upstream up by its own key, which differs from the
   // address of a source whose address folds in a `name=` or projection. So
   // the render reads the pin's compiler manifest, which
   // also files each bound entry under that key: for an upstream this
   // source reads, only that upstream's own entry, never a same-SQL
   // sibling's, and none where it reads both. Every counterfactual render
   // below is the same pin with an address resolved otherwise.
   //
   // `_model._modelDef` is compiler-internal. If a compiler bump removes it,
   // the walk below finds nothing and the entry carries no
   // `upstreamReuse`: a visible gap, not a wrong answer.
   const { lift, reached, reachedIds } = reach;
   // The pin refuses an upstream whose table moved since its build too, so
   // the render inlines it, and a build that reads it is refused
   // (refuseMovedRead).
   const reducedManifest = manifestExcludingStorage(
      manifest,
      builtEntries,
      planFacts,
      pin,
   );
   const quoted = {
      entries: manifest.buildManifest.entries,
      strict: manifest.strict,
   };
   // Warehouse entries the pin refuses for their connection or tier, by
   // address.
   const wrongTier = Object.entries(builtEntries).filter(([address]) =>
      suppliedAtWrongTier(address, manifest, pin),
   );

   // The not-current upstreams a strict render misses, by the name its
   // error quotes; a reference carries no sourceName, so the plan's names
   // for the address are tried too.
   const staleMisses = (err: unknown) => {
      const message = err instanceof Error ? err.message : String(err);
      return wrongTier.flatMap(([address, entry]) => {
         const name = [
            ...(entry.sourceName ? [entry.sourceName] : []),
            ...(planFacts.namesByAddress?.[address] ?? []),
         ].find((n) => message.includes(`'${n}'`));
         return name ? [{ address, entry, name }] : [];
      });
   };
   const refuseHostSupplied = (
      stale: ReturnType<typeof staleMisses>,
   ): never => {
      // An entry that does not prove its connection is refused as such,
      // typed (`upstream_connection_unproven`), before the wrong-tier reason.
      refuseUnprovenAt(
         persistSource.name,
         stale.map((st) => ({ name: st.name, address: st.address })),
         builtEntries,
         planFacts,
      );
      throw new HostSuppliedWrongTierError(
         persistSource.name,
         stale.map((s) => ({
            name: s.name,
            detail: pin.unusable(s.name, s.address, s.entry),
         })),
      );
   };
   // A host-instructed build refuses an upstream entry the host supplied
   // that is not current, when this source reads it. A
   // source reads an upstream exactly when adding that upstream's entry back
   // changes its permissive render (the table replaces the inlined SQL);
   // permissive renders never throw, so a genuinely missing upstream cannot
   // hide one, and the check does not depend on which miss a strict render
   // happens to report first. The entry is rendered only to compare, never
   // run.
   if (planFacts.hostInstructed && wrongTier.length > 0) {
      const render = (bind: string[]) =>
         buildSQLOf(
            persistSource,
            pin.compilerManifest({ ...quoted, strict: false }, reachedIds, {
               bind,
            }),
         );
      let base: string | undefined;
      try {
         base = render([]);
      } catch {
         // The source does not render at all; the build below reports why.
      }
      if (base !== undefined) {
         const read = wrongTier.flatMap(([address, entry]) => {
            let withEntry: string;
            try {
               withEntry = render([address]);
            } catch {
               return [];
            }
            if (withEntry === base) return [];
            const name =
               entry.sourceName ??
               planFacts.namesByAddress?.[address]?.[0] ??
               address;
            return [{ address, entry, name }];
         });
         if (read.length > 0) refuseHostSupplied(read);
      }
   }
   // A strict miss as a reason names it: a name only the generated files
   // declare by the author's source it stands for, read from the
   // companion's own name for it or its declared name.
   const presentedMiss = (sourceID: string, name?: string) => {
      for (const n of [name, parseSourceID(sourceID)?.name ?? sourceID]) {
         if (n === undefined) continue;
         const presented = presentedSourceName(n, planFacts);
         if (presented !== n) return presented;
      }
      return undefined;
   };
   const movedRead = upstreamsRead(
      persistSource,
      quoted,
      pin,
      reachedIds,
      moved,
   );
   refuseMovedRead(persistSource.name, movedRead);
   let strict: ReturnType<typeof renderStrict>;
   try {
      strict = renderStrict(persistSource, quoted, planFacts, reach, pin);
   } catch (err) {
      // A strict render misses an upstream whose entry was supplied but is
      // not current: say that, not Malloy's generic miss.
      const stale = staleMisses(err);
      if (planFacts.hostInstructed && stale.length > 0) {
         refuseHostSupplied(stale);
      }
      if (stale.length > 0) {
         throw new ChainedUpstreamMissingError(
            stale.map((s) => s.name),
            `Failed to materialize source '${persistSource.name}': ` +
               stale
                  .map((s) => pin.unusable(s.name, s.address, s.entry))
                  .join("; ") +
               `, and strict upstreams forbid recomputing it from raw`,
         );
      }
      // A strict miss of a `#(materialize)` parent names its generated
      // build source, in a file the package never shows: refused by the
      // author's name instead, so it is attributed to that source.
      const missed = strictMissSourceId(err)?.sourceID;
      const parent =
         missed === undefined
            ? undefined
            : presentedMiss(missed, lift.sourceNameById.get(missed));
      if (parent !== undefined) {
         throw new ChainedUpstreamMissingError(
            [parent],
            `Failed to materialize source '${persistSource.name}': ` +
               `persisted upstream '${parent}' is not in this build's ` +
               `manifest (neither built in this run nor supplied by ` +
               `reference), and strict upstreams forbid recomputing it ` +
               `from raw`,
         );
      }
      throw err;
   }
   return {
      pin,
      reducedManifest,
      ...strict,
      wrongTier,
      reached,
      reachedIds,
      moved,
      movedRead,
   };
}

/**
 * A build that reads an upstream whose table moved since its build is
 * refused, naming each and why ({@link SchemaIncompatibleError}, for the
 * drift handler): it is never recomputed from raw. Where the only reason is
 * that a read got no answer, nothing says that a table moved: the build
 * fails as one whose database did not answer, for a later one to read again.
 */
function refuseMovedRead(sourceName: string, movedRead: MovedUpstreams): void {
   if (movedRead.size === 0) return;
   const read = [...movedRead.values()];
   if (read.every(({ kind }) => kind === "unanswered")) {
      throw new ConnectionError(
         `Failed to materialize source '${sourceName}': ` +
            read
               .map(
                  ({ name, reason }) =>
                     `the table of persisted upstream '${name}' was not checked, since ${reason}`,
               )
               .join("; ") +
            `. Nothing was built. Build again once the database answers.`,
         { callerSafe: true },
      );
   }
   const details = read.map(({ name, reason }) => movedDetail(name, reason));
   throw new SchemaIncompatibleError(
      `Failed to materialize source '${sourceName}': ` +
         details.join("; ") +
         `, and a downstream is never built by recomputing its upstreams ` +
         `from raw. The package reads its tables and derives its plan again.`,
      [...movedRead.keys()],
   );
}

/**
 * The upstreams of `refused`, which the pin leaves out, that the build
 * actually reads, by address: those whose entry, put back, changes the
 * permissive render (its table would replace the SQL inlined for it). An
 * upstream the source does not read (a join the query never uses) changes
 * nothing, and refuses no build.
 */
export function upstreamsRead<T>(
   persistSource: PersistSource,
   quoted: Manifest["buildManifest"],
   pin: BuildPin,
   reachedIds: ReadonlySet<string>,
   refused: ReadonlyMap<string, T>,
): ReadonlyMap<string, T> {
   if (refused.size === 0) return refused;
   const render = (bind: string[]) =>
      buildSQLOf(
         persistSource,
         pin.compilerManifest({ ...quoted, strict: false }, reachedIds, {
            bind,
         }),
      );
   let base: string | undefined;
   try {
      base = render([]);
   } catch {
      // Unrenderable: every one counts as read (fail safe).
   }
   const read = new Map<string, T>();
   for (const [address, upstream] of refused) {
      let withEntry: string | undefined;
      try {
         withEntry = base === undefined ? undefined : render([address]);
      } catch {
         // As above.
      }
      if (withEntry === undefined || withEntry !== base) {
         read.set(address, upstream);
      }
   }
   return read;
}

/**
 * The nearest stored upstreams the build actually reads
 * ({@link upstreamsRead}) whose entry does not prove its connection. The
 * run's manifest holds no table for one, so it is put in to compare renders.
 */
function unprovenUpstreamsRead(
   persistSource: PersistSource,
   quoted: Manifest["buildManifest"],
   builtEntries: Readonly<Record<string, ManifestEntry>>,
   planFacts: ChainedPlanFacts,
   { reached, reachedIds }: ReturnType<typeof persistedReach>,
   pin: BuildPin,
) {
   const unproven = new Map<string, (typeof reached.persisted)[number]>();
   const entries = { ...quoted.entries };
   for (const upstream of reached.persisted) {
      const address = planFacts.addressBySourceId[upstream.sourceID];
      const resolved = address === undefined ? undefined : pin.resolve(address);
      if (!resolved || !refusedForConnection(resolved)) continue;
      unproven.set(address!, upstream);
      entries[address!] = {
         tableName: builtEntries[address!].physicalTableName ?? address!,
      };
   }
   return [
      ...upstreamsRead(
         persistSource,
         { ...quoted, entries },
         pin,
         reachedIds,
         unproven,
      ).values(),
   ];
}

/**
 * Classify the stored upstreams a source reads: the entry's `upstreamReuse`
 * fields and whether the build SQL inlined a stored table. A host-instructed
 * build that reads a not-current upstream refuses.
 */
function classifyStoredUpstreams(
   persistSource: PersistSource,
   instruction: BuildInstruction,
   manifest: Manifest,
   builtEntries: Record<string, ManifestEntry>,
   contentSourceEntityId: string | undefined,
   planFacts: ChainedPlanFacts,
   rendered: ReturnType<typeof renderBuildSQL>,
   overStoredUpstreams = false,
) {
   const {
      pin,
      reducedManifest,
      buildManifest,
      wrongTier,
      readable,
      reachedIds,
      buildSQL,
      moved,
      movedRead,
   } = rendered;
   // The compiler's reach, rendered permissively over the full manifest and
   // compared with the build SQL: a difference means a stored table was
   // inlined. It only classifies: a failed render is logged and the entry
   // omits `upstreamReuse`. It does not run when nothing was excluded.
   //
   // A moved upstream is left out of the render for a reason of its own
   // (`movedRead`), not because it was excluded: compared without it, so
   // `sqlInlinesStored` still means a stored table inlined.
   const everyUnmoved = Object.keys(manifest.buildManifest.entries).filter(
      (address) => !moved.has(address),
   );
   const excludedSomething =
      Object.keys(reducedManifest.entries).length !== everyUnmoved.length;
   let sqlInlinesStored = false;
   let classified = true;
   try {
      if (excludedSomething) {
         sqlInlinesStored =
            buildSQLOf(
               persistSource,
               pin.compilerManifest(
                  { ...manifest.buildManifest, strict: false },
                  reachedIds,
                  { bind: everyUnmoved },
               ),
            ) !== buildSQL;
      }
   } catch (err) {
      classified = false;
      logger.warn(
         "Could not classify a database build's stored upstreams; the entry carries no upstreamReuse",
         {
            sourceName: persistSource.name,
            code: errorCodeOf(err),
         },
      );
   }
   const reuse = classified
      ? upstreamReuseFromManifest({
           reached: readable,
           addressBySourceId: planFacts.addressBySourceId,
           substituted: buildManifest.entries,
           full: manifest.buildManifest.entries,
           builtEntries,
           sqlInlinesStored,
           moved: new Map(
              [...moved].map(([address, { name, reason }]) => [
                 address,
                 movedRead.has(address) ? movedDetail(name, reason) : undefined,
              ]),
           ),
           // The content address: orchestrators may assign their own ids.
           rootAddress: contentSourceEntityId ?? instruction.sourceEntityId,
           readsDefinitions:
              !overStoredUpstreams &&
              isPersistedResultSourceID(persistSource.sourceID),
        })
      : { fields: {}, inManifestOnly: [], inlined: [] };
   refuseInlinedUpstreams(persistSource.name, reuse.inlined);
   // A host-instructed build that read an upstream whose entry is not
   // current refuses (HostSuppliedWrongTierError): the host handed it a
   // table it must not read. Any other such read failed its strict render
   // above.
   if (planFacts.hostInstructed && wrongTier.length > 0) {
      const wrongTierAddresses = new Map(wrongTier);
      const refused: { name: string; detail: string }[] = [];
      for (const { name, sourceID } of readable) {
         const address = planFacts.addressBySourceId[sourceID];
         const entry =
            address === undefined ? undefined : wrongTierAddresses.get(address);
         if (!entry || !reuse.inManifestOnly.includes(name)) continue;
         refused.push({
            name,
            detail: pin.unusable(name, address!, entry),
         });
      }
      if (refused.length > 0) {
         throw new HostSuppliedWrongTierError(persistSource.name, refused);
      }
   }
   return { reuse };
}

/**
 * {@link refuseUnprovenUpstreams} for upstreams named by their address: an
 * entry the host supplied that names no connection, where another shares its
 * digest, is refused as such (`upstream_connection_unproven`), before any
 * wrong-tier reason.
 */
function refuseUnprovenAt(
   sourceName: string,
   upstreams: readonly { name: string; address: string }[],
   builtEntries: Readonly<Record<string, ManifestEntry>>,
   planFacts: Parameters<typeof refuseUnprovenUpstreams>[3],
): void {
   // Only an entry that names no connection: one built on another
   // connection is the host's wrong-tier entry, refused as such.
   const unnamed = upstreams.filter(
      ({ address }) => builtEntries[address]?.connectionName === undefined,
   );
   refuseUnprovenUpstreams(
      sourceName,
      unnamed.map(({ name, address }) => ({ name, sourceID: address })),
      builtEntries,
      {
         ...planFacts,
         addressBySourceId: Object.fromEntries(
            unnamed.map(({ address }) => [address, address]),
         ),
      },
   );
}

/** The database tier's adapter: a delta, else a full rebuild. */
const DATABASE = new DatabaseTier();

/** One source's build: what {@link buildSource} reads. */
export interface SourceBuildOptions {
   /**
    * The run's cancel signal. Passed to the statements that read the
    * warehouse (the CTAS, an incremental delta) and never to a swap, DROP or
    * backup, so a cancel never leaves a half-swapped table.
    */
   signal?: AbortSignal;
   persistSource: PersistSource;
   instruction: BuildInstruction;
   connection: MalloyConnection;
   manifest: Manifest;
   environment: BuildEnvironment;
   builtEntries: Record<string, ManifestEntry>;
   buildMetadata?: BuildQueryMetadata;
   /** Absent leaves the full-rebuild path. */
   incremental?: IncrementalRunContext;
   /**
    * The content address, NOT the caller-assigned
    * `instruction.sourceEntityId`. Recorded on the covered_through ledger and
    * COMPARED on every read, so a boundary is never read against different
    * SQL: a changed source seeds instead of deltaing onto a stale table. It
    * is not part of the ledger key, so a boundary stays findable across
    * versions.
    */
   contentSourceEntityId?: string;
   /** The default knows nothing; only test seams rely on it. */
   planFacts?: ChainedPlanFacts;
   /**
    * The source is a rollup: its drift check names an upstream by the
    * source whose build wrote its table ({@link driftCheckedUpstreamName}).
    */
   rollup?: boolean;
   /**
    * The name this build's warnings give its source when that is not the
    * name it compiles under: a rollup's label (rollupLabel), never
    * its generated `<base>__rollup__…` source. Absent: its own name.
    */
   presentedName?: string;
   /**
    * A persisted view's or named query's build source compiled over its
    * upstreams' stored tables (persisted_view_compile.ts): it reads each
    * upstream as any chained build does, from its table through the
    * manifest, not through its definition.
    */
   overStoredUpstreams?: boolean;
   /**
    * The addresses this run built so far: their tables' columns were
    * captured by their own builds, so a chained build does not read them
    * again ({@link movedUpstreams}).
    */
   builtThisRun?: ReadonlySet<string>;
   /** The run's record of this table, written as its build moves (tier.ts). */
   checkpoint?: TargetCheckpoint;
   /** Asked before the built table replaces the served one (tier.ts). */
   assertInputsHold?: DatabaseBuildRequest["assertInputsHold"];
   /** Who the built table is stamped as built by (tier.ts). */
   stampAs?: DatabaseBuildRequest["stampAs"];
}

/**
 * One source's build: render its SQL over the run's manifest, decide once how
 * its stored upstreams are read, resolve the query metadata every statement
 * carries, then hand it to the database tier's adapter (see tier.ts). Records
 * and returns the manifest entry. A database COPY uses a staging table and an
 * atomic rename for crash-safety; the staging name derives from the
 * sourceEntityId.
 */
export async function buildSource(
   options: SourceBuildOptions,
): Promise<ManifestEntry> {
   const {
      persistSource,
      instruction,
      connection,
      manifest,
      environment,
      builtEntries,
      buildMetadata,
      incremental,
      contentSourceEntityId,
      planFacts = NO_PLAN_FACTS,
      rollup,
      presentedName,
      signal,
      builtThisRun,
      overStoredUpstreams,
   } = options;
   const physicalTableName = instruction.physicalTableName;
   const reach = persistedReach(persistSource, environment, planFacts);
   const moved = await movedUpstreams({
      reach,
      manifest,
      builtEntries,
      planFacts,
      connection,
      ...(builtThisRun ? { builtThisRun } : {}),
      rootAddress: contentSourceEntityId ?? instruction.sourceEntityId,
      sourceName: presentedName ?? persistSource.name,
      sourceID: persistSource.sourceID,
      ...(rollup ? { rollup } : {}),
   });
   // Each upstream entry of the run resolved once, for this build: those it
   // built so far read over those it was seeded with.
   const pin = pinBuild(builtEntries, planFacts, moved, builtThisRun);
   // An upstream whose entry does not prove it was built on this source's
   // connection is never read: the build is refused, typed, for the host.
   refuseUnprovenUpstreams(
      persistSource.name,
      unprovenUpstreamsRead(
         persistSource,
         manifest.buildManifest,
         builtEntries,
         planFacts,
         reach,
         pin,
      ),
      builtEntries,
      planFacts,
   );
   const rendered = reportingDrift(environment, () =>
      renderBuildSQL(
         persistSource,
         manifest,
         builtEntries,
         planFacts,
         reach,
         moved,
         pin,
      ),
   );
   const { buildSQL } = rendered;
   const extensionParent = extensionParentOf({
      persistSource,
      planFacts,
      builtEntries,
      builtThisRun,
      incremental,
   });

   const { reuse } = classifyStoredUpstreams(
      persistSource,
      instruction,
      manifest,
      builtEntries,
      contentSourceEntityId,
      planFacts,
      rendered,
      overStoredUpstreams === true,
   );

   // Every statement of this build carries the same metadata so query history
   // shows it as one unit of work.
   const runOptions = buildRunSQLOptions(
      persistSource,
      environment,
      buildMetadata,
   );

   // Incremental refresh: a source with `refresh="incremental"` and a usable
   // watermark advances by a bounded delta; anything else gets `undefined`
   // and falls through to the CTAS. One narrowing, so the incremental
   // touchpoints never disagree.
   const request: DatabaseBuildRequest = {
      persistSource,
      instruction,
      connection,
      manifest,
      buildSQL,
      runOptions,
      upstreamReuse: reuse.fields,
      incrementalRefresh: sourceIncrementalRefresh(incremental, persistSource, {
         physicalTableName,
         sourceEntityId: contentSourceEntityId,
         ...(extensionParent ? { parent: extensionParent } : {}),
      }),
      ...(signal ? { signal } : {}),
      ...(options.assertInputsHold
         ? { assertInputsHold: options.assertInputsHold }
         : {}),
      ...(options.checkpoint ? { checkpoint: options.checkpoint } : {}),
      ...(options.stampAs ? { stampAs: options.stampAs } : {}),
   };
   // A managed DuckLake catalog's serve attach is read-only: its build runs
   // on a session of its own that holds the catalog read-write, with the
   // credentials of the storage destination over the catalog, if any.
   const apiConnection = managedConnectionOf(environment, persistSource);
   const compiledAs = extractScopeOf(connection)?.catalog;
   const built = apiConnection
      ? await withManagedBuildSession(
           {
              connection: apiConnection,
              environmentPath: environment.getEnvironmentPath(),
              sourceName: presentedName ?? persistSource.name,
              physicalTableName,
              buildSQL,
              destinations: environment.listStorageDestinations?.() ?? [],
              // The view the SQL was compiled on names the catalog by its
              // destination's name; the build session, by the connection's.
              ...(compiledAs ? { compiledAs } : {}),
              ...(environment.managedStorageScope
                 ? {
                      managedScope: () =>
                         environment.managedStorageScope!(
                            persistSource.connectionName,
                         ),
                   }
                 : {}),
              ...(signal ? { signal } : {}),
           },
           (session, sql) =>
              DATABASE.build({
                 ...request,
                 buildSQL: sql,
                 connection: session,
              }),
        )
      : await DATABASE.build(request);
   // The stored upstream tables its SQL read, as provenance.
   const builtFrom = builtFromOf(
      buildSQL,
      manifest.buildManifest,
      builtEntries,
      contentSourceEntityId ?? instruction.sourceEntityId,
   );
   return withExtensionReuse(
      builtFrom ? { ...built, builtFrom } : built,
      planFacts,
      persistSource.sourceID,
   );
}

/** The source's connection config when it is a managed DuckLake catalog. */
function managedConnectionOf(
   environment: BuildEnvironment,
   persistSource: Pick<PersistSource, "connectionName">,
) {
   let connection;
   try {
      connection = environment.getApiConnection(persistSource.connectionName);
   } catch {
      return undefined;
   }
   return isManagedCatalog(connection) ? connection : undefined;
}

/**
 * `entry` labelled `upstreamReuse: "reused"` when it is a `#(materialize)`
 * extension table whose build read its parent's table (its `builtFrom`
 * names the parent's address) and nothing else labelled it. The author's
 * text names the parent, not its generated build source, so the manifest
 * walk that labels other builds does not see it.
 */
function withExtensionReuse(
   entry: ManifestEntry,
   planFacts: ChainedPlanFacts,
   sourceID: string,
): ManifestEntry {
   if (entry.upstreamReuse !== undefined) return entry;
   const parent = planFacts.materializePlans?.[sourceID]?.buildsOver;
   const address = parent && planFacts.addressBySourceId[parent.sourceID];
   if (address === undefined) return entry;
   return (entry.builtFrom ?? []).some((b) => b.sourceEntityId === address)
      ? { ...entry, upstreamReuse: "reused" }
      : entry;
}

/**
 * For an incremental extension table its plan links to its parent's table
 * (`buildsOver.mode.incremental`): the parent as this run holds it, which
 * its refresh follows (incremental_upstream.ts). Undefined for any other
 * source.
 */
function extensionParentOf(args: {
   persistSource: Pick<PersistSource, "sourceID">;
   planFacts: Pick<ChainedPlanFacts, "materializePlans" | "addressBySourceId">;
   builtEntries: Readonly<Record<string, ManifestEntry>>;
   builtThisRun: ReadonlySet<string> | undefined;
   incremental: IncrementalRunContext | undefined;
}): ExtensionParent | undefined {
   const over =
      args.planFacts.materializePlans?.[args.persistSource.sourceID]
         ?.buildsOver;
   const coordinate = over?.mode.incremental?.coordinate;
   if (!over || !coordinate) return undefined;
   const address = args.planFacts.addressBySourceId[over.sourceID];
   if (address === undefined) return undefined;
   return {
      address,
      name: over.sourceName,
      coordinate,
      parentIncremental:
         args.incremental?.declarations[over.sourceID]?.incremental === true,
      entry: args.builtEntries[address],
      builtThisRun: args.builtThisRun?.has(address) ?? false,
   };
}

/**
 * The `RunSQLOptions` for one source's build statements. Layers, least
 * specific first: connection default, the model's declaration (via
 * {@link resolveQueryMetadata}), then the run's context naming the source.
 * On a BigQuery or Snowflake connection the run's own tag
 * (`publisher_run`) rides as well, even with the opt-in metadata off.
 *
 * Fails OPEN: a build must not fail over metadata, so an unresolvable
 * connection contributes no default and a dropped property is logged and
 * metered rather than thrown.
 */
function buildRunSQLOptions(
   persistSource: PersistSource,
   environment: BuildEnvironment,
   buildMetadata: BuildQueryMetadata | undefined,
): { queryMetadata?: QueryMetadata } {
   if (!buildMetadata) return {};
   const connectionLayers = connectionMetadataLayers(
      environment,
      persistSource.connectionName,
   );
   const resolved = mergeQueryMetadata({
      connection: connectionLayers.default,
      enforced: connectionLayers.enforced,
      model: resolveQueryMetadata(
         persistSource,
         buildMetadata.packageMaterialization,
      ),
      context: { ...buildMetadata.context, source: persistSource.name },
   });
   if (resolved.drops.length > 0) {
      logger.warn("Dropped query-metadata properties for a build", {
         sourceName: persistSource.name,
         drops: resolved.drops,
      });
   }
   // The run's tag rides even with the opt-in metadata off.
   const metadata = withPublisherRun(
      resolved.metadata,
      persistSource.dialectName,
      buildMetadata.publisherRunId,
   );
   return metadata ? { queryMetadata: metadata } : {};
}

/** `render`, handing a moved upstream's tables to the drift handler. */
function reportingDrift<T>(environment: BuildEnvironment, render: () => T): T {
   try {
      return render();
   } catch (err) {
      if (err instanceof SchemaIncompatibleError && err.handles.length > 0) {
         environment.reportIncompatible?.(err.handles);
      }
      throw err;
   }
}

/**
 * Whether the entry at `address` is a warehouse table supplied for its
 * upstream that `pin` refuses for its connection or tier: in the build
 * manifest, naming no storage destination, and refused other than for a
 * move. A failed or refused upstream has no entry, so its downstream fails
 * as that upstream having failed in this run (strictMissReason).
 */
function suppliedAtWrongTier(
   address: string,
   manifest: Manifest,
   pin: BuildPin,
): boolean {
   const r = pin.resolve(address);
   return (
      r?.state === "refused" &&
      r.destination === undefined &&
      r.code !== "upstream-moved" &&
      address in manifest.buildManifest.entries
   );
}
