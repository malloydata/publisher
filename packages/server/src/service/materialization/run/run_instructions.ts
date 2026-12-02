// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The build instructions a run takes: an auto-run's own, derived from the
 * compiled plan with readable table names and carry-forward of unchanged
 * sources ({@link deriveSelfInstructions}); a host's, checked against the plan
 * ({@link validateInstructions}); and where each instructed table lives
 * ({@link writeTargetsFor}). Called by the materialization service.
 *
 * Reads the plan and the gates and writes nothing; logs and counts what it
 * refuses. A source the eligibility gate refuses is returned as refused and serves live.
 */

import {
   contractDigest,
   parseContract,
   servableContract,
} from "../domain/column_contract";
import { PACKAGE_SANDBOX_CONNECTION } from "../../connection_config";
import { pastDeclaredWindow } from "./freshness_stamp";
import { instructionTier } from "../domain/placement";
import type { PersistSource } from "@malloydata/malloy";
import * as path from "path";
import { fileURLToPath } from "url";
import {
   entryTable,
   recordedTableKey,
   mayBeSameTable,
   placedLeafKey,
} from "../domain/physical_table";
import { tableNamesFoldCase } from "../domain/storage_table_path";
import {
   authorModelPath,
   namesBefore,
   readableTableName,
   readableVersion,
   sourceLabel,
   hasReservedTableSuffix,
   tableNameParts,
} from "../domain/table_name";
import {
   isPersistedQuerySourceID,
   pairLeafContractKeys,
   splitSourceID,
   type MaterializePlan,
} from "../domain/table_plans";
import {
   BuildInstructionsInvalidError,
   MaterializationEligibilityError,
} from "../../../errors";
import { logger } from "../../../logger";
import { errMessage } from "../../../utils";
import { recordEligibilityRefused } from "./run_telemetry";
import {
   packageTableSuffix,
   versionedTableName,
   versionTableSuffix,
   type WriteTarget,
} from "../../versions/materialization_scope";
import {
   assertNoUnboundParameter,
   assertPlacementNamed,
   assertTierEligible,
   plannedAddressOf,
   foldDistinctTableNames,
   planAddresses,
   type RunPlan,
   sharedTables,
   storedColumnNames,
   tierGateInputs,
   unkeyableRefusal,
} from "./run_plan";
import {
   edgesBySourceID,
   sourcesInBuildOrder,
} from "../domain/compiled_build_plan";
import {
   BuildInstruction,
   BuildPlan,
   LedgerEntry,
   ManifestEntry,
   RefusedSource,
} from "../domain/types";
import {
   sourceIncrementalRefresh,
   type IncrementalRunContext,
} from "./incremental_build";
import type { EligibilityTier } from "./materialization_instructed_run";
import {
   allSourcesRefusedError,
   refusalRecord,
} from "./materialization_instructed_run";
import { resolveStorageDestination } from "./build_upstreams";
import { selfAssignTableName, STAGING_ID_LEN } from "./build_table_names";
import { hasAuthorTableName } from "./table_ownership";

/**
 * Whose tables an auto-run names (see deriveSelfInstructions). Absent: the
 * names as written, as only a test seam asks for.
 */
export interface SelfTableNaming {
   environmentName: string;
   packageName: string;
   /** The version that owns the run's tables, under `scope: version`. */
   ownedVersion?: string;
   /**
    * Where the package is on this server, which a source's declaring model
    * path is read relative to (see modelPathOf).
    */
   packagePath?: string;
}

/**
 * A table an auto-run built under a new name or in a new place, in place of
 * the table an earlier run built for the same source (the same content
 * address) on the same connection: its name changed, or its `storage=`
 * destination did. Once the run commits, the old table is reclaimed when
 * Publisher can prove it is its own, and is otherwise kept, and listed as
 * kept when it sits at an author's `name=` (Reclaimer.reclaimRenamedTables).
 */
export interface RenamedTable {
   sourceEntityId: string;
   /** The source the table is built for, which a kept table's warning names. */
   sourceName?: string;
   /** The earlier run's table. */
   previousName: string;
   /** The table this run builds instead. */
   physicalTableName: string;
   connectionName: string;
   /** Where this run builds the table: its storage destination, if any. */
   storageDestinationName?: string;
   /**
    * Where the earlier table is, when that is not where this run builds:
    * its storage destination, or none for the source's own database. Absent
    * when the place is the same.
    */
   previousPlace?: { storageDestinationName?: string };
}

/*
 * A run's build instructions: derived by auto-run from the compiled plan, or
 * checked when a caller supplies them, and where each instructed table lives.
 */

/** A source the eligibility gate cleared, at its content address. */
interface ClearedSource {
   persistSource: PersistSource;
   sourceEntityId: string;
   destination: string | undefined;
}

/**
 * The persist sources a run may build (respecting `sourceNames`), in build
 * order, and those the eligibility gate refused. Throws when `sourceNames`
 * targets a refused source.
 */
function gateSources(
   compiled: RunPlan,
   include: Set<string> | null,
   /** Upstreams of `include` pulled in (upstreamClosure): never thrown for. */
   pulledIn: ReadonlySet<string> = new Set(),
): {
   sources: ClearedSource[];
   refused: Record<string, RefusedSource>;
   refusals: MaterializationEligibilityError[];
   cleared: Map<string, EligibilityTier>;
} {
   const sources: ClearedSource[] = [];
   const refused: Record<string, RefusedSource> = {};
   const refusals: MaterializationEligibilityError[] = [];
   const cleared = new Map<string, EligibilityTier>();
   // A compiled package's plan carries its folds; a hand-made one is decided
   // here, over every source.
   const tableFolds =
      compiled.tableFolds ??
      foldDistinctTableNames(compiled, storedColumnNames);
   // Two definitions writing one table (sharedTables): neither is built,
   // whether or not the other is rebuilt this run or carried.
   // One set of addresses for every check below, so a key a plan with no
   // recorded addresses shares across connections is withheld here too.
   const addresses =
      compiled.addresses ?? planAddresses({ ...compiled, tableFolds });
   const shared = sharedTables({ ...compiled, tableFolds, addresses });
   for (const build of compiled.builds) {
      for (const { sourceID, source: persistSource } of sourcesInBuildOrder(
         build,
         compiled.tables,
      )) {
         const pulled = pulledIn.has(persistSource.sourceID);
         if (!pulled) {
            if (include && !include.has(persistSource.name)) continue;
         }

         const destination = resolveStorageDestination(persistSource);
         const isRollup = !!compiled.tables[persistSource.sourceID]?.rollup;
         let sourceEntityId: string;
         // Gate BEFORE addressing it: an unbound parameter or a given
         // makes its getSQL() throw opaquely.
         //
         // A refused source is SKIPPED and recorded, not thrown for, so one
         // ineligible source does not stop the rest of the package refreshing.
         // The run throws only when nothing else is left to build, or when
         // `sourceNames` asked for exactly this source.
         // A database `#@ persist` is just as frozen as a storage build, so
         // an authorize-gated source materialized there would be served to
         // every caller.
         try {
            assertPlacementNamed(persistSource);
            assertNoUnboundParameter(persistSource);
            assertTierEligible(
               persistSource,
               !!destination,
               tierGateInputs(compiled),
            );
            // Two sources an author's name= puts on one table: refused
            // alone, never built, so neither overwrites the other (a
            // package that declares one does not load, so this guards a
            // plan derived some other way).
            const sharing = shared.get(persistSource.sourceID);
            if (sharing !== undefined) {
               throw new MaterializationEligibilityError({
                  reason: "table_name_collision",
                  message: sharing,
               });
            }
            sourceEntityId = keyedAddressOf(persistSource, () =>
               plannedAddressOf(
                  { ...compiled, tableFolds, addresses },
                  sourceID,
                  persistSource,
               ),
            );
         } catch (err) {
            if (!(err instanceof MaterializationEligibilityError)) throw err;
            if (include && !pulled) throw err;
            if (!refused[persistSource.sourceID]) {
               refused[persistSource.sourceID] = refusalRecord(
                  persistSource,
                  err,
                  instructionTier({ destination }),
                  compiled.tables[persistSource.sourceID]?.modelPath,
                  compiled.tables[persistSource.sourceID]?.kind,
               );
               // A refused rollup never fails the run: the author asked for
               // nothing they can see.
               if (!isRollup) refusals.push(err);
               // Info, not warn: a refusal is a property of the model, the
               // same on every run, and its package warning already says so.
               logger.info(
                  "Skipping a persist source the eligibility gate refuses",
                  {
                     sourceName: persistSource.name,
                     reason: err.reason,
                  },
               );
            }
            continue;
         }
         cleared.set(persistSource.sourceID, instructionTier({ destination }));
         sources.push({ persistSource, sourceEntityId, destination });
      }
   }
   return { sources, refused, refusals, cleared };
}

/**
 * `address()`, the content address of `source`, or, for a source Malloy could
 * not key (`isUnkeyable`), a refusal of it alone: one source that cannot be
 * keyed never fails the whole self-instructed run, whatever shape made it
 * so. Named `bound_invocation_unkeyable` for an extension of a bound
 * invocation (`unkeyableInChain`), else `address_unresolved`. Any other failure is
 * rethrown.
 */
function keyedAddressOf(source: PersistSource, address: () => string): string {
   try {
      return address();
   } catch (err) {
      throw unkeyableRefusal(source, err) ?? unaddressedRefusal(err) ?? err;
   }
}

/** The codes of a source the plan gave no address ({@link unaddressedRefusal}). */
const UNADDRESSED_CODES = new Set([
   "address_shared_across_connections",
   "upstream_address_shared_across_connections",
   "connection_unresolved",
]);

/**
 * A source the plan gave no address, because a source on another connection
 * shares it or its connection did not resolve, refused alone: not built, it
 * answers live, and the package's other sources are built.
 */
function unaddressedRefusal(
   err: unknown,
): MaterializationEligibilityError | undefined {
   const code = (err as { code?: unknown } | undefined)?.code;
   if (typeof code !== "string" || !UNADDRESSED_CODES.has(code)) {
      return undefined;
   }
   return new MaterializationEligibilityError({
      reason: "address_unresolved",
      message: `${errMessage(err)}. The package's other sources are built.`,
   });
}

/**
 * The package-relative path of the model that declares `persistSource`, read
 * from the file its sourceID names (a generated companion's being its
 * author's file), so it never depends on which model imported the source.
 * Without `packagePath`, or for a sourceID that names no file in the package:
 * the path the plan recorded, else the file's base name.
 */
function modelPathOf(
   compiled: RunPlan,
   persistSource: PersistSource,
   packagePath: string | undefined,
): string {
   const url = splitSourceID(persistSource.sourceID)?.url ?? "";
   if (packagePath && url.startsWith("file:")) {
      try {
         const file = authorModelPath(fileURLToPath(url));
         const relative = path.relative(packagePath, file);
         if (
            relative &&
            !relative.startsWith("..") &&
            !path.isAbsolute(relative)
         ) {
            return relative.split(path.sep).join("/");
         }
      } catch {
         // Not a file URL Node reads: the recorded path below.
      }
   }
   const known = compiled.tables[persistSource.sourceID]?.modelPath;
   if (known) return known;
   return url.slice(url.lastIndexOf("/") + 1);
}

/** The source a table's readable name reads (see sourceLabel). */
function labelOf(compiled: RunPlan, persistSource: PersistSource): string {
   const rollup = compiled.tables[persistSource.sourceID]?.rollup;
   return sourceLabel(
      persistSource.name,
      rollup?.baseSourceName && rollup.grainDimensions ? rollup : undefined,
      { persistedQuery: isPersistedQuerySourceID(persistSource.sourceID) },
   );
}

/**
 * Per content address, the source its table is named after: the smallest
 * model path, then source, among the sources that share it, so the name does
 * not depend on build order. The control plane names a shared table the same
 * way.
 */
function namingSources(
   compiled: RunPlan,
   sources: ClearedSource[],
   packagePath: string | undefined,
): Map<string, PersistSource> {
   const chosen = new Map<
      string,
      { source: PersistSource; modelPath: string; label: string }
   >();
   for (const { persistSource, sourceEntityId } of sources) {
      const candidate = {
         source: persistSource,
         modelPath: modelPathOf(compiled, persistSource, packagePath),
         label: labelOf(compiled, persistSource),
      };
      const current = chosen.get(sourceEntityId);
      if (!current || namesBefore(candidate, current)) {
         chosen.set(sourceEntityId, candidate);
      }
   }
   return new Map([...chosen].map(([address, c]) => [address, c.source]));
}

/**
 * The table an auto-run writes for `persistSource`. A `name=` the author chose
 * is written as it stands in an unversioned or `scope: package` package.
 * Every other name is Publisher's readable one (domain/table_name.ts), named
 * after `namer` (see namingSources) and placed in the container the name the
 * build source carries gives, if any: a rollup's namespace, or a `name=`'s
 * schema or dataset under `scope: version`, where the `name=`'s last segment
 * also takes the place of `<pkg>__<file>__<source>` before the tail.
 */
function selfTableName(
   compiled: RunPlan,
   persistSource: PersistSource,
   namer: PersistSource,
   destination: string | undefined,
   naming: SelfTableNaming | undefined,
): string {
   const written = selfAssignTableName(persistSource);
   if (!naming) return written;
   if (
      naming.ownedVersion === undefined &&
      hasAuthorTableName(compiled, persistSource)
   ) {
      return written;
   }
   const dot = written.lastIndexOf(".");
   const prefixed = hasAuthorTableName(compiled, persistSource);
   // A rollup's `name=` leaf, which its build source does not carry.
   const rollupPrefix = compiled.tables[persistSource.sourceID]?.rollup?.prefix;
   return readableTableName({
      identity: {
         environmentName: naming.environmentName,
         packageName: naming.packageName,
         modelPath: modelPathOf(compiled, namer, naming.packagePath),
         sourceName: namer.name,
         ...(naming.ownedVersion !== undefined
            ? { version: naming.ownedVersion }
            : {}),
      },
      label: labelOf(compiled, namer),
      ...(dot > 0 ? { container: written.slice(0, dot) } : {}),
      ...(prefixed
         ? { prefix: written.slice(dot + 1) }
         : rollupPrefix !== undefined
           ? { prefix: rollupPrefix }
           : {}),
      dialect: persistSource.dialectName,
      inDestination: !!destination,
   });
}

/** A readable name's tail: `__p` and 8 hex. */
const READABLE_TAIL = /__p[0-9a-f]{8}$/;

/**
 * How a persisted query's readable name ended before its label dropped the
 * build source's `__query` (`<query>__query`, sanitized to `<query>_query`).
 */
const LEGACY_QUERY_LABEL_END = "_query";

/**
 * Whether a table an earlier run of this package built for the same source,
 * in the same destination, at `recorded`, keeps that name rather than taking
 * `fresh`: when `recorded` is a readable name this scheme gave it (all
 * sanitized, ending `__p<8 hex>`, under this run's version, if any), in the
 * same container. A `name=` under `scope: version` sets the name's prefix, so
 * its table keeps its name only while that prefix is the same, and removing
 * the `name=` changes it.
 */
function keepsReadableName(
   recorded: string,
   fresh: string,
   naming: SelfTableNaming,
   compiled: RunPlan,
   persistSource: PersistSource,
): boolean {
   if (recorded === fresh) return true;
   const split = (name: string) => {
      const dot = name.lastIndexOf(".");
      return { container: name.slice(0, dot + 1), leaf: name.slice(dot + 1) };
   };
   const was = split(recorded);
   const now = split(fresh);
   if (was.container !== now.container) return false;
   if (!/^[a-z0-9_]+$/.test(was.leaf) || !READABLE_TAIL.test(was.leaf)) {
      return false;
   }
   const head = (leaf: string) => leaf.replace(READABLE_TAIL, "");
   // A persisted query's table named before its label dropped the build
   // source's `__query` (`…__q_query__p…`): renamed, and rebuilt, once.
   if (
      isPersistedQuerySourceID(persistSource.sourceID) &&
      head(was.leaf).endsWith(LEGACY_QUERY_LABEL_END) &&
      !head(now.leaf).endsWith(LEGACY_QUERY_LABEL_END)
   ) {
      return false;
   }
   // A `name=` that sets the prefix (under `scope: version`, or a rollup's
   // in any package) keeps the table's name only while the prefix is the
   // same; a readable name's own prefix (with `__`) stands for none.
   const rollup = compiled.tables[persistSource.sourceID]?.rollup;
   const prefixed =
      rollup?.prefix !== undefined ||
      (!rollup && hasAuthorTableName(compiled, persistSource));
   if (rollup && naming.ownedVersion === undefined) {
      return prefixed
         ? head(was.leaf) === head(now.leaf)
         : head(was.leaf).includes("__");
   }
   if (naming.ownedVersion !== undefined) {
      const version = `__${readableVersion(naming.ownedVersion)}`;
      if (!head(was.leaf).endsWith(version)) return false;
      if (prefixed) return head(was.leaf) === head(now.leaf);
      // A recorded name with no `__` before its version was a `name=`
      // prefix: the `name=` is gone, so the prefix changed.
      if (!head(was.leaf).slice(0, -version.length).includes("__")) {
         return false;
      }
   }
   return true;
}

/**
 * The name Publisher gave `persistSource`'s table before readable names: the
 * name as written with the package's suffix (`__p<8 hex>` of the environment
 * and package), or under `scope: version` the version's, on every name. A
 * `name=` the author chose outside `scope: version` had none, and is
 * undefined here. Re-derived from this package's own identity, so a match
 * proves the table was this package's default-named one.
 */
function previousTableName(
   compiled: RunPlan,
   persistSource: PersistSource,
   naming: SelfTableNaming,
): string | undefined {
   const written = selfAssignTableName(persistSource);
   if (naming.ownedVersion !== undefined) {
      return versionedTableName(
         written,
         versionTableSuffix({
            environmentName: naming.environmentName,
            packageName: naming.packageName,
            version: naming.ownedVersion,
         }),
      );
   }
   if (hasAuthorTableName(compiled, persistSource)) return undefined;
   return versionedTableName(
      written,
      packageTableSuffix({
         environmentName: naming.environmentName,
         packageName: naming.packageName,
      }),
   );
}

/**
 * The refusal of a source whose readable table name another source's table
 * already takes in this run (`table_name_collision`): it is not built, and is
 * answered live, so two sources never write one table.
 */
function tableNameCollision(
   compiled: RunPlan,
   persistSource: PersistSource,
   tableName: string,
   destination: string | undefined,
): RefusedSource {
   logger.warn(
      "Not building a persist source: its table name is another source's",
      { sourceName: persistSource.name, physicalTableName: tableName },
   );
   recordEligibilityRefused("table_name_collision");
   return refusalRecord(
      persistSource,
      new MaterializationEligibilityError({
         message:
            `'${persistSource.name}' is not built: its table name ` +
            `'${tableName}' is another source's table in this run, so it is ` +
            `answered live.`,
         reason: "table_name_collision",
      }),
      instructionTier({ destination }),
      compiled.tables[persistSource.sourceID]?.modelPath,
      compiled.tables[persistSource.sourceID]?.kind,
   );
}

/**
 * Each address's fresh name (selfTableName), and whether a name is one
 * another address takes fresh: a table keeps a recorded name only while no
 * other address takes it fresh, so a source renamed beside a new source of
 * its old name never locks the new one out of its table.
 */
function freshTableNames(
   compiled: RunPlan,
   sources: ClearedSource[],
   namers: Map<string, PersistSource>,
   naming: SelfTableNaming | undefined,
): {
   freshNames: Map<string, string>;
   takenByAnother: (
      persistSource: PersistSource,
      destination: string | undefined,
      name: string,
      sourceEntityId: string,
   ) => boolean;
} {
   const freshNames = new Map<string, string>();
   const takenFresh = new Map<string, Set<string>>();
   for (const { persistSource, sourceEntityId, destination } of sources) {
      if (freshNames.has(sourceEntityId)) continue;
      const fresh = selfTableName(
         compiled,
         persistSource,
         namers.get(sourceEntityId) ?? persistSource,
         destination,
         naming,
      );
      freshNames.set(sourceEntityId, fresh);
      const key = placedLeafKey(
         entryTable({
            connectionName: persistSource.connectionName,
            storageDestinationName: destination,
            physicalTableName: fresh,
         }),
      );
      takenFresh.set(
         key,
         (takenFresh.get(key) ?? new Set()).add(sourceEntityId),
      );
   }
   return {
      freshNames,
      takenByAnother: (persistSource, destination, name, sourceEntityId) =>
         [
            ...(takenFresh.get(
               placedLeafKey(
                  entryTable({
                     connectionName: persistSource.connectionName,
                     storageDestinationName: destination,
                     physicalTableName: name,
                  }),
               ),
            ) ?? []),
         ].some((address) => address !== sourceEntityId),
   };
}

/**
 * The table name an auto-run gives one source, and what decided it: whether
 * the author chose it (`name=`), the source's prior entry and whether it is in
 * the same destination, and the name Publisher gave it before readable names
 * when the run moves it off that name.
 */
function tableNameDecision(
   compiled: RunPlan,
   persistSource: PersistSource,
   sourceEntityId: string,
   destination: string | undefined,
   priorEntries: Record<string, ManifestEntry>,
   fresh: string,
   takenByAnother: ReturnType<typeof freshTableNames>["takenByAnother"],
   naming: SelfTableNaming | undefined,
): {
   named: boolean;
   prior: ManifestEntry | undefined;
   sameDestination: boolean;
   previous: string | undefined;
   renaming: boolean;
   tableName: string;
} {
   // Orchestrated builds use the host-supplied `physicalTableName`. A
   // storage build replaces its table atomically (`CREATE OR REPLACE` in
   // ONE transaction), and a database one swaps it in, so a rebuild
   // never empties the table it serves and no generation is needed.
   const named =
      !!naming &&
      naming.ownedVersion === undefined &&
      hasAuthorTableName(compiled, persistSource);
   const prior = priorEntries[sourceEntityId];
   const sameDestination =
      !!prior?.physicalTableName &&
      (prior.storageDestinationName ?? undefined) === destination;
   // The table an earlier run built under the name Publisher gave it
   // before readable names (see previousTableName).
   const previous =
      naming && sameDestination && !named
         ? previousTableName(compiled, persistSource, naming)
         : undefined;
   const renaming =
      previous !== undefined &&
      prior!.physicalTableName === previous &&
      previous !== fresh;
   // Sticky: a table an earlier run built under a readable name keeps it,
   // so a moved or renamed file, or a source that comes to share the
   // address, does not rebuild it under another (see keepsReadableName).
   const tableName =
      naming &&
      !named &&
      sameDestination &&
      !renaming &&
      keepsReadableName(
         prior!.physicalTableName,
         fresh,
         naming,
         compiled,
         persistSource,
      ) &&
      !takenByAnother(
         persistSource,
         destination,
         prior!.physicalTableName,
         sourceEntityId,
      )
         ? prior!.physicalTableName
         : fresh;
   return {
      named,
      prior,
      sameDestination,
      previous,
      renaming,
      tableName,
   };
}

/**
 * The table an earlier run built for this source that the table this run
 * builds (`built`, in `destination`) replaces, as a {@link RenamedTable}, or
 * undefined when there is none or it may be the same table. The earlier
 * table must be on the source's connection: a connection change is a new
 * content address, and out of scope.
 */
function supersededTable(
   prior: ManifestEntry | undefined,
   persistSource: PersistSource,
   sourceEntityId: string,
   destination: string | undefined,
   built: string,
): RenamedTable | undefined {
   if (!prior?.physicalTableName) return undefined;
   if (prior.connectionName !== persistSource.connectionName) return undefined;
   // The bare name a run built before package-owned names (the source's
   // own name, unsuffixed), which another package on the same schema may
   // have written since: not provably this package's, nor an author's
   // name=, so neither reclaimed nor listed.
   if (
      !hasReservedTableSuffix(prior.physicalTableName) &&
      mayBeSameTable(
         tableNameParts(prior.physicalTableName).leaf,
         persistSource.name,
      )
   ) {
      return undefined;
   }
   const before = prior.storageDestinationName ?? undefined;
   const moved = before !== destination;
   if (!moved && mayBeSameTable(prior.physicalTableName, built)) {
      return undefined;
   }
   return {
      sourceEntityId,
      sourceName: persistSource.name,
      previousName: prior.physicalTableName,
      physicalTableName: built,
      connectionName: persistSource.connectionName,
      ...(destination ? { storageDestinationName: destination } : {}),
      ...(moved
         ? {
              previousPlace: before ? { storageDestinationName: before } : {},
           }
         : {}),
   };
}

/**
 * `renamed` less any old table this run writes or carries in the same place
 * under a name that may be the same table: it is another source's now, or
 * this source's own again, and never offered for a drop.
 */
function notWrittenThisRun(
   renamed: RenamedTable[],
   instructions: BuildInstruction[],
   carried: Record<string, ManifestEntry>,
   sources: ClearedSource[],
): RenamedTable[] {
   const connectionOf = new Map(
      sources.map((s) => [s.sourceEntityId, s.persistSource.connectionName]),
   );
   const written = [
      ...instructions.map((i) => ({
         connectionName: connectionOf.get(i.sourceEntityId),
         storageDestinationName: i.destination,
         physicalTableName: i.physicalTableName,
      })),
      ...Object.values(carried).map((e) => ({
         connectionName: e.connectionName,
         storageDestinationName: e.storageDestinationName ?? undefined,
         physicalTableName: e.physicalTableName,
      })),
   ];
   return renamed.filter((t) => {
      const where = previousDestinationOf(t);
      return !written.some(
         (w) =>
            w.connectionName === t.connectionName &&
            (w.storageDestinationName ?? undefined) === where &&
            mayBeSameTable(w.physicalTableName, t.previousName),
      );
   });
}

/** The storage destination a {@link RenamedTable}'s earlier table is in, if any. */
export function previousDestinationOf(
   t: Pick<RenamedTable, "storageDestinationName" | "previousPlace">,
): string | undefined {
   return t.previousPlace
      ? t.previousPlace.storageDestinationName
      : t.storageDestinationName;
}

/**
 * Whether a run rebuilds a table even when it is unchanged: under
 * `forceRefresh` (a scheduled fire, `forceRefresh`), and always for a table
 * stored as of its build (its build reads the current time), since unchanged
 * SQL does not mean unchanged rows.
 */
function rebuildsEveryRun(
   compiled: RunPlan,
   options: { forceRefresh?: boolean },
   sourceID: string,
): boolean {
   return (
      options.forceRefresh === true ||
      Object.hasOwn(compiled.asOfBuild ?? {}, sourceID)
   );
}

/** What {@link deriveSelfInstructions} decides for an auto-run. */
interface SelfInstructions {
   instructions: BuildInstruction[];
   carried: Record<string, ManifestEntry>;
   refused: Record<string, RefusedSource>;
   cleared: Map<string, EligibilityTier>;
   /**
    * Carried tables at a `name=` the author chose, by content address, with
    * the instruction that rebuilds each: carried only while the table is
    * still marked as this package's (see uncarryUnownedTables).
    */
   recheck: Record<string, BuildInstruction>;
   /**
    * Carried tables in the package's own `duckdb` sandbox, by content
    * address, with the instruction that rebuilds each: the sandbox is in
    * memory, so a restart empties it while the run record survives. Carried
    * only while the table still exists (see uncarryLostTables).
    */
   confirmExists: Record<string, BuildInstruction>;
   /** Tables this run builds under a new name in place of an earlier run's. */
   renamed: RenamedTable[];
   /**
    * Pair tables this run rebuilds because their contract records a leaf key
    * check that could not run (`unverified`), by content address: a check
    * the rebuild still cannot run is recorded `rebuiltToVerify`, and that
    * table is not rebuilt for it again ({@link awaitsVerifyingRebuild}).
    */
   rebuiltToVerify: Set<string>;
   /**
    * Incremental tables a delta would advance in place rather than reseed,
    * by content address, with their prior entries: the run keeps their rows,
    * as it keeps a carried table's (see deriveHoldingCarried).
    */
   advanced: Record<string, ManifestEntry>;
}

/**
 * Whether a prior table must be rebuilt in full: one with no servable
 * contract (built before contracts were recorded, or one listing no column), or one a bind found incompatible
 * with its contract, is never served from, so it is never carried, and an
 * incremental one is reseeded rather than advanced by a delta. So is a pair
 * table whose contract records no check of a leaf key the model declares
 * now (`materialize`'s leaf keys): a reload that moves the leaf's primary key leaves its
 * address alone, and nothing reads or builds over it until a build checks
 * the new key. So is one whose check the build could not run (recorded
 * `unverified`), once ({@link awaitsVerifyingRebuild}): the check runs again
 * right after the rebuild writes the table, over the rows it was built
 * from, never over a table built from rows since changed.
 */
function rebuiltInFull(
   prior: ManifestEntry | undefined,
   sourceEntityId: string,
   options: { incompatible?: ReadonlySet<string> },
   materialize: MaterializePlan | undefined,
): boolean {
   if (prior === undefined) return false;
   const contract = servableContract(prior.contract);
   const leafKeys = materialize ? pairLeafContractKeys(materialize) : [];
   return (
      contract === undefined ||
      options.incompatible?.has(sourceEntityId) === true ||
      leafKeys.some((k) => contract.keys?.[k] === undefined) ||
      awaitsVerifyingRebuild(prior, materialize)
   );
}

/**
 * Whether a pair table's contract records a check of a leaf key the model
 * declares that its build could not run (`unverified`), and the table was
 * not itself rebuilt to run it (`rebuiltToVerify`). Such a table is rebuilt
 * in full, once per table: a check is taken over the rows the table was
 * built from, so one run later over the leaf's current rows could pass a
 * table built while the leaf held a key twice. A rebuild whose check still
 * cannot run records it `rebuiltToVerify`, and that table stays carried,
 * the views over it refused, until it is rebuilt for another reason.
 */
function awaitsVerifyingRebuild(
   prior: ManifestEntry | undefined,
   materialize: MaterializePlan | undefined,
): boolean {
   if (prior === undefined || materialize === undefined) return false;
   const keys = servableContract(prior.contract)?.keys;
   return pairLeafContractKeys(materialize).some(
      (k) => keys?.[k]?.unverified === true && keys[k].rebuiltToVerify !== true,
   );
}

/**
 * How {@link deriveSelfInstructions} decides what to carry.
 *
 * Rebuild every source (a scheduled fire, `forceRefresh`): nothing is
 * carried. `priorEntries` still decide each table's name. `pastWindow`
 * names a prior table past its declared freshness window, which is
 * rebuilt rather than carried (freshness_stamp.ts); absent, none is.
 */
interface SelfInstructionOptions {
   forceRefresh?: boolean;
   pastWindow?: (sourceEntityId: string, prior: ManifestEntry) => boolean;
   /**
    * What a rebuilt table with a declared window reads: a carried table
    * it reads (through the plan's edges, transitively) whose age is
    * unknown or past that window is rebuilt too (see
    * {@link rebuildStaleUpstreams}).
    */
   upstreams?: StaleUpstreamRule;
   /**
    * The tables a bind left out as incompatible with their contracts, by
    * address: never carried, rebuilt in full (an incremental one
    * reseeds).
    */
   incompatible?: ReadonlySet<string>;
   /**
    * Each incremental source's newest entry from any committed run, by
    * address (materialization_scope.ts, `newestIncrementalEntries`): the
    * table a delta advances when `priorEntries` has no entry for it (a run
    * of other named sources left it out). It decides only whether that
    * table is advanced or reseeded, and is held to its contract like any
    * prior; never its name.
    */
   incrementalPriors?: Readonly<Record<string, ManifestEntry>>;
}

/**
 * The entry recorded for the table a delta would advance in place: the
 * source's prior, else its newest incremental entry from an earlier run
 * (`incrementalPriors`: a run of other named sources records none for it,
 * and the ledger still advances it), when it names the table this run
 * writes (`logicalName`, in `destination`). Undefined when the source takes
 * no delta, or the run writes another table, which a delta cannot advance.
 */
function advancedTableEntry(
   deltaEligible: boolean,
   prior: ManifestEntry | undefined,
   table: {
      sourceEntityId: string;
      logicalName: string;
      destination: string | undefined;
      options: SelfInstructionOptions;
   },
): ManifestEntry | undefined {
   if (!deltaEligible) return undefined;
   const { sourceEntityId, logicalName, destination } = table;
   const entry = prior ?? table.options.incrementalPriors?.[sourceEntityId];
   return entry?.physicalTableName === logicalName &&
      (entry.storageDestinationName ?? undefined) === destination
      ? entry
      : undefined;
}

/**
 * Whether the delta path takes `persistSource`'s table: the SAME predicate
 * the build's dispatch uses, so the two never disagree about which sources
 * are incremental. A declaration the delta path cannot act on (unsupported
 * dialect, unusable watermark) keeps skip-if-unchanged rather than
 * rebuilding fully every run.
 */
function deltaPathTakes(
   ...args: Parameters<typeof sourceIncrementalRefresh>
): boolean {
   return sourceIncrementalRefresh(...args) !== undefined;
}

/** The instruction that builds one source's table in an auto-run. */
function selfInstruction(
   sourceEntityId: string,
   physicalTableName: string,
   destination: string | undefined,
   reseed: boolean,
): BuildInstruction {
   return {
      sourceEntityId,
      materializedTableId: `local-${sourceEntityId.substring(0, STAGING_ID_LEN)}`,
      physicalTableName,
      realization: "COPY",
      ...(destination ? { destination } : {}),
      ...(reseed ? { reseed: true } : {}),
   };
}

/**
 * Derive auto-run's own build instructions. Each persist source (respecting
 * `sourceNames`) gets a self-assigned physical name and COPY realization,
 * unless its sourceEntityId is unchanged since `priorEntries`, in which case
 * it is carried forward.
 *
 * An INCREMENTAL source is exempt from carry-forward: unchanged SQL says
 * nothing about whether its DATA moved, so carrying it would never reach its
 * delta. The ledger decides instead, and "nothing new" is a cheap skip. So is
 * a table past its declared freshness window (`pastWindow`): carried, it
 * would stay past it until a host or a forced run rebuilt it.
 *
 * A source the eligibility gate refuses is returned in `refused`. It throws
 * instead when `sourceNames` targets it, or when every authored source the
 * run targets was refused. A refused rollup never causes the throw.
 *
 * `cleared` names the tier each source passed the gate for, so the build loop
 * consults that verdict rather than walking the source again.
 *
 * A source whose readable name is another address's (two sources of one
 * model that share a name, or a hash collision) is not built, and serves
 * live: two sources never write one table. It is returned in `refused`,
 * `table_name_collision`. A recorded name another address takes fresh is
 * never kept (see takenByAnother), so a sticky name does not cause one.
 */
export function deriveSelfInstructions(
   compiled: RunPlan,
   sourceNames: string[] | undefined,
   priorEntries: Record<string, ManifestEntry>,
   incremental?: IncrementalRunContext,
   naming?: SelfTableNaming,
   options: SelfInstructionOptions = {},
): SelfInstructions {
   const include = sourceNames ? new Set(sourceNames) : null;
   const pulledIn = upstreamClosure(compiled, include);
   const instructions: BuildInstruction[] = [];
   const carried: Record<string, ManifestEntry> = {};
   const recheck: Record<string, BuildInstruction> = {};
   const confirmExists: Record<string, BuildInstruction> = {};
   const renamed: RenamedTable[] = [];
   const advanced: Record<string, ManifestEntry> = {};
   const rebuiltToVerify = new Set<string>();
   const { sources, refused, refusals, cleared } = gateSources(
      compiled,
      include,
      pulledIn,
   );
   const namers = namingSources(compiled, sources, naming?.packagePath);
   const { freshNames, takenByAnother } = freshTableNames(
      compiled,
      sources,
      namers,
      naming,
   );
   const seen = new Set<string>();
   // The instruction that would rebuild each carried table.
   const carriedInstructions = new Map<string, BuildInstruction>();
   // Readable names this run writes, by where they live, and whose.
   const derived = new Map<string, string>();

   for (const { persistSource, sourceEntityId, destination } of sources) {
      if (seen.has(sourceEntityId)) continue;
      seen.add(sourceEntityId);

      const { named, prior, sameDestination, previous, renaming, tableName } =
         tableNameDecision(
            compiled,
            persistSource,
            sourceEntityId,
            destination,
            priorEntries,
            freshNames.get(sourceEntityId)!,
            takenByAnother,
            naming,
         );
      if (
         naming &&
         !named &&
         !claimDerivedName(derived, sourceEntityId, {
            connectionName: persistSource.connectionName,
            storageDestinationName: destination,
            physicalTableName: tableName,
         })
      ) {
         refused[persistSource.sourceID] = tableNameCollision(
            compiled,
            persistSource,
            tableName,
            destination,
         );
         cleared.delete(persistSource.sourceID);
         continue;
      }

      const deltaEligible = deltaPathTakes(incremental, persistSource, {
         physicalTableName: tableName,
         storageDestinationName: destination,
         sourceEntityId,
      });

      // An incremental source keeps a table named before readable names
      // until it is reseeded: its ledger is keyed by the table's name, so
      // moving it would re-seed it in full, the costliest build there is.
      // Any other source is rebuilt under its readable name, and the old
      // table reclaimed once the run commits and is served.
      const logicalName =
         renaming && deltaEligible && !incremental?.forceRefresh
            ? previous!
            : tableName;
      // The table a delta advances, held like any prior wherever its entry
      // was recorded.
      const inPlace = advancedTableEntry(deltaEligible, prior, {
         sourceEntityId,
         logicalName,
         destination,
         options,
      });
      const materialize = compiled.tables[persistSource.sourceID]?.materialize;
      const mustRebuild = rebuiltInFull(
         prior ?? inPlace,
         sourceEntityId,
         options,
         materialize,
      );
      const instruction = selfInstruction(
         sourceEntityId,
         logicalName,
         destination,
         mustRebuild && deltaEligible,
      );
      // A source whose `storage=` or name changed is rebuilt, the old table
      // reclaimed once the run commits (supersededTable).
      if (
         carries({
            compiled,
            persistSource,
            prior,
            logicalName,
            destination,
            sourceEntityId,
            sameDestination,
            mustRebuild,
            deltaEligible,
            // A pulled-in upstream: only what was named is forced.
            options: pulledIn.has(persistSource.sourceID)
               ? { ...options, forceRefresh: false }
               : options,
         })
      ) {
         carried[sourceEntityId] = underHolder(prior!, persistSource, compiled);
         carriedInstructions.set(sourceEntityId, instruction);
         // A table at the author's `name=` may have been written by
         // another package since (or before the mark existed).
         if (named && prior!.physicalTableName === logicalName) {
            recheck[sourceEntityId] = instruction;
         }
         // The package's in-memory sandbox loses every table on a restart.
         if (
            !destination &&
            prior!.connectionName === PACKAGE_SANDBOX_CONNECTION
         ) {
            confirmExists[sourceEntityId] = instruction;
         }
         continue;
      }

      // The table this one replaces, decided once the run commits
      // (Reclaimer.reclaimRenamedTables).
      const superseded =
         naming &&
         supersededTable(
            prior,
            persistSource,
            sourceEntityId,
            destination,
            logicalName,
         );
      if (superseded) renamed.push(superseded);
      // A delta appends to the table it holds, so the run keeps its rows.
      // A forced run too: only `reseed` rebuilds an incremental source.
      if (inPlace !== undefined && !mustRebuild && !incremental?.forceRefresh) {
         advanced[sourceEntityId] = inPlace;
      }
      if (awaitsVerifyingRebuild(prior ?? inPlace, materialize)) {
         rebuiltToVerify.add(sourceEntityId);
      }
      instructions.push(instruction);
   }

   if (options.upstreams) {
      rebuildStaleUpstreams(
         instructions,
         carried,
         carriedInstructions,
         recheck,
         options.upstreams,
      );
   }

   rebuildReaders(instructions, carried, carriedInstructions, recheck);

   if (
      refusals.length > 0 &&
      instructions.length === 0 &&
      Object.keys(carried).length === 0
   ) {
      throw allSourcesRefusedError(refusals);
   }

   return {
      instructions,
      carried,
      refused,
      cleared,
      recheck,
      confirmExists,
      renamed: notWrittenThisRun(renamed, instructions, carried, sources),
      advanced,
      rebuiltToVerify,
   };
}

/**
 * A carried entry, recorded under `holder` (the source this run would build
 * the address for) when the source the entry names has left the plan.
 *
 * A content address does not include its source's name, so an entry can hold
 * a current source's table under a name the plan no longer has: a `storage=`
 * `#@ persist` source renamed with its SQL unchanged, one of two sources that
 * share an address deleted, or an extension that only inherited `#@ persist`
 * (planned at its base's address before 0.18.7). The bind reads an entry only
 * under the name it records, so without this the source answers live until
 * the table is rebuilt. Only the name moves: the table, its physical name and
 * every other field are kept, so nothing is rebuilt or reclaimed.
 *
 * The holder is the first source at the address in the plan's build order,
 * the one a rebuild of the address would record (a later one is a duplicate
 * the build skips); the bind then serves every source at the address under
 * it, as it serves a table that source built.
 *
 * Re-stamped only where nothing but the name can differ:
 * - a `storage=` entry: a database entry is bound by its address, whatever
 *   it names, so it is left as it is;
 * - a `#@ persist` entry (`origin` absent or `persist`) for a `#@ persist`
 *   holder: a `#(materialize)`, view, query or rollup table is left as it is;
 * - on the holder's connection (its destination and physical name are equal
 *   already, or the entry would not be carried);
 * - with no incremental state (`refresh`, `ledger`), which is the source's;
 * - naming no source the plan holds, refused ones included: an entry naming
 *   one is that source's, and the bind decides it.
 * Eligibility, gates and freshness are not the entry's: the bind and the
 * freshness stamp judge them from the current plan, as for a table the holder
 * built.
 */
export function underHolder(
   prior: ManifestEntry,
   holder: PersistSource,
   compiled: RunPlan,
): ManifestEntry {
   const table = compiled.tables[holder.sourceID];
   // Every name the plan holds a table for, refused sources included.
   const plannedNames = new Set(
      Object.values(compiled.tables).map((t) => t.source.name),
   );
   const restamp =
      prior.sourceName !== undefined &&
      prior.sourceName !== holder.name &&
      !plannedNames.has(prior.sourceName) &&
      !!prior.storageDestinationName &&
      (prior.origin === undefined || prior.origin === "persist") &&
      table?.kind === "persist" &&
      // Defence in depth: `TablePlan` gives a `persist` table no `rollup`,
      // so the kind check above already excludes one.
      !table.rollup &&
      prior.connectionName === holder.connectionName &&
      prior.refresh === undefined &&
      // Defence in depth for an entry Publisher wrote, whose `refresh` is
      // present whenever its `ledger` is; not for one a host wrote.
      prior.ledger === undefined;
   return restamp ? { ...prior, sourceName: holder.name } : prior;
}

/**
 * Claim a readable name this run derived, where it lives, for one table
 * (`derived`, by placed leaf key): false when another table this run writes
 * already holds it.
 */
function claimDerivedName(
   derived: Map<string, string>,
   sourceEntityId: string,
   table: Parameters<typeof entryTable>[0],
): boolean {
   const key = placedLeafKey(entryTable(table));
   const holder = derived.get(key);
   if (holder !== undefined && holder !== sourceEntityId) return false;
   derived.set(key, sourceEntityId);
   return true;
}

/**
 * The sourceIDs of every persisted upstream a named source reads, through
 * the plan's edges, transitively, that is not itself named: a run of named
 * sources carries each of them it can and rebuilds the rest (a table missing,
 * at another tier or destination, past its window, with no contract, or one
 * a bind found incompatible), since a downstream is built over its
 * upstreams' tables or not at all. Empty for a run of every source.
 */
function upstreamClosure(
   compiled: RunPlan,
   include: ReadonlySet<string> | null,
): Set<string> {
   const out = new Set<string>();
   if (!include) return out;
   const reads = edgesBySourceID(compiled.builds);
   const queue = Object.entries(compiled.tables)
      .filter(([, t]) => include.has(t.source.name))
      .map(([id]) => id);
   while (queue.length > 0) {
      for (const upstream of reads.get(queue.pop()!) ?? []) {
         const name = compiled.tables[upstream]?.source.name;
         if (name === undefined || include.has(name) || out.has(upstream)) {
            continue;
         }
         out.add(upstream);
         queue.push(upstream);
      }
   }
   return out;
}

/** What {@link rebuildStaleUpstreams} reads. */
interface StaleUpstreamRule {
   windowSecondsAt(sourceEntityId: string): number | undefined;
   /** The tables a table at `sourceEntityId` is built from (the plan's edges). */
   upstreamsOf(sourceEntityId: string): readonly string[];
   /** The run's start, which a carried table is aged at. */
   at: Date;
}

/**
 * Rebuild, rather than carry, each table a rebuilt table with a declared
 * window reads (transitively) whose age is unknown or past that window at
 * the run's start: a rebuilt table is anchored at the oldest table it read
 * (freshness_stamp.ts), so a table read at an unknown or stale age would
 * leave it stale on arrival, or claim fresh rows it does not hold. The
 * narrowest window over a path decides. Moves each such table from
 * `carried` (and `recheck`) to `instructions`.
 */
function rebuildStaleUpstreams(
   instructions: BuildInstruction[],
   carried: Record<string, ManifestEntry>,
   carriedInstructions: ReadonlyMap<string, BuildInstruction>,
   recheck: Record<string, BuildInstruction>,
   rule: StaleUpstreamRule,
): void {
   const narrowest = new Map<string, number>();
   const queue: [string, number][] = [];
   const visit = (address: string, window: number) => {
      const seen = narrowest.get(address);
      if (seen !== undefined && seen <= window) return;
      narrowest.set(address, window);
      queue.push([address, window]);
   };
   for (const instruction of instructions) {
      const window = rule.windowSecondsAt(instruction.sourceEntityId);
      if (window !== undefined) visit(instruction.sourceEntityId, window);
   }
   while (queue.length > 0) {
      const [address, window] = queue.pop()!;
      for (const upstream of rule.upstreamsOf(address)) {
         const prior = carried[upstream];
         if (prior !== undefined) {
            // A fresh carried table's own anchor already covers what it read.
            if (
               !pastDeclaredWindow(
                  prior,
                  { freshnessWindowSeconds: window },
                  rule.at,
               )
            ) {
               continue;
            }
            const instruction = carriedInstructions.get(upstream);
            if (instruction === undefined) continue;
            delete carried[upstream];
            delete recheck[upstream];
            instructions.push(instruction);
         }
         visit(upstream, window);
      }
   }
}

/**
 * Rebuild, rather than carry, each carried table built from an upstream
 * table that is not the one it would read now (its `builtFrom`): one this
 * run rebuilds, or a carried one of another build (`builtAt`) or another
 * column contract (`contractDigest`, when both record one). Transitive: a
 * reader moved to `instructions` makes its own readers rebuild. Moves each
 * such table from `carried` (and `recheck`) to `instructions`.
 */
function rebuildReaders(
   instructions: BuildInstruction[],
   carried: Record<string, ManifestEntry>,
   carriedInstructions: ReadonlyMap<string, BuildInstruction>,
   recheck: Record<string, BuildInstruction>,
): void {
   const rebuilt = new Set(instructions.map((i) => i.sourceEntityId));
   const digestOf = (entry: ManifestEntry): string | undefined => {
      const contract = parseContract(entry.contract);
      return contract && contractDigest(contract);
   };
   const readsOther = (entry: ManifestEntry): boolean =>
      (entry.builtFrom ?? []).some((read) => {
         if (rebuilt.has(read.sourceEntityId)) return true;
         const now = carried[read.sourceEntityId];
         if (now === undefined) return false;
         if (now.builtAt !== read.builtAt) return true;
         const digest = read.contractDigest && digestOf(now);
         return digest !== undefined && digest !== read.contractDigest;
      });
   for (let moved = true; moved; ) {
      moved = false;
      for (const [address, entry] of Object.entries(carried)) {
         const instruction = carriedInstructions.get(address);
         if (instruction === undefined || !readsOther(entry)) continue;
         delete carried[address];
         delete recheck[address];
         instructions.push(instruction);
         rebuilt.add(address);
         moved = true;
      }
   }
}

/**
 * Validate caller-supplied build instructions against the compiled build
 * plan: every instructed sourceEntityId must be planned, and only COPY is
 * supported. Throws when the package declares no persist source.
 *
 * Each caller-supplied ledger entry must name a table this run instructs,
 * name it once, belong to a source declaring incremental refresh, and carry
 * the plan's content address for it. An invalid entry is a 400 here, where
 * the caller can react, rather than a failed background run; the address
 * check fires routinely after a publish or rollback changes a source. An
 * entry for a source being reseeded is not validated: `reseed` is the
 * documented recovery from this 400.
 */
export function validateInstructions(
   plan: BuildPlan | null,
   instructions: BuildInstruction[],
   ledger?: LedgerEntry[],
   runReseed = false,
): void {
   if (!plan) {
      throw new BuildInstructionsInvalidError(
         "Package has no persist sources; buildInstructions cannot be applied",
      );
   }
   const plannedSourceEntityIds = new Set<string>();
   for (const source of Object.values(plan.sources)) {
      plannedSourceEntityIds.add(source.sourceEntityId);
   }

   for (const instruction of instructions) {
      if (!plannedSourceEntityIds.has(instruction.sourceEntityId)) {
         throw new BuildInstructionsInvalidError(
            `Instruction references unknown sourceEntityId '${instruction.sourceEntityId}'`,
         );
      }
      // COPY-only for now; SNAPSHOT lands once clone semantics are defined.
      if (instruction.realization === "SNAPSHOT") {
         throw new BuildInstructionsInvalidError(
            "realization=SNAPSHOT is not supported (COPY only)",
         );
      }
   }

   if (ledger === undefined || ledger.length === 0) return;

   // Instructed tables, keyed like a ledger entry, with the plan's facts
   // about each writing source. Resolved by sourceID, else content address
   // (the build loop's order).
   const instructed = new Map<
      string,
      { sourceEntityId: string; refresh: string | null; reseed: boolean }
   >();
   // The same tables keyed WITHOUT their destination, so a destination-less
   // entry can be recognized as stale.
   const instructedIntoStorage = new Set<string>();
   const byAddress = new Map(
      Object.values(plan.sources).map((s) => [s.sourceEntityId, s]),
   );
   for (const instruction of instructions) {
      const planSource =
         (instruction.sourceID
            ? plan.sources[instruction.sourceID]
            : undefined) ?? byAddress.get(instruction.sourceEntityId);
      if (!planSource) continue; // Unreachable: every instruction matched above.
      instructed.set(
         recordedTableKey({
            connectionName: planSource.connectionName,
            storageDestinationName: instruction.destination,
            physicalTableName: instruction.physicalTableName,
         }),
         {
            sourceEntityId: planSource.sourceEntityId,
            refresh: planSource.refresh ?? null,
            reseed: runReseed || instruction.reseed === true,
         },
      );
      if (instruction.destination) {
         instructedIntoStorage.add(
            recordedTableKey({
               connectionName: planSource.connectionName,
               physicalTableName: instruction.physicalTableName,
            }),
         );
      }
   }

   const seen = new Set<string>();
   for (const entry of ledger) {
      const key = recordedTableKey(entry);
      const table =
         `'${entry.physicalTableName}' ` +
         (entry.storageDestinationName
            ? `in storage destination '${entry.storageDestinationName}'`
            : `on connection '${entry.connectionName}'`);
      if (seen.has(key)) {
         throw new BuildInstructionsInvalidError(
            `Ledger entry for table ${table} appears more than once`,
         );
      }
      seen.add(key);
      const target = instructed.get(key);
      if (!target) {
         // An entry without `storageDestinationName` for a table this run
         // builds into storage is STALE, not wrong: the source seeds (the
         // build's index keys on the destination, so it finds no boundary).
         // An entry naming a DIFFERENT destination is refused below.
         const storedHere = instructedIntoStorage.has(
            recordedTableKey({
               connectionName: entry.connectionName,
               physicalTableName: entry.physicalTableName,
            }),
         );
         if (entry.storageDestinationName === undefined && storedHere) {
            continue;
         }
         throw new BuildInstructionsInvalidError(
            `Ledger entry names table ${table}, which this run's ` +
               `instructions do not build`,
         );
      }
      if (target.reseed) continue;
      if (target.refresh !== "incremental") {
         throw new BuildInstructionsInvalidError(
            `Ledger entry names table ${table}, whose source does not ` +
               `declare refresh="incremental"`,
         );
      }
      if (entry.sourceEntityId !== target.sourceEntityId) {
         throw new BuildInstructionsInvalidError(
            `Ledger entry for table ${table} was measured under a ` +
               `different definition of its source (its sourceEntityId does ` +
               `not match the plan's) — expected after a publish or ` +
               `rollback that changed the source. Delete the entry to ` +
               `rebuild the source, or set reseed.`,
         );
      }
   }
}

/**
 * Where each instructed table lives, as {@link WRITES_TARGETS_KEY} records it:
 * the instruction's table and destination, with the connection of the plan
 * source it builds. Matched by sourceID when the instruction carries one, else
 * by content address, the order the build matches instructions in. An
 * instruction the plan does not know is left out.
 */
export function writeTargetsFor(
   plan: BuildPlan | null,
   instructions: BuildInstruction[],
): WriteTarget[] {
   if (!plan) return [];
   const byAddress = new Map(
      Object.values(plan.sources).map((s) => [s.sourceEntityId, s]),
   );
   const targets: WriteTarget[] = [];
   for (const instruction of instructions) {
      const source =
         (instruction.sourceID
            ? plan.sources[instruction.sourceID]
            : undefined) ?? byAddress.get(instruction.sourceEntityId);
      if (!source?.connectionName) continue;
      targets.push({
         sourceEntityId: instruction.sourceEntityId,
         physicalTableName: instruction.physicalTableName,
         connectionName: source.connectionName,
         ...(instruction.destination
            ? { storageDestinationName: instruction.destination }
            : {}),
      });
   }
   return targets;
}

/**
 * Whether two physical names are one table: the same segments, container
 * included, unquoted, compared in one case only where the destination folds
 * table names (tableNamesFoldCase). Elsewhere a case-only rename is another
 * table, rebuilt and checked under its new name.
 */
function samePath(a: string, b: string, foldCase: boolean): boolean {
   const canon = (name: string) =>
      name
         .split(".")
         .map((s) => s.replace(/["`[\]]/g, ""))
         .map((s) => (foldCase ? s.toLowerCase() : s))
         .join(".");
   return canon(a) === canon(b);
}

/**
 * Whether a prior table is carried rather than rebuilt: only within the SAME
 * destination, and only a table at the name this run would write
 * (sourceEntityId encodes neither); never one that must be rebuilt in full,
 * an incremental one (its ledger decides), one rebuilt every run, or one
 * past its window.
 */
function carries(a: {
   compiled: RunPlan;
   persistSource: PersistSource;
   prior: ManifestEntry | undefined;
   logicalName: string;
   destination: string | undefined;
   sourceEntityId: string;
   sameDestination: boolean;
   mustRebuild: boolean;
   deltaEligible: boolean;
   options: SelfInstructionOptions;
}): boolean {
   return (
      a.prior !== undefined &&
      !a.mustRebuild &&
      !a.deltaEligible &&
      !rebuildsEveryRun(a.compiled, a.options, a.persistSource.sourceID) &&
      a.sameDestination &&
      !a.options.pastWindow?.(a.sourceEntityId, a.prior) &&
      samePath(
         a.prior.physicalTableName,
         a.logicalName,
         tableNamesFoldCase(a.persistSource.dialectName, !!a.destination),
      )
   );
}
