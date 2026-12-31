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

import { STORED_ADDRESS_SCHEME } from "../../address/stored_address";
import {
   generationMinter,
   isGeneration,
   sameBuild,
} from "../domain/generation";
import { parseSourceID } from "../../core/source_identity";
import { contractDigest } from "../../address/contract_digest";
import {
   parseContract,
   contractKeyName,
   servableContract,
} from "../domain/column_contract";
import { PACKAGE_SANDBOX_CONNECTION } from "../../connections/connection_config";
import { pastDeclaredWindow } from "./freshness_stamp";
import type { PersistSource } from "@malloydata/malloy";
import * as path from "path";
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
   fileSegment,
   hasReservedTableSuffix,
   readableSegment,
   tableNameParts,
} from "../domain/table_name";
import {
   isPersistedQuerySourceID,
   pairLeafContractKeys,
   type MaterializePlan,
} from "../domain/table_plans";
import {
   BuildInstructionsInvalidError,
   MaterializationEligibilityError,
} from "../../../errors";
import { logger } from "../../../logger";
import { errMessage } from "../../../utils";
import { recordEligibilityRefused } from "./run_telemetry";
import type { WriteTarget } from "../domain/serving_line";
import {
   assertNoUnboundParameter,
   assertPlacementNamed,
   assertTierEligible,
   plannedAddressOf,
   foldDistinctTableNames,
   planAddresses,
   type RunPlan,
   sharedTables,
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
   entryDestination,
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
import { selfAssignTableName, STAGING_ID_LEN } from "./build_table_names";
import { hasAuthorTableName } from "./table_ownership";
import {
   builtFromEach,
   SKIP_INPUTS_UNCHANGED,
   type SkipReason,
   storedInputsOnly,
   unskipUnsettled,
} from "./skip_unchanged_inputs";
import { diskFile } from "../../core/compile_root";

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
 * address) on the same connection: its name changed, or the earlier table
 * is in a storage destination an older release built it in. Once the run
 * commits, the old table is reclaimed when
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
   /**
    * The storage destination a recorded run built the table in, read from
    * a run record that names one; a run writes none, since a table builds
    * only in its source's own connection.
    */
   storageDestinationName?: string;
   /**
    * Where the earlier table is, when that is not where this run builds:
    * its storage destination (an older release's), or none for the source's
    * own database. Absent when the place is the same.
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
   const tableFolds = compiled.tableFolds ?? foldDistinctTableNames(compiled);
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

         const isRollup = !!compiled.tables[persistSource.sourceID]?.rollup;
         let sourceEntityId: string;
         // Gate BEFORE addressing it: an unbound parameter or a given
         // makes its getSQL() throw opaquely.
         //
         // A refused source is SKIPPED and recorded, not thrown for, so one
         // ineligible source does not stop the rest of the package refreshing.
         // The run throws only when nothing else is left to build, or when
         // `sourceNames` asked for exactly this source.
         // A `#@ persist` table is frozen, so an authorize-gated source
         // materialized there would be served to every caller.
         try {
            assertPlacementNamed(persistSource);
            assertNoUnboundParameter(persistSource);
            assertTierEligible(persistSource, tierGateInputs(compiled));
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
                  "database",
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
         cleared.set(persistSource.sourceID, "database");
         sources.push({ persistSource, sourceEntityId });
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
   const url = parseSourceID(persistSource.sourceID)?.url ?? "";
   if (packagePath && url.startsWith("file:")) {
      try {
         const file = authorModelPath(diskFile(packagePath, url));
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
   });
}

/** A readable name's tail: `__p` and 8 hex. */
const READABLE_TAIL = /__p[0-9a-f]{8}$/;

/**
 * Whether a table an earlier run of this package built for the same source,
 * in the same place, at `recorded`, keeps that name rather than taking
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
 * The refusal of a source whose readable table name another source's table
 * already takes in this run (`table_name_collision`): it is not built, and is
 * answered live, so two sources never write one table.
 */
function tableNameCollision(
   compiled: RunPlan,
   persistSource: PersistSource,
   tableName: string,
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
      "database",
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
      name: string,
      sourceEntityId: string,
   ) => boolean;
} {
   const freshNames = new Map<string, string>();
   const takenFresh = new Map<string, Set<string>>();
   for (const { persistSource, sourceEntityId } of sources) {
      if (freshNames.has(sourceEntityId)) continue;
      const fresh = selfTableName(
         compiled,
         persistSource,
         namers.get(sourceEntityId) ?? persistSource,
         naming,
      );
      freshNames.set(sourceEntityId, fresh);
      const key = placedLeafKey(
         entryTable({
            connectionName: persistSource.connectionName,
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
      takenByAnother: (persistSource, name, sourceEntityId) =>
         [
            ...(takenFresh.get(
               placedLeafKey(
                  entryTable({
                     connectionName: persistSource.connectionName,
                     physicalTableName: name,
                  }),
               ),
            ) ?? []),
         ].some((address) => address !== sourceEntityId),
   };
}

/**
 * The table name an auto-run gives one source, and what decided it: whether
 * the author chose it (`name=`), and the source's prior entry and whether it
 * is in the same place (not in a storage destination).
 */
function tableNameDecision(
   compiled: RunPlan,
   persistSource: PersistSource,
   sourceEntityId: string,
   priorEntries: Record<string, ManifestEntry>,
   fresh: string,
   takenByAnother: ReturnType<typeof freshTableNames>["takenByAnother"],
   naming: SelfTableNaming | undefined,
): {
   named: boolean;
   prior: ManifestEntry | undefined;
   sameDestination: boolean;
   tableName: string;
} {
   // Orchestrated builds use the host-supplied `physicalTableName`. A
   // database build swaps its table in, so a rebuild never empties the
   // table it serves and no generation is needed.
   const named =
      !!naming &&
      naming.ownedVersion === undefined &&
      hasAuthorTableName(compiled, persistSource);
   const prior = priorEntries[sourceEntityId];
   const sameDestination =
      !!prior?.physicalTableName && !entryDestination(prior);
   // Sticky: a table an earlier run built under a readable name keeps it,
   // so a moved or renamed file, or a source that comes to share the
   // address, does not rebuild it under another (see keepsReadableName).
   const tableName =
      naming &&
      !named &&
      sameDestination &&
      keepsReadableName(
         prior!.physicalTableName,
         fresh,
         naming,
         compiled,
         persistSource,
      ) &&
      !takenByAnother(persistSource, prior!.physicalTableName, sourceEntityId)
         ? prior!.physicalTableName
         : fresh;
   return {
      named,
      prior,
      sameDestination,
      tableName,
   };
}

/**
 * A derived name this run already gives another table: the source's
 * `table_name_collision` refusal ({@link tableNameCollision}), else
 * undefined, the name claimed for it ({@link claimDerivedName}).
 */
function derivedNameCollision(
   derived: Parameters<typeof claimDerivedName>[0],
   compiled: RunPlan,
   persistSource: PersistSource,
   sourceEntityId: string,
   tableName: string,
): ReturnType<typeof tableNameCollision> | undefined {
   return claimDerivedName(derived, sourceEntityId, {
      connectionName: persistSource.connectionName,
      physicalTableName: tableName,
   })
      ? undefined
      : tableNameCollision(compiled, persistSource, tableName);
}

/**
 * The prior entry this source's table was recorded under before the address
 * flip, found by its identity rather than its address, for the rename
 * record only (docs/addressing-design.md §4.1): a stored table's entry (never
 * an extract's) from before the text address (no `addressScheme`) on the
 * source's connection, named for this source (`sourceName`), at a name
 * Publisher chose (a readable name, never an author's). An entry records no
 * model, so where another planned source of another model has the same
 * name, the readable name's own package and file segments
 * (`<pkg>__<file>__…`) must be this source's; when the other model's file
 * reads the same (one basename in two directories), nothing is claimed.
 * A table kept under a sticky name (a moved file, a renamed source) has no
 * entry at its new address, so without this the old table would linger
 * until the runs naming it are deleted. Undefined unless exactly one entry
 * matches.
 */
function priorByIdentity(
   priorEntries: Record<string, ManifestEntry>,
   compiled: RunPlan,
   packageName: string | undefined,
   persistSource: PersistSource,
): ManifestEntry | undefined {
   const namesakes = Object.values(compiled.tables).filter(
      (t) =>
         t.source.name === persistSource.name &&
         t.source.connectionName === persistSource.connectionName,
   );
   const file = fileSegment(compiled.tables[persistSource.sourceID]?.modelPath);
   const sameFile = namesakes.filter(
      (t) => fileSegment(t.modelPath) === file,
   ).length;
   const inModel = (table: string) => {
      if (namesakes.length <= 1) return true;
      const [pkg, fileOf] = tableNameParts(table).leaf.split("__");
      return (
         sameFile === 1 &&
         packageName !== undefined &&
         pkg === readableSegment(packageName) &&
         fileOf === file
      );
   };
   const matches = Object.values(priorEntries).filter(
      (e) =>
         e.addressScheme !== STORED_ADDRESS_SCHEME &&
         e.extract === undefined &&
         e.sourceName === persistSource.name &&
         e.connectionName === persistSource.connectionName &&
         typeof e.physicalTableName === "string" &&
         !entryDestination(e) &&
         hasReservedTableSuffix(e.physicalTableName) &&
         inModel(e.physicalTableName),
   );
   return matches.length === 1 ? matches[0] : undefined;
}

/**
 * The table an earlier run built for this source that the table this run
 * builds (`built`) replaces, as a {@link RenamedTable}, or
 * undefined when there is none or it may be the same table. The earlier
 * table must be on the source's connection: a connection change is a new
 * content address, and out of scope.
 */
function supersededTable(
   /**
    * The prior entry at the source's address, or, with none, every prior
    * entry and the plan, among which the one its table was recorded under
    * before the address flip is found by its identity
    * ({@link priorByIdentity}).
    */
   priorOrEntries:
      | ManifestEntry
      | {
           entries: Record<string, ManifestEntry>;
           compiled: RunPlan;
           naming?: SelfTableNaming;
        },
   persistSource: PersistSource,
   sourceEntityId: string,
   built: string,
): RenamedTable | undefined {
   const prior =
      "entries" in priorOrEntries && "compiled" in priorOrEntries
         ? priorByIdentity(
              priorOrEntries.entries,
              priorOrEntries.compiled,
              priorOrEntries.naming?.packageName,
              persistSource,
           )
         : (priorOrEntries as ManifestEntry);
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
   const before = entryDestination(prior) ?? undefined;
   if (!before && mayBeSameTable(prior.physicalTableName, built)) {
      return undefined;
   }
   return {
      sourceEntityId,
      sourceName: persistSource.name,
      previousName: prior.physicalTableName,
      physicalTableName: built,
      connectionName: persistSource.connectionName,
      ...(before ? { previousPlace: { storageDestinationName: before } } : {}),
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
         storageDestinationName: undefined as string | null | undefined,
         physicalTableName: i.physicalTableName,
      })),
      ...Object.values(carried).map((e) => ({
         connectionName: e.connectionName,
         storageDestinationName: entryDestination(e) ?? undefined,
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
   /**
    * Tables that came due this run (a scheduled fire, or past their window)
    * and were carried instead, by content address, with why
    * (skip_unchanged_inputs.ts): built only from the package's stored
    * tables, none of which has new data.
    */
   skipped: Record<string, SkipReason>;
   /**
    * Settle the skips again after a later step moved carried tables into
    * `instructions` (the ownership and sandbox checks): their readers are
    * rebuilt, a skip whose inputs no longer all stand is rebuilt too, and
    * the skips that still stand are returned.
    */
   resettleSkips?: () => Record<string, SkipReason>;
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
   /** A rollup's key checks over its base's rows ({@link rollupBaseKeys}). */
   rollupKeys: readonly string[] = [],
): boolean {
   if (prior === undefined) return false;
   const contract = servableContract(prior.contract);
   const leafKeys = materialize ? pairLeafContractKeys(materialize) : [];
   return (
      contract === undefined ||
      options.incompatible?.has(sourceEntityId) === true ||
      leafKeys.some((k) => contract.keys?.[k] === undefined) ||
      // A check is taken over the rows the table was built from, never
      // over the base's rows now: a rollup whose contract lacks one the plan
      // holds (a join_one on its grain a later version added) is rebuilt,
      // and its check runs over the rows the rebuild groups. A table built
      // over a stored upstream records none, so is not rebuilt for them.
      (prior.upstreamReuse !== "reused" &&
         rollupKeys.some((k) => contract.keys?.[k] === undefined)) ||
      awaitsVerifyingRebuild(prior, materialize)
   );
}

/**
 * The contract keys of a rollup's checks over its base's rows that a build
 * on `connectionName` records: its own key, and each grain join's on that
 * connection (`checkRollupKeys`).
 */
function rollupBaseKeys(
   rollup:
      | {
           keyCheck?: { keyColumn: string };
           grainJoinKeyChecks?: {
              join: string;
              keyColumn: string;
              connectionName: string;
           }[];
        }
      | undefined,
   connectionName: string,
): string[] {
   if (!rollup) return [];
   return [
      ...(rollup.keyCheck
         ? [contractKeyName("rollup", "", rollup.keyCheck.keyColumn)]
         : []),
      ...(rollup.grainJoinKeyChecks ?? [])
         .filter((c) => c.connectionName === connectionName)
         .map((c) => contractKeyName("grain_join", c.join, c.keyColumn)),
   ];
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
    * address (domain/serving_line.ts, `newestIncrementalEntries`): the
    * table a delta advances when `priorEntries` has no entry for it (a run
    * of other named sources left it out). It decides only whether that
    * table is advanced or reseeded, and is held to its contract like any
    * prior; never its name.
    */
   incrementalPriors?: Readonly<Record<string, ManifestEntry>>;
   /**
    * Every generation the package's runs recorded, at its address
    * (domain/serving_line.ts, generationsRecordedBy), whatever the run's
    * status: one a run swapped in and never committed, and one a committed
    * manifest names that the newest no longer does. None is minted again.
    */
   writtenGenerations?: readonly { address: string; generation: number }[];
   /**
    * On a resume (run_resume.ts): the generation of each table the run it
    * resumes swapped into place, at its address. The resume names that
    * generation again, so it keeps the table (keptByResume) rather than
    * minting one past the write record that table left. Ignored for an
    * address a later generation has been written at since.
    */
   resumedGenerations?: readonly { address: string; generation: number }[];
}

/**
 * The entry recorded for the table a delta would advance in place: the
 * source's prior, else its newest incremental entry from an earlier run
 * (`incrementalPriors`: a run of other named sources records none for it,
 * and the ledger still advances it), when it names the table this run
 * writes (`logicalName`). Undefined when the source takes
 * no delta, or the run writes another table, which a delta cannot advance.
 */
function advancedTableEntry(
   deltaEligible: boolean,
   prior: ManifestEntry | undefined,
   table: {
      sourceEntityId: string;
      logicalName: string;
      options: SelfInstructionOptions;
   },
): ManifestEntry | undefined {
   if (!deltaEligible) return undefined;
   const { sourceEntityId, logicalName } = table;
   const entry = prior ?? table.options.incrementalPriors?.[sourceEntityId];
   return entry?.physicalTableName === logicalName && !entryDestination(entry)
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

/**
 * A standalone run mints each address's generation: one past every
 * generation its run store knows there, in its newest entries, its
 * incremental sources' newest and every run's write records and manifest.
 */
function runStoreMinter(
   priorEntries: Record<string, ManifestEntry>,
   options: SelfInstructionOptions,
): (address: string) => number {
   const mint = generationMinter([
      ...Object.values(priorEntries),
      ...Object.values(options.incrementalPriors ?? {}),
      ...(options.writtenGenerations ?? []).map(({ address, generation }) => ({
         builtAddress: address,
         generation,
      })),
   ]);
   const resumed = new Map(
      (options.resumedGenerations ?? []).map((r) => [r.address, r.generation]),
   );
   // Only while it is still the newest generation known there: a run since
   // that wrote a later one means the table moved on, so mint past it.
   return (address) => {
      const next = mint(address);
      const kept = resumed.get(address);
      return kept !== undefined && kept === next - 1 ? kept : next;
   };
}

/**
 * The instruction that builds one source's table in an auto-run, at the
 * generation the run mints for its address.
 */
function selfInstruction(
   sourceEntityId: string,
   physicalTableName: string,
   reseed: boolean,
   generation: number,
): BuildInstruction {
   return {
      sourceEntityId,
      materializedTableId: `local-${sourceEntityId.substring(0, STAGING_ID_LEN)}`,
      physicalTableName,
      realization: "COPY",
      generation,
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
 * `cleared` names each source that passed the gate, so the build loop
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
   // Due tables held back because only stored inputs feed them: address ->
   // the addresses of those inputs (skipCandidateInputs).
   const skipCandidates = new Map<string, string[]>();
   const addressOf = new Map(
      sources.map((s) => [s.persistSource.sourceID, s.sourceEntityId]),
   );
   const edges = edgesBySourceID(compiled.builds);
   const mint = runStoreMinter(priorEntries, options);

   for (const { persistSource, sourceEntityId } of sources) {
      if (seen.has(sourceEntityId)) continue;
      seen.add(sourceEntityId);

      const { named, prior, sameDestination, tableName } = tableNameDecision(
         compiled,
         persistSource,
         sourceEntityId,
         priorEntries,
         freshNames.get(sourceEntityId)!,
         takenByAnother,
         naming,
      );
      if (naming && !named) {
         const collision = derivedNameCollision(
            derived,
            compiled,
            persistSource,
            sourceEntityId,
            tableName,
         );
         if (collision) {
            refused[persistSource.sourceID] = collision;
            cleared.delete(persistSource.sourceID);
            continue;
         }
      }

      const deltaEligible = deltaPathTakes(incremental, persistSource, {
         physicalTableName: tableName,
         sourceEntityId,
      });

      // The table a delta advances, held like any prior wherever recorded.
      const inPlace = advancedTableEntry(deltaEligible, prior, {
         sourceEntityId,
         logicalName: tableName,
         options,
      });
      const materialize = compiled.tables[persistSource.sourceID]?.materialize;
      const mustRebuild = rebuiltInFull(
         prior ?? inPlace,
         sourceEntityId,
         options,
         materialize,
         rollupBaseKeys(
            compiled.tables[persistSource.sourceID]?.rollup as
               | Parameters<typeof rollupBaseKeys>[0]
               | undefined,
            persistSource.connectionName,
         ),
      );
      const instruction = selfInstruction(
         sourceEntityId,
         tableName,
         mustRebuild && deltaEligible,
         mint(sourceEntityId),
      );
      // A source whose name or place changed is rebuilt, the old table
      // reclaimed once the run commits (supersededTable).
      const carryFacts = {
         compiled,
         persistSource,
         prior,
         logicalName: tableName,
         sourceEntityId,
         sameDestination,
         mustRebuild,
         deltaEligible,
         // A pulled-in upstream: only what was named is forced.
         options: pulledIn.has(persistSource.sourceID)
            ? { ...options, forceRefresh: false }
            : options,
      };
      const carry = carries(carryFacts);
      const skipInputs = carry
         ? undefined
         : skipCandidateInputs(carryFacts, edges, addressOf, include);
      if (skipInputs) skipCandidates.set(sourceEntityId, skipInputs);
      if (carry || skipInputs) {
         carried[sourceEntityId] = prior!;
         carriedInstructions.set(sourceEntityId, instruction);
         // A table at the author's `name=` may have been written by
         // another package since (or before the mark existed).
         if (named && prior!.physicalTableName === tableName) {
            recheck[sourceEntityId] = instruction;
         }
         // The package's in-memory sandbox loses every table on a restart.
         if (prior!.connectionName === PACKAGE_SANDBOX_CONNECTION) {
            confirmExists[sourceEntityId] = instruction;
         }
         continue;
      }

      // The table this one replaces (Reclaimer.reclaimRenamedTables).
      const replaced = prior ?? { entries: priorEntries, compiled, naming };
      const superseded =
         naming &&
         supersededTable(replaced, persistSource, sourceEntityId, tableName);
      if (superseded) renamed.push(superseded);
      // A delta appends to the table it holds, so the run keeps its rows.
      // A forced run too: only `reseed` rebuilds an incremental source.
      if (inPlace !== undefined && !mustRebuild && !incremental?.reseed) {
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
         skipCandidates.keys(),
      );
   }

   const settle = () => {
      rebuildReaders(instructions, carried, carriedInstructions, recheck);
      return settleSkips(
         skipCandidates,
         instructions,
         carried,
         carriedInstructions,
         recheck,
      );
   };
   const skipped = settle();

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
      skipped,
      resettleSkips: settle,
   };
}

/**
 * The addresses of the stored tables a due table is built from, when it is
 * a skip candidate (skip_unchanged_inputs.ts): it is due only because of a
 * scheduled fire or its window (every other reason to carry it holds), it
 * is not a table a forced run of named sources names, its
 * prior entry has an anchor, it is built only from the package's stored
 * tables, and its prior entry records which build of each it read.
 * Undefined otherwise.
 */
function skipCandidateInputs(
   facts: Parameters<typeof carries>[0],
   edges: ReadonlyMap<string, readonly string[]>,
   addressOf: ReadonlyMap<string, string>,
   /** The sources a run of named sources names; null for a whole run. */
   named: ReadonlySet<string> | null,
): string[] | undefined {
   const { prior, options } = facts;
   if (prior?.dataAsOf === undefined) return undefined;
   // A run that names a source and forces it rebuilds it: the caller asked
   // for that table. Only what it pulls in (never forced) may be skipped.
   if (named !== null && options.forceRefresh === true) return undefined;
   const notDue = {
      ...facts,
      options: { ...options, forceRefresh: false, pastWindow: undefined },
   };
   if (!carries(notDue)) return undefined;
   const inputs = storedInputsOnly(
      facts.compiled,
      facts.persistSource.sourceID,
      edges,
   );
   const addresses = inputs?.map((id) => addressOf.get(id));
   if (!addresses?.every((a): a is string => a !== undefined)) {
      return undefined;
   }
   return builtFromEach(prior, addresses) ? addresses : undefined;
}

/**
 * The skips that stand once the run knows what it rebuilds: a candidate
 * whose inputs are not all carried unchanged is rebuilt, and so are its own
 * readers ({@link rebuildReaders}), until nothing moves. Each candidate
 * still carried is skipped, `inputs_unchanged`.
 */
function settleSkips(
   candidates: ReadonlyMap<string, readonly string[]>,
   instructions: BuildInstruction[],
   carried: Record<string, ManifestEntry>,
   carriedInstructions: ReadonlyMap<string, BuildInstruction>,
   recheck: Record<string, BuildInstruction>,
): Record<string, SkipReason> {
   while (
      unskipUnsettled(
         candidates,
         carried,
         carriedInstructions,
         recheck,
         instructions,
      ).length > 0
   ) {
      rebuildReaders(instructions, carried, carriedInstructions, recheck);
   }
   const skipped: Record<string, SkipReason> = {};
   for (const address of candidates.keys()) {
      if (carried[address] !== undefined) {
         skipped[address] = SKIP_INPUTS_UNCHANGED;
      }
   }
   return skipped;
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
 * in a storage destination, past its window, with no contract, or one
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
   /**
    * Due tables held back as skip candidates: their windows reach their
    * inputs too, so an input past a candidate's window is rebuilt, and the
    * candidate with it ({@link rebuildReaders}).
    */
   candidates: Iterable<string> = [],
): void {
   const narrowest = new Map<string, number>();
   const queue: [string, number][] = [];
   const visit = (address: string, window: number) => {
      const seen = narrowest.get(address);
      if (seen !== undefined && seen <= window) return;
      narrowest.set(address, window);
      queue.push([address, window]);
   };
   for (const address of [
      ...instructions.map((i) => i.sourceEntityId),
      ...candidates,
   ]) {
      const window = rule.windowSecondsAt(address);
      if (window !== undefined) visit(address, window);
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
 * run rebuilds, or a carried one of another build (its generation, at the
 * address it was read at: domain/generation.ts, `sameBuild`) or another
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
         if (
            !sameBuild(
               { entry: now, at: read.sourceEntityId },
               { entry: read, at: read.sourceEntityId },
            )
         ) {
            return true;
         }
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
 * A caller-supplied ledger names each table once, or the request is a 400.
 * An entry that is stale is dropped and returned in `stale`, never a 400,
 * so one stale entry cannot wedge every build of the package (as a
 * malformed one is dropped by the controller): one naming a table this run
 * does not instruct, one whose source no longer declares incremental
 * refresh, and one measured under another content address of its source,
 * which is routine after a publish or rollback changes it; that source then
 * seeds. An entry for a source being reseeded is kept unchecked.
 */
export function validateInstructions(
   plan: BuildPlan | null,
   instructions: BuildInstruction[],
   ledger?: LedgerEntry[],
   runReseed = false,
): ValidatedLedger {
   if (!plan) {
      throw new BuildInstructionsInvalidError(
         "Package has no persist sources; buildInstructions cannot be applied",
      );
   }
   const plannedSourceEntityIds = new Set<string>();
   for (const source of Object.values(plan.sources)) {
      plannedSourceEntityIds.add(source.sourceEntityId);
   }

   const byAddress = new Map(
      Object.values(plan.sources).map((s) => [s.sourceEntityId, s]),
   );
   const planSourceOf = (instruction: BuildInstruction) =>
      (instruction.sourceID ? plan.sources[instruction.sourceID] : undefined) ??
      byAddress.get(instruction.sourceEntityId);
   for (const instruction of instructions) {
      if (!plannedSourceEntityIds.has(instruction.sourceEntityId)) {
         throw new BuildInstructionsInvalidError(
            `Instruction references unknown sourceEntityId '${instruction.sourceEntityId}': the package's build plan does not hold it, so no run was started. ` +
               `The plan may have changed since it was read. Read it again, and instruct the sources it holds; its omittedFiles names each file whose sources it could not plan.`,
         );
      }
      if (
         instruction.destination !== undefined &&
         !planSourceOf(instruction)?.extract
      ) {
         throw new BuildInstructionsInvalidError(
            `Instruction for '${instruction.sourceID ?? instruction.sourceEntityId}' ` +
               `names destination '${instruction.destination}': ` +
               `BuildInstruction.destination is retired for a stored table, ` +
               `which builds only in its source's own connection. Omit ` +
               `destination; a storage destination holds only extracts.`,
         );
      }
      // COPY-only for now; SNAPSHOT lands once clone semantics are defined.
      if (instruction.realization === "SNAPSHOT") {
         throw new BuildInstructionsInvalidError(
            "realization=SNAPSHOT is not supported (COPY only)",
         );
      }
   }

   if (ledger === undefined || ledger.length === 0) {
      return { ledger, stale: [] };
   }

   // Instructed tables, keyed like a ledger entry, with the plan's facts
   // about each writing source. Resolved by sourceID, else content address
   // (the build loop's order).
   const instructed = new Map<
      string,
      {
         sourceEntityId: string;
         refresh: string | null;
         reseed: boolean;
         physicalTableName: string;
         connectionName: string;
      }
   >();
   for (const instruction of instructions) {
      const planSource = planSourceOf(instruction);
      if (!planSource) continue; // Unreachable: every instruction matched above.
      instructed.set(
         recordedTableKey({
            connectionName: planSource.connectionName,
            physicalTableName: instruction.physicalTableName,
         }),
         {
            sourceEntityId: planSource.sourceEntityId,
            refresh: planSource.refresh ?? null,
            reseed: runReseed || instruction.reseed === true,
            physicalTableName: instruction.physicalTableName,
            connectionName: planSource.connectionName,
         },
      );
   }

   refuseRetiredLedgerPlaces(ledger);
   // Each key once, before any entry is dropped: a duplicate is the
   // request's error, whichever copy would have been kept.
   const seen = new Set<string>();
   for (const entry of ledger) {
      const key = recordedTableKey(entry);
      if (seen.has(key)) {
         const table = `'${entry.physicalTableName}' on connection '${entry.connectionName}'`;
         throw new BuildInstructionsInvalidError(
            `Ledger entry for table ${table} appears more than once`,
         );
      }
      seen.add(key);
   }
   const kept: LedgerEntry[] = [];
   const stale: StaleLedgerEntry[] = [];
   for (const entry of ledger) {
      const target = instructed.get(recordedTableKey(entry));
      if (!target) {
         // Its source, under the same definition, building another table
         // that has no entry of its own: the table was renamed, and that
         // source seeds under `table_renamed`, so the host sees why.
         const renamed = [...instructed.entries()].find(
            ([key, t]) =>
               t.sourceEntityId === entry.sourceEntityId &&
               t.refresh === "incremental" &&
               !t.reseed &&
               !seen.has(key),
         )?.[1];
         stale.push({
            entry,
            defect: "it names a table this run's instructions do not build",
            ...(renamed
               ? {
                    reseeds: {
                       physicalTableName: renamed.physicalTableName,
                       connectionName: renamed.connectionName,
                       reasonCode: "table_renamed" as const,
                    },
                 }
               : {}),
         });
         continue;
      }
      if (target.reseed) {
         kept.push(entry);
         continue;
      }
      if (target.refresh !== "incremental") {
         stale.push({
            entry,
            defect: 'its source does not declare refresh="incremental"',
         });
         continue;
      }
      if (entry.sourceEntityId !== target.sourceEntityId) {
         stale.push({
            entry,
            defect:
               "it was measured under a different definition of its source " +
               "(its sourceEntityId is not the plan's), as after a publish " +
               "or rollback that changed the source",
            reseeds: {
               physicalTableName: target.physicalTableName,
               connectionName: target.connectionName,
               // One recorded before the text address reseeds once, at
               // the flip.
               reasonCode:
                  entry.addressScheme === STORED_ADDRESS_SCHEME
                     ? "lineage_changed"
                     : "address_scheme_changed",
            },
         });
         continue;
      }
      kept.push(entry);
   }
   return { ledger: kept, stale };
}

/**
 * A ledger entry {@link validateInstructions} dropped as stale, and why.
 * `reseeds`: the instructed table whose incremental source then rebuilds in
 * full, and the reason its run reports: `lineage_changed` for an entry
 * measured under another definition, `table_renamed` for one naming another
 * table of the same definition. The others name nothing this run advances.
 */
export interface StaleLedgerEntry {
   entry: LedgerEntry;
   defect: string;
   reseeds?: {
      physicalTableName: string;
      connectionName: string;
      reasonCode:
         | "lineage_changed"
         | "address_scheme_changed"
         | "table_renamed";
   };
}

/** The ledger a run reads, with the stale entries dropped from it. */
interface ValidatedLedger {
   ledger: LedgerEntry[] | undefined;
   stale: StaleLedgerEntry[];
}

/**
 * Refuse (400) a ledger entry that names a storage destination: retired, as
 * a stored table builds only in its source's own connection. Run on every
 * create with a ledger, an extracts-only run's included, so an older host's
 * entry is never carried past the create unread.
 */
export function refuseRetiredLedgerPlaces(
   ledger: readonly LedgerEntry[] | undefined,
): void {
   for (const entry of ledger ?? []) {
      const destination = (entry as { storageDestinationName?: unknown })
         .storageDestinationName;
      if (destination === undefined || destination === null) continue;
      throw new BuildInstructionsInvalidError(
         `Ledger entry for table '${entry.physicalTableName}' names ` +
            `storageDestinationName '${String(destination)}', ` +
            `which is retired: a stored table builds only in its source's ` +
            `own connection.`,
      );
   }
}

/**
 * Where each instructed table lives, as a target write record
 * (domain/serving_line.ts, WRITES_KEY) records it: the instruction's table
 * and generation, with the connection of the plan
 * source it builds. Matched by sourceID when the instruction carries one, else
 * by content address, the order the build matches instructions in. An
 * instruction the plan does not know is left out.
 */
export function writeTargetsFor(
   plan: BuildPlan | null,
   instructions: BuildInstruction[],
): WriteTarget[] {
   return placedInstructions(plan, instructions).map(
      ({ instruction, connectionName }) => ({
         sourceEntityId: instruction.sourceEntityId,
         physicalTableName: instruction.physicalTableName,
         connectionName,
         ...(isGeneration(instruction.generation)
            ? { generation: instruction.generation }
            : {}),
      }),
   );
}

/**
 * Each instruction the plan places on a connection, with that connection,
 * in instruction order: matched as {@link writeTargetsFor} matches them. An
 * instruction the plan does not know is left out.
 */
export function placedInstructions(
   plan: BuildPlan | null,
   instructions: BuildInstruction[],
): { instruction: BuildInstruction; connectionName: string }[] {
   if (!plan) return [];
   const byAddress = new Map(
      Object.values(plan.sources).map((s) => [s.sourceEntityId, s]),
   );
   const placed: { instruction: BuildInstruction; connectionName: string }[] =
      [];
   for (const instruction of instructions) {
      const source =
         (instruction.sourceID
            ? plan.sources[instruction.sourceID]
            : undefined) ?? byAddress.get(instruction.sourceEntityId);
      if (!source?.connectionName) continue;
      placed.push({ instruction, connectionName: source.connectionName });
   }
   return placed;
}

/**
 * Whether two physical names are one table: the same segments, container
 * included, unquoted, compared in one case only where the dialect folds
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
 * Whether a prior table is carried rather than rebuilt: only in the same
 * place (never one in a storage destination), and only a table at the name this run would write
 * (sourceEntityId encodes neither); never one that must be rebuilt in full,
 * an incremental one (its ledger decides), one rebuilt every run, or one
 * past its window.
 */
function carries(a: {
   compiled: RunPlan;
   persistSource: PersistSource;
   prior: ManifestEntry | undefined;
   logicalName: string;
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
         tableNamesFoldCase(a.persistSource.dialectName),
      )
   );
}
