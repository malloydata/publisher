// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Giving back what materializations built ({@link Reclaimer}): the tables of a
 * deleted run, of an archived or deleted version, the tables a readable name replaced, the extract
 * generations a standalone run superseded, and at startup a version reclaim a crash cut short. Each table is dropped through its own
 * tier's adapter, with any `name=` view an earlier release left beside it.
 * Reached as the materialization service's `reclaimer`, by the service and
 * main_server.ts.
 *
 * Effects: drops in warehouses and destinations, writes the run store, logs
 * and counts each drop. Best-effort, and never drops a table another committed
 * run of the package still references, or one another package has since
 * marked as its own.
 */

import {
   isOpenTarget,
   owesTargetRepair,
   repairInterruptedRun,
   TARGETS_REPAIRED_KEY,
} from "./target_repair";
import { errorCodeOf } from "../../../error_code";
import {
   dropVerdict,
   droppedGenerationSnapshots,
   generationKept,
   isExtractGeneration,
   isIngestedTable,
   isTransientGuard,
   keptReasonOf,
   renameVerdict,
   supersededGenerations,
   type RenameGuard,
} from "../domain/table_ledger";
import { entryGeneration } from "../domain/generation";
import { settings } from "../../../settings";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import {
   databaseAccessFailure,
   InvalidArgumentError,
   MaterializationConflictError,
   MaterializationNotFoundError,
   MaterializedTableDropRefusedError,
   PackageVersionError,
   TableNotFoundError,
   type TableHeldBy,
   UnconfiguredConnectionError,
} from "../../../errors";
import { isContainerGone } from "../../../relation_errors";
import { logger } from "../../../logger";
import { UnquotableIdentifierError } from "../../core/quoting";
import {
   recordDropTables,
   reportReclaimKept,
   withReclaimReport,
} from "./run_telemetry";
import type { DropOccasion } from "../../../materialization_metrics";
import {
   isSweptRun,
   Materialization,
   OWES_DROPS_KEY,
} from "../../../storage/DatabaseInterface";
import { errMessage } from "../../../utils";
import { parseEnvironmentName, parsePackageName } from "../../core/identity";
import type { ApiConnection } from "../../package/model";
import type { QueryMetadata } from "../../connections/query_metadata";
import { resolveEnvironmentId } from "./resolve_environment";
import { refuseUnderSimulation, simulationActive } from "../../core/simulation";
import {
   committedAt,
   isVersionOwnedRun,
   newestServingEntries,
   readsRun,
   type ServingReader,
   SUPERSEDED_TABLES_KEY,
   tableNamesIn,
   WRITES_TABLES_KEY,
   withWriteTargets,
   withForgottenGenerations,
   writeRecordsIn,
   writeTargetsIn,
   type WriteTarget,
} from "../domain/serving_line";
import type {
   MaterializationEnvironment,
   MaterializationPackage,
   MaterializationHost,
   RegisteredManifest,
   RunStore,
} from "../host";
import {
   type KeptTable,
   type KeptTableReason,
   ManifestEntry,
   entryDestination,
} from "../domain/types";
import { DatabaseTier } from "./database_build_strategy";
import {
   dropStorageTable,
   expireGenerationSnapshots,
   listStorageTables,
} from "./storage_admin";
import {
   backupNameOf,
   runBackupNameOf,
   stagingNameOf,
   stagingNamesOf,
} from "./build_table_names";
import { isGeneration } from "../domain/generation";
import { BuildEnvironment } from "./build_upstreams";
import { statementRunOptions } from "./build_query_tag";
import { isActiveRun } from "./run_status";
import { redactConnectionSecrets } from "./connection_redaction";
import { redactSecrets } from "../../../redaction";
import {
   packageOwner,
   parseOwnedTableComment,
   startsAsOwnedTableMark,
} from "./table_mark_sql";
import {
   headTableAddress,
   quoted,
   tablesOfAddress,
   touchHeadSql,
} from "./extract_catalog";
import {
   markedElsewhere,
   markedFor,
   probeTableHolder,
   probeAt,
   tableExistsAt,
   type TableHolder,
   withOwnedNameLockOrRefuse,
} from "./table_ownership";
import { ownedTableProbeSql } from "./warehouse_sql";
import { dependedOn } from "./database_build_strategy";
import {
   onWritableConnection,
   OutsideManagedSchemasError,
} from "./managed_build";
import {
   atTableSite,
   databaseTableSite,
   DESTINATION_PROBE_TIMEOUT_MS,
   destinationTableExists,
   type TableSiteContext,
} from "./table_site";
import { capabilitiesOf } from "../domain/dialect";
import { type RunLifecycle } from "./run_lifecycle";
import {
   ingestReferenceKey,
   leafKey,
   mayBeSameTable,
   recordedTableKey,
   referencedTableKey,
} from "../domain/physical_table";
import { previousDestinationOf, type RenamedTable } from "./run_instructions";
import { hasReservedTableSuffix } from "../domain/table_name";
import { destinationSchemaOf } from "../domain/storage_table_path";
import { tableGeneration } from "../domain/extract_generation";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { readRunHistory } from "./run_history";
import { ManifestUnusableError } from "./manifest_loader";

/**
 * The one occasion a reclaim drops on: a run's delete is record-only, so
 * `delete` is left to a caller dropping a storage destination's table.
 */
type ReclaimOccasion = Extract<DropOccasion, "reclaim">;

/** The tier a drop reaches a database table through. */
const DATABASE = new DatabaseTier();

/**
 * Where a run records the tables it built under new names or in new places
 * in place of tables earlier runs built for the same sources (see
 * Reclaimer.reclaimRenamedTables), until each is dropped or kept.
 */
export const RENAMED_TABLES_KEY = "renamedTables";

/**
 * Where a run lists the tables it replaced and keeps ({@link KeptTable}):
 * free-form run metadata, carried forward by each later run of the serving
 * line until the table is dropped or its name is reused.
 */
export const KEPT_TABLES_KEY = "keptTables";

/** The {@link KeptTable}s a run's metadata lists, or empty. */
function keptTablesIn(metadata: Record<string, unknown> | null): KeptTable[] {
   const tables = metadata?.[KEPT_TABLES_KEY];
   if (!Array.isArray(tables)) return [];
   return tables.filter(
      (t): t is KeptTable =>
         typeof t === "object" &&
         t !== null &&
         typeof (t as KeptTable).sourceEntityId === "string" &&
         typeof (t as KeptTable).physicalTableName === "string" &&
         typeof (t as KeptTable).connectionName === "string" &&
         ((t as KeptTable).reason === "author_name" ||
            (t as KeptTable).reason === "destination_missing" ||
            (t as KeptTable).reason === "may_be_served"),
   );
}

/**
 * The newest committed run `reader` reads that lists kept tables (an empty
 * list included), among `runs`, committed no later than `until` and other
 * than `except`, if given.
 */
function newestListing(
   runs: Materialization[],
   reader: ServingReader,
   options: { until?: Materialization; except?: string } = {},
): Materialization | undefined {
   let newest: Materialization | undefined;
   for (const m of runs) {
      if (m.id === options.except || m.status !== "MANIFEST_FILE_READY") {
         continue;
      }
      if (!readsRun(m, reader) || !Array.isArray(m.metadata?.[KEPT_TABLES_KEY]))
         continue;
      if (options.until && committedAt(m) > committedAt(options.until)) {
         continue;
      }
      if (!newest || committedAt(m) > committedAt(newest)) newest = m;
   }
   return newest;
}

/**
 * How a loaded package finds, in the store, the tables its serving line's
 * newest auto-run lists as kept after a rename, for its warnings: read again
 * whenever the package (re)loads, as its served tables are.
 */
export function keptTablesResolverFor(
   repository: Pick<RunStore, "listMaterializations" | "listRunHistory">,
   environmentId: string,
): (packageName: string, reader: ServingReader) => Promise<KeptTable[]> {
   return async (packageName, reader) => {
      const runs = await readRunHistory(
         repository,
         environmentId,
         packageName,
         reader.owned !== undefined ? { version: reader.owned } : undefined,
      );
      return keptTablesIn(newestListing(runs ?? [], reader)?.metadata ?? null);
   };
}

/** One kept table, wherever it is listed. */
function keptKey(t: KeptTable): string {
   return recordedTableKey(t);
}

/** The {@link RenamedTable}s a run's metadata records, or empty. */
function renamedTablesIn(
   metadata: Record<string, unknown> | null,
): RenamedTable[] {
   const tables = metadata?.[RENAMED_TABLES_KEY];
   if (!Array.isArray(tables)) return [];
   return tables.filter(
      (t): t is RenamedTable =>
         typeof t === "object" &&
         t !== null &&
         typeof (t as RenamedTable).sourceEntityId === "string" &&
         typeof (t as RenamedTable).previousName === "string" &&
         typeof (t as RenamedTable).physicalTableName === "string" &&
         typeof (t as RenamedTable).connectionName === "string",
   );
}

/** How many kept tables' existence is probed at once. */
const KEPT_PROBES_AT_ONCE = 4;

/** One old table, wherever it is recorded: where it is, and its name. */
function renamedKey(
   t: Pick<
      RenamedTable,
      | "previousName"
      | "connectionName"
      | "storageDestinationName"
      | "previousPlace"
   >,
): string {
   return recordedTableKey({
      connectionName: t.connectionName,
      storageDestinationName: previousDestinationOf(t),
      physicalTableName: t.previousName,
   });
}

/**
 * Expire the snapshots of the extract generations a reclaim dropped
 * (`dropped`), per destination, but each snapshot a run in `others` still
 * names: a drop alone frees no files (docs/extracts.md, "Garbage
 * collection"). Best-effort: a failure is logged, and the snapshots wait for
 * the next cleanup.
 */
async function expireDroppedGenerations(
   environment: BuildEnvironment,
   dropped: readonly ManifestEntry[],
   others: readonly Materialization[],
   /** More entries whose snapshots stay readable: a registered manifest's. */
   alsoNamed: readonly ManifestEntry[] = [],
): Promise<void> {
   const { byDestination, keep } = droppedGenerationSnapshots(dropped, [
      ...others.map((m) => Object.values(m.manifest?.entries ?? {})),
      alsoNamed,
   ]);
   for (const [destinationName, snapshots] of byDestination) {
      const destinationConnection = destinationForCleanup(
         environment,
         destinationName,
      );
      if (!destinationConnection) continue;
      try {
         const expired = await expireGenerationSnapshots({
            destinationName,
            destinationConnection,
            snapshots,
            keep,
         });
         logger.info("Expired dropped extract generations' snapshots", {
            destinationName,
            expired,
         });
      } catch (err) {
         logger.warn(
            "Could not expire dropped extract generations' snapshots",
            {
               destinationName,
               code: errorCodeOf(err),
            },
         );
      }
   }
}

/**
 * How long a superseded generation stays after the commit that superseded
 * it (Reclaimer.reclaimSupersededGenerations): the longest a query may run,
 * never less than an hour. A 0 is no limit, so it leaves the hour.
 */
export function supersededGraceFrom(timeouts: {
   maxTimeoutMs: number;
   timeoutMs: number;
}): number {
   return Math.max(
      SUPERSEDED_GRACE_FLOOR_MS,
      timeouts.maxTimeoutMs,
      timeouts.timeoutMs,
   );
}

/** The least a superseded generation stays (see {@link supersededGraceFrom}). */
const SUPERSEDED_GRACE_FLOOR_MS = 60 * 60 * 1000;

/**
 * Every unarchived registered manifest's location, by its holder's label.
 * Throws for a holder whose location cannot be told (a publisher.json that
 * could not be read).
 */
function unarchivedLocations(
   listed: readonly RegisteredManifest[],
): Map<string, string> {
   const locations = new Map<string, string>();
   for (const m of listed) {
      const label = manifestLabel(m);
      if (m.unreadable) throw new Error(`${label}: ${m.unreadable}`);
      if (m.archived) continue;
      locations.set(m.manifestLocation, label);
   }
   return locations;
}

/**
 * The extract generations `line`'s runs name that are not among `expired`:
 * the ones the line keeps, whose snapshots stay. Indexed once by table, so
 * the history is scanned in one pass.
 */
function lineEntriesKept(
   line: readonly Materialization[],
   expired: readonly ManifestEntry[],
): ManifestEntry[] {
   const expiredGenerations = new Map<string, Set<number | undefined>>();
   for (const d of expired) {
      const key = recordedTableKey(d);
      const gens = expiredGenerations.get(key) ?? new Set();
      gens.add(entryGeneration(d));
      expiredGenerations.set(key, gens);
   }
   return line.flatMap((m) =>
      Object.values(m.manifest?.entries ?? {}).filter(
         (e) =>
            isExtractGeneration(e) &&
            !expiredGenerations
               .get(recordedTableKey(e))
               ?.has(entryGeneration(e)),
      ),
   );
}

/** Whether two maps hold the same keys. */
function sameKeys(a: Map<string, unknown>, b: Map<string, unknown>): boolean {
   return a.size === b.size && [...a.keys()].every((k) => b.has(k));
}

/**
 * The generation tables among `tables` (each a list of the generations on
 * one table) still in their destinations, by {@link recordedTableKey} of
 * each list's first entry: one read-only listing per destination, so a
 * reclaim never drops, or logs as reclaimed, a table already gone, with the
 * destinations that were listed (`listed`). A
 * destination that cannot be listed, or is no longer configured, holds none.
 */
async function presentGenerationTables(
   environment: BuildEnvironment,
   tables: readonly (readonly ManifestEntry[])[],
): Promise<{ present: Set<string>; listed: Set<string> }> {
   const present = new Set<string>();
   const listed = new Set<string>();
   const byDestination = new Map<string, ManifestEntry[]>();
   for (const [first] of tables) {
      const destination = entryDestination(first);
      if (!destination) continue;
      const list = byDestination.get(destination) ?? [];
      list.push(first);
      byDestination.set(destination, list);
   }
   for (const [destinationName, entries] of byDestination) {
      const destinationConnection = destinationForCleanup(
         environment,
         destinationName,
      );
      if (!destinationConnection) continue;
      try {
         const tablesThere = new Set(
            (
               await listStorageTables({
                  destinationName,
                  destinationConnection,
                  schemaName: destinationSchemaOf(destinationConnection),
                  environmentPath: environment.getEnvironmentPath(),
               })
            ).map((t) => t.toLowerCase()),
         );
         listed.add(destinationName);
         for (const e of entries) {
            if (tablesThere.has(leafKey(e.physicalTableName))) {
               present.add(recordedTableKey(e));
            }
         }
      } catch (err) {
         logger.warn(
            "Not reclaiming superseded extract generations in a storage destination: its tables could not be listed",
            { destinationName, code: errorCodeOf(err) },
         );
      }
   }
   return { present, listed };
}

/**
 * The tables an archived version's run owes back: its manifest's entries, and
 * every table it recorded writing (WRITES_KEY, its targets) that the
 * manifest does not name. For a run that failed or was cancelled before it
 * committed, the manifest names none, so the recorded tables are all of them;
 * without them the reclaim would delete the run's record and leave its tables
 * with nothing that names them.
 */
function reclaimableEntries(m: Materialization): ManifestEntry[] {
   const entries = Object.values(m.manifest?.entries ?? {});
   const named = new Set(entries.map((e) => recordedTableKey(e)));
   for (const target of writeTargetsIn(m.metadata ?? null)) {
      const key = recordedTableKey(target);
      if (named.has(key)) continue;
      named.add(key);
      entries.push({
         sourceEntityId: target.sourceEntityId,
         physicalTableName: target.physicalTableName,
         connectionName: target.connectionName,
         ...(target.storageDestinationName
            ? { storageDestinationName: target.storageDestinationName }
            : {}),
         ...(isIngestedTable(target) ? { dlt: target.dlt } : {}),
      });
   }
   return entries;
}

/**
 * How long a reclaim of swept runs may go on starting drops. Past it no
 * further drop starts, and every table not yet dropped stays recorded for
 * the next derivation. A drop already running is awaited, the package's
 * locks held: a table name is reused by every run, so a drop released to
 * finish after the locks could take a table a run started since has built.
 */
const SWEPT_DROP_DEADLINE_MS = 60_000;

/** The `code` logged when a reclaim of swept runs reaches {@link SWEPT_DROP_DEADLINE_MS}. */
export const SWEPT_DROP_TIMED_OUT_CODE = "swept_drop_timed_out";

/**
 * Set on a swept run once {@link Reclaimer.reclaimSweptRunTables} has
 * decided every table it owed: it is not decided again.
 */
const SWEPT_RECLAIMED_KEY = "sweptReclaimed";

/**
 * The tables swept auto-run `m` recorded writing that a reclaim of swept
 * runs drops ({@link Reclaimer.reclaimSweptRunTables}), never an extract
 * generation, which only its version's reclaim drops:
 * - a Publisher-named one, which no one but Publisher writes;
 * - one at an author's `name=` that the run's own manifest names: the run
 *   reached MANIFEST_ROWS_READY, so it built that table, after the
 *   ownership check found the name free or this package's
 *   (table_ownership.ts). A run swept before then may never have reached
 *   the check, and the name may hold a table it did not write: kept.
 *
 * The keep rules of the reclaim still hold for each: a table a committed
 * run names (the one the previous good build swapped onto the same name
 * among them), one an active run writes, and one a loaded copy or a
 * registered manifest binds. Empty for any other run.
 */
function sweptTablesOwed(m: Materialization): WriteTarget[] {
   if (
      !isSweptRun(m) ||
      m.mode !== "auto" ||
      m.metadata?.[SWEPT_RECLAIMED_KEY] === true
   ) {
      return [];
   }
   const built = new Set(
      Object.values(m.manifest?.entries ?? {}).map(recordedTableKey),
   );
   return writeTargetsIn(m.metadata ?? null).filter(
      (t) =>
         !isExtractGeneration(t) &&
         (hasReservedTableSuffix(t.physicalTableName) ||
            built.has(recordedTableKey(t))),
   );
}

/**
 * The destination's config for a best-effort table drop, or undefined when it
 * is no longer configured, so a cleanup sweep skips that table instead of
 * aborting and leaving every later table behind. The build path does NOT use
 * this: there an unresolvable destination must fail the run.
 */
function destinationForCleanup(
   environment: BuildEnvironment,
   destinationName: string,
): ApiConnection | undefined {
   try {
      return environment.getStorageDestination(destinationName);
   } catch (error) {
      logger.warn(
         "Skipping a table drop: its storage destination is no longer configured",
         { destinationName, code: errorCodeOf(error) },
      );
      return undefined;
   }
}

/**
 * The `RunSQLOptions` for the drops that retire a materialization's tables.
 * No model layer: the source's declaration described how to BUILD it, and the
 * source may no longer exist by the time its table is retired.
 */
function dropRunSQLOptions(
   environment: BuildEnvironment,
   connectionName: string,
   environmentName: string,
   packageName: string,
   materializationId: string,
): { queryMetadata?: QueryMetadata } {
   return statementRunOptions(environment, connectionName, {
      queryClass: "ops",
      environment: environmentName,
      package: packageName,
      runId: materializationId,
   });
}

/**
 * How one drop of a run's entries reaches their tables: each connection
 * resolved once, the sites a table's mark is read at, and the package's
 * ownership mark.
 */
function dropReach(
   environment: MaterializationEnvironment,
   environmentName: string,
   packageName: string,
   materializationId: string,
   occasion: ReclaimOccasion,
   connectionFor: (name: string) => Promise<MalloyConnection | undefined>,
) {
   const connectionCache = new Map<string, MalloyConnection>();
   const cachedConnection = async (name: string) => {
      const cached = connectionCache.get(name);
      if (cached) return cached;
      const resolved = await connectionFor(name);
      if (resolved) connectionCache.set(name, resolved);
      return resolved;
   };
   const siteContext = {
      connectionFor: cachedConnection,
      destinationFor: (name: string) =>
         destinationForCleanup(environment, name),
      // Read only when a table's site is reached: a drop that never
      // reaches one never asks.
      get environmentPath() {
         return environment.getEnvironmentPath();
      },
      runOptions: (name: string) =>
         dropRunSQLOptions(
            environment,
            name,
            environmentName,
            packageName,
            materializationId,
         ),
      apiConnectionFor: (name: string) => environment.getApiConnection(name),
      storageDestinations: () => environment.listStorageDestinations?.() ?? [],
   };
   const owner = packageOwner(environmentName, packageName);
   return {
      cachedConnection,
      siteContext,
      owner,
      occasion,
   };
}

/**
 * Drop one table in a storage destination (an extract's generation, or a
 * table an older release recorded there), through a READ-WRITE attach (the
 * serve attach is read-only), with the backup name a crash can leave beside
 * it when the table names its source (`leftoversOf`). Best-effort: false when
 * the destination is no longer configured or the drop failed, which is
 * logged.
 */
async function reclaimStorageTable(
   environment: BuildEnvironment,
   destinationName: string,
   table: {
      physicalTableName: string;
      leftoversOf?: string;
      /** Run in the drop's transaction (`dropStorageTable`); its refusal is thrown. */
      check?: (session: DuckDBConnection) => Promise<void>;
   },
   occasion: DropOccasion,
   materializationId?: string,
): Promise<boolean> {
   const destinationConnection = destinationForCleanup(
      environment,
      destinationName,
   );
   if (!destinationConnection) return false;
   const context = {
      ...(materializationId ? { runId: materializationId } : {}),
      physicalTableName: table.physicalTableName,
      destinationName,
   };
   try {
      await dropStorageTable({
         destinationName,
         destinationConnection,
         physicalTableName: table.physicalTableName,
         environmentPath: environment.getEnvironmentPath(),
         ...(table.leftoversOf !== undefined
            ? {
                 alsoDrop: [
                    backupNameOf(table.physicalTableName, table.leftoversOf),
                 ],
              }
            : {}),
         ...(table.check ? { check: table.check } : {}),
      });
      recordDropTables("success", "extract", occasion);
      logger.info("Dropped a table in a storage destination", context);
      return true;
   } catch (err) {
      // The check refused, so no drop was asked for.
      if (
         err instanceof MaterializedTableDropRefusedError ||
         err instanceof TableNotFoundError
      ) {
         throw err;
      }
      recordDropTables("failed", "extract", occasion);
      logger.warn("Failed to drop a table in a storage destination", {
         ...context,
         // The drop attaches read-write, so a failure can echo the catalog
         // connstring.
         code: errorCodeOf(err),
      });
      return false;
   }
}

/** The tables every active run among `listed` but `writer` records it writes. */
function activeWrites(listed: Materialization[], writer?: string): string[] {
   return listed
      .filter((m) => m.id !== writer && isActiveRun(m.status))
      .flatMap((m) => [
         ...tableNamesIn(m.metadata, WRITES_TABLES_KEY),
         ...writeTargetsIn(m.metadata ?? null).map((t) => t.physicalTableName),
      ]);
}

/** A build a committed manifest may name: its table, at its address and generation. */
type CommittedBuild = {
   physicalTableName: string;
   address: string;
   generation: number | null;
   /** The attempt: only this run's commit counts (cut_swap.ts). */
   run?: string;
};

/**
 * The address flip's leftover sweep, decided (docs/addressing-design.md
 * §4.1): for each database table committed run `runId` names, the staging
 * and backup names (build_table_names.ts) derived from every other key any
 * run of the package recorded the same table under. A crash part-way
 * through a 0.27 build's swap left its copies under its old address's
 * suffix, which no 0.28 build or drop names again. Read, never adopted: a
 * record under another key only names what to drop. A table another run is
 * writing now is left alone, since its copies may be that run's.
 *
 * Transitional: removed in 1.0.0, with the old addresses it reads
 * (deprecation:address-leftover-sweep).
 */
export function addressLeftovers(
   runs: readonly Materialization[],
   runId: string,
): { connectionName: string; physicalTableName: string; names: string[] }[] {
   const run = runs.find((m) => m.id === runId);
   if (run?.status !== "MANIFEST_FILE_READY") return [];
   const written = new Set(
      activeWrites([...runs], runId).map(leafReferenceKey),
   );
   const out: {
      connectionName: string;
      physicalTableName: string;
      names: string[];
   }[] = [];
   const seen = new Set<string>();
   for (const entry of Object.values(run.manifest?.entries ?? {})) {
      const { physicalTableName, connectionName } = entry;
      if (!physicalTableName || !connectionName || entryDestination(entry)) {
         continue;
      }
      const key = recordedTableKey(entry);
      if (seen.has(key)) continue;
      seen.add(key);
      if (written.has(leafReferenceKey(physicalTableName))) continue;
      const current = new Set([
         stagingNameOf(physicalTableName, entry.sourceEntityId),
         backupNameOf(physicalTableName, entry.sourceEntityId),
      ]);
      const names = new Set<string>();
      for (const other of runs) {
         for (const recorded of reclaimableEntries(other)) {
            if (
               recorded.sourceEntityId === entry.sourceEntityId ||
               // Recorded under the text address: a 0.28 build drops its own
               // copies, so only a pre-flip key can have left one.
               recorded.addressScheme !== undefined ||
               entryDestination(recorded) ||
               recordedTableKey(recorded) !== key
            ) {
               continue;
            }
            for (const name of [
               stagingNameOf(physicalTableName, recorded.sourceEntityId),
               backupNameOf(physicalTableName, recorded.sourceEntityId),
            ]) {
               if (!current.has(name)) names.add(name);
            }
         }
      }
      if (names.size > 0) {
         out.push({
            connectionName,
            physicalTableName,
            names: [...names].sort(),
         });
      }
   }
   return out;
}

/**
 * The key {@link tablesStillReferenced} holds a table segment under, so a
 * reclaim keeps any table a committed run names anywhere under that segment.
 */
function leafReferenceKey(physicalTableName: string): string {
   return `\u0000leaf:${leafKey(physicalTableName)}`;
}

/**
 * The destination-and-name keys of every table a MANIFEST_FILE_READY run
 * references, among the `listed` runs `include` admits, and the key of each
 * table segment they name ({@link leafReferenceKey}): a table's name does
 * not say where it is, so one in another place or container may be the
 * table a run references (two names for one DuckLake, a DuckDB catalog
 * name), and a reclaim keeps it.
 */
function tablesStillReferenced(
   listed: Materialization[],
   include: (other: Materialization) => boolean,
): Set<string> {
   const stillReferenced = new Set<string>();
   for (const other of listed) {
      if (!include(other)) continue;
      if (other.status !== "MANIFEST_FILE_READY") continue;
      for (const e of Object.values(other.manifest?.entries ?? {})) {
         if (e.physicalTableName) {
            stillReferenced.add(referencedTableKey(e));
            stillReferenced.add(leafReferenceKey(e.physicalTableName));
         }
      }
   }
   return stillReferenced;
}

/**
 * The key of every table any `listed` run marks as filled by a later
 * release's ingest ({@link isIngestedTable}), on a manifest entry or a
 * recorded write. Every run counts, failed or being reclaimed, since another
 * may name the table with no mark. By schema and table, not place: two
 * destination names may be one lake, and the package's own table may share
 * the bare name in another schema.
 */
export function tablesIngested(
   listed: readonly Pick<Materialization, "manifest" | "metadata">[],
): Set<string> {
   const ingested = new Set<string>();
   for (const m of listed) {
      for (const e of [
         ...Object.values(m.manifest?.entries ?? {}),
         ...writeRecordsIn(m.metadata ?? null),
      ]) {
         if (isIngestedTable(e) && e.physicalTableName) {
            ingested.add(ingestReferenceKey(e.physicalTableName));
         }
      }
   }
   return ingested;
}

/**
 * `runs`, those that mark an ingest's table last: a reclaim that stops part
 * way leaves the mark for its retry, which may still find another run naming
 * the table.
 */
function ingestedLast(runs: readonly Materialization[]): Materialization[] {
   const marks = (m: Materialization) => tablesIngested([m]).size > 0;
   return [...runs.filter((m) => !marks(m)), ...runs.filter(marks)];
}

/** Whether `keep` holds the entry's table as an ingest's ({@link tablesIngested}). */
function heldByIngest(keep: Set<string>, entry: ManifestEntry): boolean {
   return (
      !!entry.physicalTableName &&
      keep.has(ingestReferenceKey(entry.physicalTableName))
   );
}

/**
 * Whether a run's entry is left in place without a drop: `kept` when another
 * committed run still references its table, or another package has marked
 * the table as its own since this run built it (it holds that package's
 * `name=` now), so it is no longer this package's to drop: retired, not owed
 * (table_ownership.ts). So is a table at a name Publisher did not choose,
 * unless it carries this package's mark for that very place: a run records a
 * table before it builds it, and one it built may since have been replaced
 * by another's under the same name. And so is one outside the schemas a
 * managed connection's builds write. `leftovers` when nothing holds such a
 * name: only the staging and backup copies a crash can leave beside it are
 * dropped (`staging`: not the backup, see {@link backupIsOwn}). `owed` when
 * the ownership probe could not be read (its catalog connection busy or refusing, or the site not reached at all):
 * the drop waits for a sweep that can read it, since the table may be
 * another package's by now. `unreachable`, for a delete only
 * (`leaveUnreachable`), when the table's connection is no longer configured:
 * left, and not owed. `drop` otherwise. Logged each way it is kept.
 */
async function keptInPlace(
   entry: ManifestEntry,
   connectionName: string,
   physicalTableName: string,
   stillReferenced: Set<string>,
   {
      siteContext,
      owner,
      leaveUnreachable,
   }: ReturnType<typeof dropReach> & { leaveUnreachable: boolean },
   materializationId: string,
): Promise<"kept" | "owed" | "drop" | "leftovers" | "staging" | "unreachable"> {
   const destForKey = entryDestination(entry) ?? connectionName;
   const verdict = dropVerdict({
      referencedThere: stillReferenced.has(
         referencedTableKey({ ...entry, connectionName, physicalTableName }),
      ),
      referencedByLeaf: stillReferenced.has(
         leafReferenceKey(physicalTableName),
      ),
   });
   if (verdict === "still_referenced") {
      logger.info(
         "Skipping drop: table still referenced by another materialization",
         {
            runId: materializationId,
            physicalTableName,
            destinationName: destForKey,
         },
      );
      return "kept";
   }
   if (verdict === "may_be_served") {
      logger.info("Keeping a table a reclaim would drop: it may be served", {
         runId: materializationId,
         physicalTableName,
         destinationName: destForKey,
         guard: "may_be_served",
      });
      return "kept";
   }
   const {
      markedBy,
      unread,
      unreadCode,
      unreachable,
      own,
      gone,
      outside,
      unreached,
   }: {
      markedBy?: string;
      unread?: string;
      unreadCode?: string;
      unreachable?: true;
      own?: true;
      gone?: true;
      outside?: true;
      unreached?: true;
   } = (await atTableSite(
      {
         physicalTableName,
         connectionName,
         ...(entryDestination(entry)
            ? { storageDestinationName: entryDestination(entry) }
            : {}),
      },
      siteContext,
      (site) => markedElsewhere(site, physicalTableName, owner),
   ).catch(
      // Reaching the site failed before the probe ran (a destination
      // session or attach that would not open, a connection that would
      // not resolve): ownership is unread too, so the drop stays owed.
      // Three exceptions: a delete whose connection is no longer configured
      // leaves the table (nothing can reach it), a dataset or schema
      // found gone holds no table, and a name outside the schemas a build
      // writes is never this package's.
      (
         err: unknown,
      ): {
         unread?: string;
         unreadCode?: string;
         unreachable?: true;
         gone?: true;
         outside?: true;
      } => {
         if (leaveUnreachable && err instanceof UnconfiguredConnectionError) {
            return { unreachable: true };
         }
         if (isContainerGone(err)) return { gone: true };
         if (err instanceof OutsideManagedSchemasError) {
            return { outside: true };
         }
         return { unread: errMessage(err), unreadCode: errorCodeOf(err) };
      },
   )) ?? { unreached: true };
   if (unreachable) {
      logger.warn(
         "Skipping drop: the table's connection is no longer configured",
         {
            runId: materializationId,
            physicalTableName,
            connectionName,
            code: "connection_missing",
         },
      );
      return "unreachable";
   }
   if (markedBy !== undefined) {
      logger.warn(
         "Skipping drop: another package has built and marked this table since",
         {
            runId: materializationId,
            physicalTableName,
            destinationName: destForKey,
            markedBy,
         },
      );
      return "kept";
   }
   if (unread !== undefined) {
      // The driver's text, masked as every other log line's is.
      const unreadMasked = redactSecrets(unread, "operator");
      logger.warn(
         "Keeping a table a reclaim would drop: its ownership could not be read, so it stays owed",
         {
            runId: materializationId,
            physicalTableName,
            destinationName: destForKey,
            code: unreadCode,
            error: unreadMasked,
         },
      );
      return "owed";
   }
   if (outside) {
      logger.warn(
         "Keeping a table a reclaim would drop: it is outside the schemas its managed connection's builds write",
         {
            runId: materializationId,
            physicalTableName,
            connectionName,
            guard: "outside_managed_schemas",
         },
      );
      return "kept";
   }
   if (own || publisherNamed(entry)) return "drop";
   return unprovenInPlace(
      entry,
      connectionName,
      physicalTableName,
      { siteContext, owner, leaveUnreachable },
      { gone, unreached },
      materializationId,
   );
}

/**
 * {@link keptInPlace} for a table at a name Publisher did not choose, with
 * no mark that says this package built it there.
 */
async function unprovenInPlace(
   entry: ManifestEntry,
   connectionName: string,
   physicalTableName: string,
   {
      siteContext,
      owner,
      leaveUnreachable,
   }: Pick<ReturnType<typeof dropReach>, "siteContext" | "owner"> & {
      leaveUnreachable: boolean;
   },
   { gone, unreached }: { gone?: true; unreached?: true },
   materializationId: string,
): Promise<"kept" | "owed" | "leftovers" | "staging" | "unreachable"> {
   const context = {
      runId: materializationId,
      physicalTableName,
      destinationName: entryDestination(entry) ?? connectionName,
   };
   if (unreached) {
      // Its mark was not read, so it is not dropped, even if its place can
      // be reached a moment later.
      if (entryDestination(entry) === undefined) {
         logger.info(
            "Skipping drop: the table lived in an unloaded version's in-memory duckdb",
            context,
         );
         return "kept";
      }
      logger.warn(
         "Skipping drop: the table's storage destination is no longer configured",
         { ...context, code: "destination_missing" },
      );
      return leaveUnreachable ? "unreachable" : "owed";
   }
   // The run's own backup name, its swap's: no reclaim reads or drops it.
   const runBackup = runBackupNameOf(physicalTableName, materializationId);
   if (gone) {
      const ownBackup = await backupIsOwn(
         entry,
         connectionName,
         { siteContext, owner },
         context,
      );
      if (ownBackup === "unread") return "owed";
      logger.info(
         "No table found at the name an author chose: only the copies a crash can leave beside it are dropped",
         {
            ...context,
            copiesNotChecked: [
               ...(ownBackup === "gone"
                  ? [backupNameOf(physicalTableName, entry.sourceEntityId)]
                  : []),
               runBackup,
            ],
         },
      );
      return ownBackup === true ? "leftovers" : "staging";
   }
   // The copies a crash can leave beside it are named, not dropped: the
   // backup may be the only copy of a table that held the name before.
   logger.warn(
      "Keeping the table at a name an author chose: it carries no mark that says this package built it there",
      {
         ...context,
         guard: "not_marked",
         copiesNotChecked: [...leftoverNamesOf(entry), runBackup],
      },
   );
   return "kept";
}

/**
 * Whether the backup copy a crash can leave beside an entry's table may be
 * dropped: it carries this package's mark, or there is none. It may be the
 * only copy of a table that held the name before, which a build moved aside.
 * The owner alone is compared: the mark's place is the name it was moved
 * from. `gone` when its dataset or schema reads as gone, `unread` when it
 * could not be read. Logged here when it is kept, but for `gone`, which the
 * caller logs.
 */
async function backupIsOwn(
   entry: ManifestEntry,
   connectionName: string,
   {
      siteContext,
      owner,
   }: Pick<ReturnType<typeof dropReach>, "siteContext" | "owner">,
   context: Record<string, unknown>,
): Promise<boolean | "gone" | "unread"> {
   const backup = backupNameOf(entry.physicalTableName, entry.sourceEntityId);
   const destination = entryDestination(entry);
   let holder: TableHolder | undefined;
   let code: string | undefined;
   try {
      holder = await atTableSite(
         {
            physicalTableName: backup,
            connectionName,
            ...(destination ? { storageDestinationName: destination } : {}),
         },
         siteContext,
         (site) => probeTableHolder(site, backup, owner),
      );
   } catch (err) {
      // An error's text is no proof that there is no copy.
      if (isContainerGone(err)) return "gone";
      code = errorCodeOf(err);
   }
   if (holder?.state === "free" || holder?.state === "ours") return true;
   logger.warn(
      holder
         ? "Keeping a backup copy a reclaim would drop: it carries no mark of this package"
         : "Keeping a backup copy a reclaim would drop: its ownership could not be read, so it stays owed",
      { ...context, backup, ...(holder ? { guard: "not_marked" } : { code }) },
   );
   return holder ? false : "unread";
}

/** The staging and backup names a crash can leave beside an entry's table. */
function leftoverNamesOf(entry: ManifestEntry): string[] {
   return [
      ...stagingNamesOf(
         entry.physicalTableName,
         entry.sourceEntityId,
         isGeneration(entry.generation) ? entry.generation : undefined,
      ),
      backupNameOf(entry.physicalTableName, entry.sourceEntityId),
   ];
}

/**
 * Whether Publisher chose the entry's table name: an extract's generation,
 * or a name that ends as an author's `name=` may not. Any other name may
 * hold a table Publisher never made.
 */
function publisherNamed(entry: ManifestEntry): boolean {
   return (
      entry.extract !== undefined ||
      (entryDestination(entry) !== undefined && isExtractGeneration(entry)) ||
      hasReservedTableSuffix(entry.physicalTableName)
   );
}

/**
 * Drop one database table, with its staging and backup names, on its own
 * connection; or only those of its copies `leftoversOnly` names.
 * Best-effort: `owed` when the drop failed, which is logged;
 * `skipped` when the table lived in an unloaded version's in-memory duckdb,
 * or, for a delete (`leaveUnreachable`), its connection is no longer
 * configured; `dropped` too when its dataset
 * or schema is gone;
 * `unquotable` when its name cannot be written as SQL in the connection's
 * dialect, so no drop can name it and none is owed (a retry fails alike).
 */
async function dropDatabaseTable(
   environment: MaterializationEnvironment,
   environmentName: string,
   packageName: string,
   materializationId: string,
   entry: ManifestEntry,
   connectionName: string,
   {
      cachedConnection,
      occasion,
      leaveUnreachable,
   }: ReturnType<typeof dropReach> & { leaveUnreachable: boolean },
   leftoversOnly: "all" | "staging" | undefined,
): Promise<"dropped" | "owed" | "skipped" | "unquotable"> {
   const physicalTableName = entry.physicalTableName;
   try {
      const connection = await cachedConnection(connectionName);
      if (!connection) {
         logger.info(
            "Skipping drop: the table lived in an unloaded version's in-memory duckdb",
            { runId: materializationId, physicalTableName },
         );
         return "skipped";
      }
      await onWritableConnection(
         environment,
         connectionName,
         physicalTableName,
         connection,
         (writable) =>
            DATABASE.drop(
               {
                  connection: writable,
                  // Tagged for attribution like a build, but as `ops`.
                  runOptions: dropRunSQLOptions(
                     environment,
                     connectionName,
                     environmentName,
                     packageName,
                     materializationId,
                  ),
               },
               {
                  physicalTableName,
                  // Its staging and backup names, which a crash part-way through a
                  // build can leave.
                  leftoversOf: entry.sourceEntityId,
                  ...(isGeneration(entry.generation)
                     ? { leftoverGeneration: entry.generation }
                     : {}),
                  ...(leftoversOnly ? { leftoversOnly } : {}),
               },
            ),
      );
      recordDropTables("success", "database", occasion);
      logger.info(
         leftoversOnly
            ? "No table found at the name: dropped only the copies a crash can leave beside it"
            : "Dropped materialized table on delete",
         { runId: materializationId, physicalTableName, connectionName },
      );
      return "dropped";
   } catch (err) {
      if (err instanceof UnquotableIdentifierError) {
         logger.warn(
            "Not dropping a materialized table whose name cannot be written as SQL",
            {
               runId: materializationId,
               physicalTableName,
               connectionName,
               code: errorCodeOf(err),
            },
         );
         return "unquotable";
      }
      if (leaveUnreachable && err instanceof UnconfiguredConnectionError) {
         logger.warn(
            "Skipping drop: the table's connection is no longer configured",
            {
               runId: materializationId,
               physicalTableName,
               connectionName,
               code: "connection_missing",
            },
         );
         return "skipped";
      }
      if (isContainerGone(err)) {
         // Its dataset or schema is gone, and the table with it.
         logger.info(
            "The table's dataset or schema is gone, so the table is too",
            { runId: materializationId, physicalTableName, connectionName },
         );
         return "dropped";
      }
      recordDropTables("failed", "database", occasion);
      logger.warn("Failed to drop materialized table on delete", {
         runId: materializationId,
         physicalTableName,
         connectionName,
         code: errorCodeOf(err),
      });
      return "owed";
   }
}

/** The {@link renamedKey} of the table a reclaimable entry names. */
function entryRenamedKey(entry: ManifestEntry): string {
   return renamedKey({
      previousName: entry.physicalTableName,
      connectionName: entry.connectionName ?? "",
      storageDestinationName: entryDestination(entry),
   });
}

/** Whether a storage destination is configured, so a drop can reach it. */
function destinationConfigured(
   environment: MaterializationEnvironment,
   destinationName: string,
): boolean {
   try {
      environment.getStorageDestination(destinationName);
      return true;
   } catch {
      return false;
   }
}

/** The {@link KeptTable} a reclaimable entry is, kept for `reason`. */
function keptOf(entry: ManifestEntry, reason: KeptTableReason): KeptTable {
   return {
      sourceEntityId: entry.sourceEntityId,
      physicalTableName: entry.physicalTableName,
      connectionName: entry.connectionName ?? "",
      ...(entryDestination(entry)
         ? { storageDestinationName: entryDestination(entry) }
         : {}),
      reason,
   };
}

/** The reclaim's "kept" log line, for a table a guard after the decision kept. */
function logKept(entry: ManifestEntry, guard: string): void {
   reportReclaimKept();
   logger.info("Keeping a table a readable name replaced", {
      physicalTableName: entry.physicalTableName,
      guard,
   });
}

/** Where a table is: its connection, and its storage destination if any. */
type Place = {
   connectionName?: string | null;
   storageDestinationName?: string | null;
};

/** A place as one key: two places are one only when their keys match. */
function placeKey(p: Place): string {
   return `${p.connectionName ?? ""}\u0000${p.storageDestinationName ?? ""}`;
}

/**
 * The newest committed run `reader` serves from (see newestServingEntries),
 * or undefined.
 */
function newestServingRun(
   runs: Materialization[],
   reader: ServingReader,
): Materialization | undefined {
   let newest: Materialization | undefined;
   for (const m of runs) {
      if (!readsRun(m, reader)) continue;
      if (m.status !== "MANIFEST_FILE_READY" || !m.manifest?.entries) continue;
      if (!newest || committedAt(m) > committedAt(newest)) newest = m;
   }
   return newest;
}

/**
 * The tables `run` lists as kept: those the serving line's newest run
 * before it that lists any (an empty list included) listed, and `fresh`,
 * less any no committed run of the package names in its place any more
 * (dropped with its runs) and any `run` builds again, under its name in
 * its place. A kept table whose table segment `run` serves in another place,
 * or under another container, may be that served table (a table's name does
 * not say where it is, and two places can reach one table), so it is listed
 * as `may_be_served` whatever it was kept for, and never advised dropped. `write` says whether the list
 * goes on the run: when it lists any, or when the run before it listed any,
 * so a list that emptied is written empty once and stops being carried.
 */
function keptAfter(
   run: Materialization,
   runs: Materialization[],
   reader: ServingReader,
   fresh: KeptTable[],
): { tables: KeptTable[]; write: boolean } {
   const before = newestListing(runs, reader, { until: run, except: run.id });
   const carried = [
      ...keptTablesIn(before?.metadata ?? null),
      ...keptTablesIn(run.metadata ?? null),
   ];
   const at = (t: KeptTable, e: ManifestEntry): boolean =>
      !!e.physicalTableName &&
      mayBeSameTable(e.physicalTableName, t.physicalTableName) &&
      placeKey(e) === placeKey(t);
   const named = (t: KeptTable) =>
      runs.some(
         (m) =>
            m.status === "MANIFEST_FILE_READY" &&
            Object.values(m.manifest?.entries ?? {}).some((e) => at(t, e)),
      );
   const entries = Object.values(run.manifest?.entries ?? {});
   const reused = (t: KeptTable) => entries.some((e) => at(t, e));
   const servedElsewhere = (t: KeptTable) =>
      entries.some(
         (e) =>
            !!e.physicalTableName &&
            leafKey(e.physicalTableName) === leafKey(t.physicalTableName) &&
            !at(t, e),
      );
   const byKey = new Map<string, KeptTable>();
   for (const t of [...carried, ...fresh]) byKey.set(keptKey(t), t);
   const tables = [...byKey.values()]
      .filter((t) => named(t) && !reused(t))
      .map((t) =>
         t.reason !== "may_be_served" && servedElsewhere(t)
            ? { ...t, reason: "may_be_served" as const }
            : t,
      );
   return {
      tables,
      write:
         tables.length > 0 ||
         keptTablesIn(before?.metadata ?? null).length > 0 ||
         Array.isArray(run.metadata?.[KEPT_TABLES_KEY]),
   };
}

/** The connection's config, for redacting its secrets; undefined for the sandbox. */
function apiConnectionOf(
   environment: MaterializationEnvironment,
   connectionName: string,
): unknown {
   try {
      return environment.getApiConnection(connectionName);
   } catch {
      return undefined;
   }
}

/** The SQLSTATE an error, or one it wraps, carries; undefined for none. */
function sqlStateOf(err: unknown): string | undefined {
   for (let e: unknown = err, depth = 0; e && depth < 8; depth++) {
      const code = (e as { code?: unknown }).code;
      if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) return code;
      e = (e as { cause?: unknown }).cause;
   }
   return undefined;
}

/**
 * A caller's drop the warehouse refused for a reason the caller can act on,
 * answered with the reason it fits; undefined for any other failure (a 5xx).
 * Objects that depend on the table (Postgres 2BP01, DuckDB's "depend on it"):
 * `TABLE_IN_USE`. A connection not allowed to drop it (SQLSTATE 42501), or
 * a catalog attached read-only (DuckDB's "attached in read-only mode"), or
 * an object that is not a table (42809): `TABLE_OWNED_ELSEWHERE`, each with a
 * message saying which, since the connection cannot drop it as a table of its
 * own. A failure to choose the connection that drops it is the server's (a
 * 5xx, see onWritableConnection), never one of these.
 */
function dropRefusalOf(
   err: unknown,
   where: string,
): MaterializedTableDropRefusedError | undefined {
   if (dependedOn(err)) {
      return new MaterializedTableDropRefusedError(
         "TABLE_IN_USE",
         `Table ${where} is not dropped (TABLE_IN_USE): other objects in the ` +
            `warehouse (a view, a foreign key) depend on it. Drop or repoint ` +
            `them first.`,
      );
   }
   const state = sqlStateOf(err);
   // By SQLSTATE alone: a message that says "permission denied" may be a
   // file the database could not write (DuckDB, DuckLake), a server error.
   if (state === "42501") {
      return new MaterializedTableDropRefusedError(
         "TABLE_OWNED_ELSEWHERE",
         `Table ${where} is not dropped (TABLE_OWNED_ELSEWHERE): the ` +
            `warehouse denied the connection permission to drop it. Grant ` +
            `the connection's user the right to drop it, or drop it in the ` +
            `warehouse.`,
      );
   }
   // DuckDB's refusal of a write to a catalog attached read-only, which
   // carries no SQLSTATE: the connection may not drop it, as for 42501.
   if (/attached in read-only mode/i.test(errMessage(err))) {
      return new MaterializedTableDropRefusedError(
         "TABLE_OWNED_ELSEWHERE",
         `Table ${where} is not dropped (TABLE_OWNED_ELSEWHERE): the ` +
            `connection attaches its catalog read-only, so it cannot drop ` +
            `it. Drop it through a connection that attaches the catalog ` +
            `read-write, or in the warehouse.`,
      );
   }
   if (state === "42809") {
      return new MaterializedTableDropRefusedError(
         "TABLE_OWNED_ELSEWHERE",
         `Table ${where} is not dropped (TABLE_OWNED_ELSEWHERE): the name ` +
            `holds something other than a table, which no build of this ` +
            `package makes.`,
      );
   }
   return undefined;
}

/**
 * Every reader that may serve from a package's runs: its unversioned slot,
 * and each version the runs name, read as a `scope: package` version and as
 * a `scope: version` one (which it is is the version's setting, and a version
 * published again under the id may have the other). Over-wide on purpose: a
 * reader that does not exist only keeps a table.
 */
/**
 * Every reader the registry says may serve from a package's runs, loaded or
 * not: each unarchived version, read as a `scope: package` version and as a
 * `scope: version` one (which it is is the version's setting, not known
 * without loading it), or the unversioned slot when the package has no
 * version registered. A host-owned version (bound to a host manifest, or
 * bound or built by a host) is none: it serves the host's manifest or live,
 * never this server's runs (environment.ts, the same rule a run's load
 * reads), and its manifest is held by the manifest guard instead.
 * Over-wide on purpose otherwise: a reader that does not exist only keeps a
 * table.
 */
function registeredReadersOf(
   versionRows: readonly {
      versionId: string;
      manifestPath?: string | null;
      hostOwned?: boolean;
   }[],
   unarchived: ReadonlySet<string>,
): ServingReader[] {
   if (versionRows.length === 0) return [{}];
   const hostOwned = new Set(
      versionRows
         .filter((v) => v.manifestPath || v.hostOwned)
         .map((v) => v.versionId),
   );
   return [...unarchived]
      .filter((v) => !hostOwned.has(v))
      .flatMap((v) => [{ versionId: v }, { versionId: v, owned: v }]);
}

function servingReadersOf(runs: Materialization[]): ServingReader[] {
   const readers: ServingReader[] = [{}];
   const versions = new Set(
      runs.map((m) => m.version).filter((v): v is string => v !== null),
   );
   for (const v of versions) {
      readers.push({ versionId: v }, { versionId: v, owned: v });
   }
   return readers;
}

/** A drop of a run's manifest entries; see {@link Reclaimer.dropManifestEntries}. */
type DropManifestEntries = Reclaimer["dropManifestEntries"];

/**
 * Giving back what materializations built: the tables of a deleted run, and
 * of an archived or deleted version, a serving line's superseded extract
 * generations, and finishing at startup a version reclaim a crash cut short.
 * Every drop is best-effort and never drops a table another committed run of
 * the package still references.
 */
export class Reclaimer {
   /**
    * The address leftovers this process has dropped, by environment,
    * package, connection and name ({@link reclaimAddressLeftovers}).
    */
   private readonly sweptLeftovers = new Set<string>();

   constructor(
      private readonly deps: {
         repository: () => RunStore;
         host: MaterializationHost;
         lifecycle: RunLifecycle;
         /**
          * How a sweep drops one run's entries: the service passes its run
          * collaborator, so a spec can hand it a failing drop.
          */
         dropManifestEntries: DropManifestEntries;
         /**
          * Run `fn` under the lock a run's start takes for its active-run
          * check (the package's lock for an unversioned package; the
          * version's, then the package's table lock, for a version), so no
          * run starts while the reclaim decides and drops. Absent: no lock
          * (a spec's).
          */
         withRunLock?: <T>(
            environment: MaterializationEnvironment,
            environmentId: string,
            packageName: string,
            versionId: string | undefined,
            fn: () => Promise<T>,
         ) => Promise<T>;
         /**
          * Run `fn` under the package's table lock (TableClaims), which a
          * version's run start takes for its active-run check. A caller's
          * drop holds it under the package's lock, so no run of any version
          * starts while it decides and drops. Absent: no lock (a spec's).
          */
         withTableLock?: <T>(
            environmentId: string,
            packageName: string,
            fn: () => Promise<T>,
         ) => Promise<T>;
         /**
          * A version reclaim's decision and drops (TableClaims.withDropClaims):
          * `decide` under the package's table lock, its tables then claimed
          * for the drop so no run claims them, and `drop` with no lock held.
          * Absent (a spec's): `decide` under {@link withTableLock}, no claims.
          */
         withDropClaims?: <D, T>(
            environmentId: string,
            packageName: string,
            decide: () => Promise<{ tables: readonly string[]; decided: D }>,
            drop: (decided: D) => Promise<T>,
         ) => Promise<T>;
         /**
          * How long a reclaim of swept runs may go on starting drops
          * ({@link SWEPT_DROP_DEADLINE_MS}).
          */
         sweptDropDeadlineMs?: number;
         /**
          * How long a superseded extract generation stays after the commit
          * that superseded it; absent, the longest query timeout (see
          * {@link Reclaimer.reclaimSupersededGenerations}).
          */
         supersededGraceMs?: number;
         /**
          * Bind the package's loaded copies again from the store
          * (ManifestCommitter.rebindLoadedVersions): after a repair put a
          * table back under its name, which the load, run before the repair,
          * found empty and left unbound. Absent (a spec's): no rebind.
          */
         rebindLoadedVersions?: (
            environmentName: string,
            packageName: string,
         ) => Promise<unknown>;
         /**
          * How long one probe of a destination table may take
          * ({@link DESTINATION_PROBE_TIMEOUT_MS}).
          */
         destinationProbeTimeoutMs?: number;
      },
   ) {}

   private get repository(): RunStore {
      return this.deps.repository();
   }

   /**
    * `fn` under the run lock (`deps.withRunLock`), or bare with none (a
    * spec's).
    */
   private underRunLock<T>(
      environment: MaterializationEnvironment,
      environmentId: string,
      packageName: string,
      versionId: string | undefined,
      fn: () => Promise<T>,
   ): Promise<T> {
      const lock = this.deps.withRunLock;
      return lock
         ? lock(environment, environmentId, packageName, versionId, fn)
         : fn();
   }

   /**
    * `fn` under the package's run lock, then its table lock
    * (`deps.withTableLock`): no run of any version starts meanwhile. Either
    * lock absent (a spec's) is skipped.
    */
   private underPackageLocks<T>(
      environment: MaterializationEnvironment,
      environmentId: string,
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      return this.underRunLock(
         environment,
         environmentId,
         packageName,
         undefined,
         () => this.underTableLock(environmentId, packageName, fn),
      );
   }

   /** `fn` under the package's table lock (`deps.withTableLock`), or bare with none (a spec's). */
   private underTableLock<T>(
      environmentId: string,
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T> {
      const lock = this.deps.withTableLock;
      return lock ? lock(environmentId, packageName, fn) : fn();
   }

   private resolveEnvironmentId(environmentName: string): Promise<string> {
      return resolveEnvironmentId(this.repository, environmentName);
   }

   /**
    * Drop the tables a run wrote before its package's delete or unload
    * aborted it (`targets`: each table whose build started, the one in
    * flight at the abort included, since its write may have committed after
    * the abort), Publisher-named ones only: the caller keeps a table at an
    * author's `name=`, which may have stood before the run wrote it. The
    * run has not committed, so no record names these tables, and once the
    * package goes nothing would reclaim them. Called by the run itself
    * before it settles, so the retire that waits for it finds them gone.
    *
    * Left in place, as every reclaim leaves them: a table any other
    * committed run of the package, of any version, names (in its place, or
    * by its table segment anywhere: a sibling version may serve it), and a
    * table another package has marked since; a table another run of the
    * package is writing now (`inFlightElsewhere`, or an active run's
    * recorded writes), which may hold that run's rows since; and a table a
    * loaded copy of any package is bound to ({@link keepSet}). Nor
    * anything once the run's own record is terminal: it committed before the
    * abort reached it, and its record serves them. Nothing is dropped when the
    * run's own record is gone already (a retire that stopped waiting for
    * it removed the package's records), since what other runs named can no
    * longer be read, nor while a loaded copy cannot say which tables it is
    * bound to. Best-effort: never throws.
    */
   async reclaimRetiredRunTables(request: {
      environment: MaterializationEnvironment;
      environmentName: string;
      environmentId: string;
      packageName: string;
      runId: string;
      targets: WriteTarget[];
      connectionFor: (name: string) => Promise<MalloyConnection | undefined>;
      /**
       * The tables other runs of the package in this process have started
       * writing, which may hold their rows by now: kept.
       */
      inFlightElsewhere?: readonly string[];
   }): Promise<void> {
      return withReclaimReport(
         "retired_runs",
         {
            environmentName: request.environmentName,
            packageName: request.packageName,
            runId: request.runId,
         },
         async () => {
            const { environmentName, environmentId, packageName, runId } =
               request;
            if (request.targets.length === 0) return;
            try {
               const listed =
                  (await readRunHistory(
                     this.repository,
                     environmentId,
                     packageName,
                  )) ?? [];
               const own = listed.find((m) => m.id === runId);
               if (!own) {
                  logger.warn(
                     "Not dropping a retired run's tables: the package's records are gone, so what other runs name cannot be read",
                     { runId, packageName },
                  );
                  return;
               }
               // Committed before the abort reached it: its record names these
               // tables, and serves them.
               if (!isActiveRun(own.status)) {
                  logger.info(
                     "Not dropping a retired run's tables: it committed before it was stopped",
                     { runId, packageName, status: own.status },
                  );
                  return;
               }
               // What another run is writing now (a newer run may have
               // rewritten a table at the same name since this one wrote it),
               // and what a loaded copy is bound to.
               const kept = await this.keepSet(
                  request.environment,
                  environmentId,
                  listed,
                  {
                     references: (other) => other.id !== runId,
                     writer: runId,
                     inFlight: request.inFlightElsewhere,
                  },
               );
               if ("unknownCopy" in kept) {
                  logger.warn(
                     "Not dropping a retired run's tables: a loaded copy or a registered build manifest cannot say which tables it holds",
                     { runId, packageName, copy: kept.unknownCopy },
                  );
                  return;
               }
               const stillReferenced = kept.keep;
               const owed = await this.deps.dropManifestEntries(
                  request.environment,
                  environmentName,
                  packageName,
                  runId,
                  "reclaim",
                  request.targets.map((target) => ({
                     sourceEntityId: target.sourceEntityId,
                     physicalTableName: target.physicalTableName,
                     connectionName: target.connectionName,
                     ...(target.storageDestinationName
                        ? {
                             storageDestinationName:
                                target.storageDestinationName,
                          }
                        : {}),
                  })),
                  stillReferenced,
                  request.connectionFor,
               );
               if (owed.length > 0) {
                  // Still owed: the run's record keeps naming them (its
                  // recorded write targets), and the package's reclaim
                  // tries them again.
                  logger.warn(
                     "A retired run left tables it could not drop; its record still names them, so a later reclaim of the package tries them again",
                     {
                        runId,
                        packageName,
                        tables: owed.map((e) => e.physicalTableName),
                     },
                  );
               }
            } catch (err) {
               logger.warn("Failed to drop a retired run's tables", {
                  runId,
                  packageName,
                  code: errorCodeOf(err),
               });
            }
         },
      );
   }

   /**
    * Give back the tables the package's swept runs wrote ({@link isSweptRun}:
    * the store's open sweep or its lease sweep failed them, mid-run), once
    * its build plan is derived again, by a load or by a run. The sweep drops
    * nothing itself. Decided and dropped under the package's lock and its
    * table lock, so no run of the package starts meanwhile, from a fresh
    * read of the package's runs.
    *
    * Of what a swept auto-run recorded writing ({@link sweptTablesOwed}),
    * each table is dropped through {@link dropManifestEntries}, except:
    * - a table any committed run of the package names, of any version;
    * - a table an active run records writing, or one this process is
    *   writing now (`inFlight`);
    * - a table a loaded copy of any package in the environment is bound to;
    * - a table another package has marked as its own since (the drop's).
    *
    * Nothing is decided while a copy cannot say which tables it is bound
    * to, or while another active run has not recorded what it writes: the
    * next derivation decides. Each swept run then forgets the tables
    * dropped, and keeps the rest recorded for its version's archive.
    * An orchestrated run's tables are its caller's. Best-effort: never throws.
    */
   async reclaimSweptRunTables(request: {
      environmentName: string;
      packageName: string;
      /** The run whose plan derivation asks; it has recorded what it writes. */
      runId?: string;
      /** The tables runs of the package in this process are writing now, read under the locks. */
      inFlight?: () => readonly string[];
      /**
       * Called once the swept runs' repair is done, before their tables are
       * reclaimed: a load's resume of its interrupted runs (run_resume.ts).
       */
      afterRepair?: () => Promise<void>;
   }): Promise<void> {
      const { environmentName, packageName } = request;
      return withReclaimReport(
         "swept",
         { environmentName, packageName },
         async () => {
            if (this.skippedUnderSimulation("swept")) return;
            try {
               const environmentId =
                  await this.resolveEnvironmentId(environmentName);
               // What an interrupted run left part-built is repaired first:
               // a swap cut short is put back, and a statement still running
               // is cancelled before its staging table is dropped.
               await this.repairSweptRuns(
                  environmentName,
                  environmentId,
                  packageName,
                  request,
               );
               await request.afterRepair?.();
               const owing = async () =>
                  (
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? []
                  ).filter((m) => sweptTablesOwed(m).length > 0);
               // Read before the locks: nearly always, nothing is owed.
               const before = await owing();
               if (before.length === 0) return;
               const environment = await this.deps.host.getEnvironment(
                  parseEnvironmentName(environmentName),
                  false,
               );
               // Resolved outside the locks: resolving may load the package,
               // which takes the package's lock.
               const resolvers = new Map<
                  string | null,
                  (name: string) => Promise<MalloyConnection | undefined>
               >();
               for (const version of new Set(before.map((m) => m.version))) {
                  resolvers.set(
                     version,
                     await this.connectionResolverFor(
                        environment,
                        packageName,
                        version,
                     ),
                  );
               }
               await this.underPackageLocks(
                  environment,
                  environmentId,
                  packageName,
                  () =>
                     this.dropSweptRunTables(
                        environment,
                        environmentName,
                        environmentId,
                        packageName,
                        resolvers,
                        request,
                     ),
               );
            } catch (err) {
               logger.warn("Failed to reclaim the tables of swept runs", {
                  environmentName,
                  packageName,
                  code: errorCodeOf(err),
               });
            }
         },
      );
   }

   /**
    * Repair what each swept run of the package left open in its warehouse
    * (target_repair.ts), and mark a run whose every target is settled, so it
    * is not read again. A run whose repair is owed is tried again at the
    * next load or run. Under the package's locks, as the swept drops are, so
    * no run of the package starts a swap meanwhile; a table a run of the
    * package is writing (another active run's, or `inFlight`) is left to
    * that run.
    *
    * A run whose repair put a table back under a served name is marked only
    * after the package's loaded copies are bound again (outside the locks,
    * as a rebind takes the package's lock), under the locks a second time:
    * its mark then means the name answers from the table, not live. A
    * rebind that fails leaves it unmarked; the next load binds afresh and
    * finds its targets settled.
    */
   private async repairSweptRuns(
      environmentName: string,
      environmentId: string,
      packageName: string,
      request: { runId?: string; inFlight?: () => readonly string[] },
   ): Promise<void> {
      const listed =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      const owing: Materialization[] = [];
      // Left nothing open: marked under the locks, as the swept drops
      // rewrite the same run's metadata there.
      const closed: Materialization[] = [];
      for (const m of listed) {
         if (!isSweptRun(m) || !owesTargetRepair(m)) continue;
         // Read first: nearly always, a swept run left nothing open. A
         // store that cannot say is asked again at the next load or run.
         let targets: Awaited<
            ReturnType<typeof this.repository.listMaterializationTargets>
         > = [];
         try {
            targets = await this.repository.listMaterializationTargets(m.id);
         } catch {
            continue;
         }
         (targets.some(isOpenTarget) ? owing : closed).push(m);
      }
      if (owing.length === 0 && closed.length === 0) return;
      const environment = await this.deps.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      // Resolved outside the locks: resolving may load the package, which
      // takes the package's lock.
      const resolvers = new Map<
         string | null,
         (name: string) => Promise<MalloyConnection | undefined>
      >();
      for (const version of new Set(owing.map((m) => m.version))) {
         resolvers.set(
            version,
            await this.connectionResolverFor(environment, packageName, version),
         );
      }
      // Runs whose repair put a table back under a served name: marked once
      // the package is bound again, below.
      const rebindFirst: Materialization[] = [];
      // Any repair that put a name back, its run still owing or not.
      let settledAny = false;
      await this.underPackageLocks(
         environment,
         environmentId,
         packageName,
         async () => {
            const now =
               (await readRunHistory(
                  this.repository,
                  environmentId,
                  packageName,
               )) ?? [];
            const inFlight = new Set([
               ...activeWrites(now, request.runId),
               ...(request.inFlight?.() ?? []),
            ]);
            for (const m of closed) await this.markTargetsRepaired(m.id);
            const committed = this.committedBuildOf(environment, now);
            for (const m of owing) {
               let settledName = false;
               const repaired = await repairInterruptedRun({
                  run: m,
                  store: this.repository,
                  connectionFor: resolvers.get(m.version)!,
                  committed,
                  inFlight,
                  onSettledName: () => {
                     settledName = true;
                     settledAny = true;
                  },
                  onWritable: (table, connection, fn) =>
                     onWritableConnection(
                        environment,
                        table.connectionName,
                        table.physicalTableName,
                        connection,
                        fn,
                     ),
               });
               // Marked once nothing of it is open, settled now or left
               // open by nothing, so no later load reads its targets again;
               // one still owing is read again by the next load. One that
               // put a name back waits for the rebind.
               if (repaired === "owed") continue;
               if (settledName) rebindFirst.push(m);
               else await this.markTargetsRepaired(m.id);
            }
         },
      );
      if (!settledAny) return;
      // A repair put a table back under a name the package's load found
      // empty: that table waits on the load's unread retry, whose backoff
      // may give up first. Bound again now, outside the locks, as a rebind
      // takes the package's lock; only when a served name changed.
      const rebind = this.deps.rebindLoadedVersions;
      if (rebind) {
         try {
            await rebind(environmentName, packageName);
         } catch (err) {
            logger.warn("Could not rebind a package after repairing its run", {
               environmentName,
               packageName,
               code: errorCodeOf(err),
            });
            return;
         }
      }
      if (rebindFirst.length === 0) return;
      // Marked under the locks, as the swept drops rewrite the same
      // metadata there; no warehouse statement runs under them.
      await this.underPackageLocks(
         environment,
         environmentId,
         packageName,
         async () => {
            for (const m of rebindFirst) await this.markTargetsRepaired(m.id);
         },
      );
   }

   /**
    * Mark swept run `runId` as owing no repair of its targets, so no later
    * load or run reads them again. Under the package's locks: the swept
    * drops rewrite the same metadata there. Best-effort: unmarked, it is
    * read again and answers the same.
    */
   private async markTargetsRepaired(runId: string): Promise<void> {
      try {
         const current = await this.repository.getMaterializationById(runId);
         if (!current) return;
         await this.repository.updateMaterialization(runId, {
            metadata: {
               ...(current.metadata ?? {}),
               [TARGETS_REPAIRED_KEY]: true,
            },
         });
      } catch (err) {
         logger.debug("Could not mark a swept run's targets repaired", {
            code: errorCodeOf(err),
         });
      }
   }

   /**
    * Whether a committed manifest names a target's own build (its table at
    * its address and generation): a committed run of this store, or a
    * manifest a host registered. `unknown` when the registered manifests
    * cannot be read.
    */
   committedBuildOf(
      environment: MaterializationEnvironment,
      listed: readonly Materialization[],
   ): (target: CommittedBuild) => Promise<boolean | "unknown"> {
      const names = (
         target: CommittedBuild,
         entry: Pick<
            ManifestEntry,
            | "physicalTableName"
            | "builtAddress"
            | "sourceEntityId"
            | "generation"
         >,
      ) =>
         entry.physicalTableName === target.physicalTableName &&
         (entry.builtAddress ?? entry.sourceEntityId) === target.address &&
         entry.generation === target.generation;
      return async (target: CommittedBuild) => {
         // A committed run of this store names its own attempt: when the
         // query names one, only that run's commit counts.
         if (
            listed.some(
               (m) =>
                  m.status === "MANIFEST_FILE_READY" &&
                  (target.run === undefined || m.id === target.run) &&
                  Object.values(m.manifest?.entries ?? {}).some((e) =>
                     names(target, e),
                  ),
            )
         ) {
            return true;
         }
         const registered = await this.registeredManifestEntries(environment);
         if ("unreadable" in registered) return "unknown";
         // A stored table a host committed is in its manifest's database
         // entries; an extract's, in its destination entries. An entry
         // keyed by the host's own id, with no builtAddress, matches no
         // content address, so it proves nothing either way.
         const named =
            registered.builds.some(
               (b) =>
                  b.physicalTableName === target.physicalTableName &&
                  b.address === target.address &&
                  b.generation === target.generation,
            ) || registered.entries.some((e) => names(target, e));
         // A host's manifest does not say which attempt it committed. One
         // naming this build is taken as committing the build at the name:
         // another attempt at the same generation (a re-send that rebuilt it
         // over a rebuilt upstream) is the same build's SQL, complete, so
         // the older copy is dropped rather than kept, owed, for good.
         return named;
      };
   }

   /** {@link reclaimSweptRunTables}'s decision and drops, under its locks. */
   private async dropSweptRunTables(
      environment: MaterializationEnvironment,
      environmentName: string,
      environmentId: string,
      packageName: string,
      resolvers: ReadonlyMap<
         string | null,
         (name: string) => Promise<MalloyConnection | undefined>
      >,
      request: { runId?: string; inFlight?: () => readonly string[] },
   ): Promise<void> {
      const listed =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      const swept = listed.filter(
         (m) => sweptTablesOwed(m).length > 0 && resolvers.has(m.version),
      );
      if (swept.length === 0) return;
      const active = listed.filter((m) => isActiveRun(m.status));
      const writing = (m: Materialization) => [
         ...tableNamesIn(m.metadata, WRITES_TABLES_KEY),
         ...writeTargetsIn(m.metadata ?? null).map((t) => t.physicalTableName),
      ];
      // A run that has not recorded its tables may be about to write any.
      const unrecorded = active.find(
         (m) => m.id !== request.runId && writing(m).length === 0,
      );
      if (unrecorded) {
         logger.info(
            "Keeping the tables of swept runs: another run of the package has not recorded what it writes",
            { packageName, activeRunId: unrecorded.id },
         );
         return;
      }
      const sweptIds = new Set(swept.map((m) => m.id));
      // What a loaded copy serves: a host's manifest, an extract generation.
      const kept = await this.keepSet(environment, environmentId, listed, {
         references: (other) => !sweptIds.has(other.id),
         inFlight: request.inFlight?.() ?? [],
      });
      if ("unknownCopy" in kept) {
         logger.warn(
            "Keeping the tables of swept runs: a loaded copy or a registered build manifest cannot say which tables it holds",
            { packageName, copy: kept.unknownCopy },
         );
         return;
      }
      const stillReferenced = kept.keep;
      // Past the deadline no drop starts; the one running is awaited.
      const deadline = new AbortController();
      const timer = setTimeout(() => {
         deadline.abort();
         logger.warn(
            "Reclaiming the tables of swept runs reached its deadline: no further drop starts, and the package's locks are held until the drop running settles",
            { code: SWEPT_DROP_TIMED_OUT_CODE },
         );
      }, this.deps.sweptDropDeadlineMs ?? SWEPT_DROP_DEADLINE_MS);
      (timer as { unref?: () => void }).unref?.();
      try {
         for (const m of swept) {
            if (deadline.signal.aborted) return;
            try {
               await this.dropOneSweptRun(
                  environment,
                  environmentName,
                  packageName,
                  m,
                  stillReferenced,
                  resolvers.get(m.version)!,
                  deadline.signal,
               );
            } catch (err) {
               logger.warn("Failed to reclaim the tables of a swept run", {
                  runId: m.id,
                  packageName,
                  code: errorCodeOf(err),
               });
            }
         }
      } finally {
         clearTimeout(timer);
      }
   }

   /**
    * Drop what swept run `m` owes, then record what it decided: a table
    * dropped is forgotten; every other one stays recorded, for a later
    * reclaim (its version's archive) once nothing keeps it. The run stops
    * owing ({@link SWEPT_RECLAIMED_KEY}) unless a drop failed, which the
    * next derivation tries again. A run deleted meanwhile is left alone.
    */
   private async dropOneSweptRun(
      environment: MaterializationEnvironment,
      environmentName: string,
      packageName: string,
      m: Materialization,
      stillReferenced: Set<string>,
      connectionFor: (name: string) => Promise<MalloyConnection | undefined>,
      deadline: AbortSignal,
   ): Promise<void> {
      const owes = sweptTablesOwed(m);
      const skipped: ManifestEntry[] = [];
      const owed = await this.deps.dropManifestEntries(
         environment,
         environmentName,
         packageName,
         m.id,
         "reclaim",
         owes.map((target) => ({
            sourceEntityId: target.sourceEntityId,
            physicalTableName: target.physicalTableName,
            connectionName: target.connectionName,
            ...(target.storageDestinationName
               ? { storageDestinationName: target.storageDestinationName }
               : {}),
         })),
         stillReferenced,
         connectionFor,
         skipped,
         false,
         deadline,
      );
      const left = new Set([...owed, ...skipped].map(recordedTableKey));
      const dropped = new Set(
         owes.map(recordedTableKey).filter((key) => !left.has(key)),
      );
      const current = await this.repository.getMaterializationById(m.id);
      if (!current) return;
      const targets = writeTargetsIn(current.metadata ?? null);
      const kept = targets.filter((t) => !dropped.has(recordedTableKey(t)));
      // A dropped table is forgotten, its generation is not: a standalone
      // run's minter still mints past the number it was written at.
      const metadata = withWriteTargets(
         withForgottenGenerations(
            current.metadata ?? null,
            targets.filter((t) => dropped.has(recordedTableKey(t))),
         ),
         kept,
      );
      if (owed.length === 0) metadata[SWEPT_RECLAIMED_KEY] = true;
      await this.repository.updateMaterialization(m.id, { metadata });
      if (owed.length > 0 && !deadline.aborted) {
         logger.warn("A swept run left tables it could not drop", {
            runId: m.id,
            packageName,
            tables: owed.map((e) => e.physicalTableName),
         });
      }
   }

   /**
    * How to reach the connection a run's table was built on. Through the
    * package the build used: its unversioned slot, or its version when that is
    * loaded. A version that is not loaded is never loaded for a drop: its
    * package-local `duckdb` is an in-memory database that went with its
    * unload (undefined: nothing to drop there), and every other connection
    * is the environment's.
    */
   private async connectionResolverFor(
      environment: MaterializationEnvironment,
      packageName: string,
      version: string | null,
   ): Promise<(name: string) => Promise<MalloyConnection | undefined>> {
      const pkg =
         version !== null
            ? environment.peekVersion(packageName, version)
            : await environment.getPackage(
                 parsePackageName(packageName),
                 false,
              );
      return resolverThrough(environment, pkg);
   }

   /**
    * A caller's drop of one database-tier table a materialization of the
    * package built on `connection` (`drop-materialized-table`; one the
    * package reaches, resolved by the caller outside every lock, since
    * resolving may load the package). The guards are
    * {@link dropRecordedTable}'s. Then, at the table's site:
    *
    * - The package's: a table marked as another package's, or a view
    *   Publisher did not make or another package's, is
    *   `TABLE_OWNED_ELSEWHERE`. A table with no mark is dropped only when
    *   `materializationId` names the committed run that built exactly this
    *   table on this connection; otherwise, or when the probe fails or the
    *   dialect cannot be asked, `TABLE_OWNERSHIP_UNVERIFIED`. So is a table
    *   outside the schemas a managed connection's builds write.
    * - No table at the name: "absent" when a terminal run of the package
    *   records the table on this connection (a retried drop), else
    *   `TableNotFoundError`: nothing proves it was ever the package's.
    *
    * Then the table is dropped through the database tier, quoted as the
    * build quoted it, with the staging and backup copies a crash can leave
    * when a record names its source; counted (occasion `caller`) and
    * logged; and its incremental boundary forgotten.
    */
   async dropConnectionTable(request: {
      environment: MaterializationEnvironment;
      environmentName: string;
      environmentId: string;
      packageName: string;
      connectionName: string;
      connection: MalloyConnection;
      physicalTableName: string;
      materializationId?: string;
   }): Promise<"dropped" | "absent"> {
      const { connectionName, physicalTableName } = request;
      const identity = leafKey(physicalTableName);
      return this.dropRecordedTable(request, {
         where: `'${physicalTableName}' on connection '${connectionName}'`,
         // A name does not say where it is: by table segment, in any place.
         names: (name) => leafKey(name) === identity,
         recordsHere: (e) =>
            !isIngestedTable(e) &&
            !entryDestination(e) &&
            e.connectionName === connectionName &&
            e.physicalTableName === physicalTableName,
         kinds: ["boundTableNames", "boundStorageTableNames"],
         archivedRunsHold: true,
         // A managed DuckLake connection's serve attach is read-only: its
         // tables are probed and dropped on a read-write session, as they
         // were built.
         drop: (evidence) =>
            onWritableConnection(
               request.environment,
               connectionName,
               physicalTableName,
               request.connection,
               (connection) =>
                  this.probeAndDrop(
                     { ...request, connection },
                     {
                        ...evidence,
                        recorded: evidence.recorded ?? evidence.written,
                     },
                  ),
            ).catch((err: unknown) => {
               if (!(err instanceof OutsideManagedSchemasError)) throw err;
               throw new MaterializedTableDropRefusedError(
                  "TABLE_OWNERSHIP_UNVERIFIED",
                  `Table '${physicalTableName}' on connection ` +
                     `'${connectionName}' is not dropped ` +
                     `(TABLE_OWNERSHIP_UNVERIFIED): ${err.message}`,
               );
            }),
      });
   }

   /**
    * A caller's drop of one table a run of the package built in storage
    * destination `destinationName` (`drop-storage-materialized-table`: an
    * extract's generation table). The guards are {@link dropRecordedTable}'s,
    * where a committed run of an archived or deleted version does not hold
    * the table, so the runs of archived versions in an incremental chain do
    * not block a host's drop (docs/extracts.md). Then the table is dropped (a drop of
    * one already gone succeeds), with the backup copy a crash can leave,
    * when a committed run's manifest of the package records it in this
    * destination. A table only a failed run's recorded writes name is not
    * proven the package's: that answers "absent" when the table is already
    * gone (a retried drop), read on a read-only session, and
    * `TableNotFoundError` when it is there or may be; as does a table no
    * record names.
    */
   async dropDestinationTable(request: {
      environment: MaterializationEnvironment;
      environmentId: string;
      packageName: string;
      destinationName: string;
      physicalTableName: string;
      materializationId?: string;
   }): Promise<"dropped" | "absent"> {
      const { destinationName, physicalTableName, packageName } = request;
      const headOf = headTableAddress(physicalTableName);
      if (headOf !== undefined) return this.dropOrphanHead(request, headOf);
      const where = `'${physicalTableName}' in destination '${destinationName}'`;
      const sameTable = (name: string) =>
         mayBeSameTable(name, physicalTableName);
      return this.dropRecordedTable(request, {
         where,
         names: sameTable,
         place: (e) => entryDestination(e) === destinationName,
         // An ingest's table, in a schema of its own, does not prove this bare name the package's.
         recordsHere: (e) =>
            !isIngestedTable(e) &&
            entryDestination(e) === destinationName &&
            !!e.physicalTableName &&
            sameTable(e.physicalTableName),
         kinds: ["boundStorageTableNames", "boundTableNames"],
         archivedRunsHold: false,
         drop: async ({ recorded, written }) => {
            const notFound = () =>
               new TableNotFoundError(
                  `Table ${where} is not dropped (TABLE_NOT_FOUND): no run record of package ${packageName} records it there, so nothing proves it is this package's.`,
               );
            if (!recorded) {
               // A failed run's recorded write proves only a retry: the
               // table already gone answers as dropped. A table that is
               // there, or may be, needs a committed run's record.
               if (!written) throw notFound();
               const exists = await destinationTableExists(
                  {
                     destinationFor: (name) =>
                        destinationForCleanup(request.environment, name),
                     get environmentPath() {
                        return request.environment.getEnvironmentPath();
                     },
                  },
                  destinationName,
                  physicalTableName,
                  async (site, name) =>
                     capabilitiesOf(site.dialect).catalogHidesTables
                        ? undefined
                        : tableExistsAt(site, name),
                  this.deps.destinationProbeTimeoutMs,
               );
               if (exists === false) return "absent";
               throw notFound();
            }
            const dropped = await reclaimStorageTable(
               request.environment,
               destinationName,
               { physicalTableName, leftoversOf: recorded.sourceEntityId },
               "caller",
               request.materializationId,
            );
            if (!dropped) {
               throw new Error(
                  `Table ${where} could not be dropped; retry the drop.`,
               );
            }
            return "dropped";
         },
      });
   }

   /**
    * A caller's drop of an extract's head table (`<address>__head`), once no
    * generation table of `address` is left in the destination:
    * `TABLE_IN_USE` while one is. No run records a head table, so it is the
    * package's when its mark names the package, or, carrying no mark (an
    * earlier release's), when a run of the package, failed or not, records a
    * generation of the address there; `TableNotFoundError` otherwise, as for a
    * mark this release cannot read. Read
    * in the drop's own transaction, which first updates the head's row as a
    * build's claim does: a build of the address on any server that commits
    * meanwhile makes the drop conflict and check again, and one that commits
    * after it fails, to be built again.
    */
   private async dropOrphanHead(
      request: Parameters<Reclaimer["dropDestinationTable"]>[0],
      address: string,
   ): Promise<"dropped" | "absent"> {
      const { environment, destinationName, physicalTableName, packageName } =
         request;
      const where = `'${physicalTableName}' in destination '${destinationName}'`;
      const generationOf = (table: string | undefined) =>
         tableGeneration(table && leafKey(table), leafKey(address));
      return this.dropRecordedTable(request, {
         where,
         names: (name) => mayBeSameTable(name, physicalTableName),
         place: (e) => entryDestination(e) === destinationName,
         recordsHere: (e) =>
            !isIngestedTable(e) &&
            entryDestination(e) === destinationName &&
            generationOf(e.physicalTableName) !== undefined,
         kinds: ["boundStorageTableNames", "boundTableNames"],
         archivedRunsHold: false,
         drop: async ({ recorded, written }) => {
            const notFound = () =>
               new TableNotFoundError(
                  `Table ${where} is not dropped (TABLE_NOT_FOUND): nothing proves it is this package's. It is when it carries package ${packageName}'s mark or, with no mark at all, when a run record of the package names a generation of its address there.`,
               );
            const owner = packageOwner(
               environment.getEnvironmentName(),
               packageName,
            );
            let absent = false;
            const check = async (session: DuckDBConnection) => {
               const schema = destinationSchemaOf(
                  environment.getStorageDestination(destinationName),
               );
               const tables = await tablesOfAddress(
                  session,
                  destinationName,
                  schema,
                  address,
               );
               const head = tables.find((t) =>
                  mayBeSameTable(String(t.name), physicalTableName),
               );
               absent = head === undefined;
               if (head === undefined) {
                  if (!recorded && !written) throw notFound();
                  return;
               }
               const ours = startsAsOwnedTableMark(head.comment)
                  ? parseOwnedTableComment(head.comment) === owner
                  : recorded;
               if (!ours) throw notFound();
               const left = tables.find(
                  (t) => generationOf(String(t.name)) !== undefined,
               );
               if (left) {
                  throw new MaterializedTableDropRefusedError(
                     "TABLE_IN_USE",
                     `Table ${where} is not dropped (TABLE_IN_USE): generation table '${String(left.name)}' of its address is still there, and the address's builds use the head table. Drop every generation of the address first.`,
                  );
               }
               await session.runSQL(
                  touchHeadSql(
                     quoted(destinationName, schema, String(head.name)),
                  ),
               );
            };
            const dropped = await reclaimStorageTable(
               environment,
               destinationName,
               { physicalTableName, check },
               "caller",
               request.materializationId,
            );
            if (!dropped) {
               throw new Error(
                  `Table ${where} could not be dropped; retry the drop.`,
               );
            }
            return absent ? "absent" : "dropped";
         },
      });
   }

   /**
    * The one caller drop: the guards every {@link DropSite} shares, decided
    * and the table dropped under the package's run lock and its table lock
    * (so no run of any version starts) and then the name's owned-name lock
    * (so no `name=` build claims it), in the run lock order (run/README.md),
    * the last taken only when free: while a build (of any package) holds it,
    * the drop is refused at once (`MaterializationConflictError`), so it
    * never holds the package's locks for the length of that build,
    * from a fresh read of the package's runs. It refuses rather than skips,
    * and says why: unlike a reclaim, nothing in Publisher's records asked
    * for this drop.
    *
    * 1. No run of the package is active: `MaterializationConflictError`.
    *    `materializationId`, when given, names a run of the package:
    *    `MaterializationNotFoundError` otherwise.
    * 2. Not in use (`TABLE_IN_USE`): no committed run of the package other
    *    than `materializationId`'s names the table (of an archived or
    *    deleted version too, where the site's `archivedRunsHold`); the run
    *    `materializationId` names is not the newest any version or the
    *    package reads; and no loaded copy of any package in the environment
    *    is bound to it, in a database or a storage destination, the bound
    *    names every reclaim keeps ({@link boundCopies}). A copy that cannot
    *    say what it is bound to refuses every drop.
    * 3. Not a build's staging or backup copy of a table a run records
    *    (`InvalidArgumentError`): it is dropped with its table.
    * 4. Not named by a registered manifest (`TABLE_IN_USE`): no build
    *    manifest a registered version (loaded or not; an archived one only
    *    where the site's `archivedRunsHold`) or an unversioned package of any
    *    package in the environment binds names it, as its bytes read now
    *    ({@link assertNoRegisteredManifest}). One that cannot be read refuses.
    *
    * Every `TABLE_IN_USE` with one holder names it (`heldBy`).
    *
    * Then the site drops it, handed what the records say: whether the run
    * `materializationId` names records it here, and the entry of a terminal
    * run that does. A table already gone that a record names answers as a
    * drop (retry-safe); one nothing proves the package's is
    * `TableNotFoundError`.
    */
   private async dropRecordedTable(
      request: {
         environment: MaterializationEnvironment;
         environmentId: string;
         packageName: string;
         physicalTableName: string;
         materializationId?: string;
      },
      site: DropSite,
   ): Promise<"dropped" | "absent"> {
      refuseUnderSimulation("dropping a materialized table");
      const { environment, environmentId, packageName, physicalTableName } =
         request;
      // Read over the network, so before the locks: checked under them
      // against the registry as it then stands.
      const manifests = await this.readRegisteredManifests(environment, site);
      return this.underPackageLocks(
         environment,
         environmentId,
         packageName,
         () =>
            // Refused, never waited for, while a build holds the name:
            // a wait here would hold the package's locks for that build.
            withOwnedNameLockOrRefuse(
               physicalTableName,
               () =>
                  new MaterializationConflictError(
                     `A build of a table named ${leafKey(physicalTableName)} is running; drop the table once it settles.`,
                  ),
               async () => {
                  const runs =
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? [];
                  const evidence = await this.assertDroppable(
                     request,
                     site,
                     runs,
                  );
                  // A loaded copy's binding: read after the records, under the
                  // lock no run's start or commit passes.
                  await this.assertNotBound(request, site);
                  await this.assertNoRegisteredManifest(
                     request,
                     site,
                     manifests,
                  );
                  return site.drop(evidence);
               },
            ),
      );
   }

   /**
    * Guards 1 to 3 of {@link dropRecordedTable} on the package's runs.
    * Returns what the records say about the table: whether the run
    * `materializationId` names records it at the site, and the entry of a
    * terminal run that does.
    */
   private async assertDroppable(
      request: {
         environment: MaterializationEnvironment;
         environmentId: string;
         packageName: string;
         physicalTableName: string;
         materializationId?: string;
      },
      site: DropSite,
      runs: Materialization[],
   ): Promise<DropEvidence> {
      const {
         environment,
         environmentId,
         packageName,
         physicalTableName,
         materializationId,
      } = request;
      const active = runs.find((m) => isActiveRun(m.status));
      if (active) {
         throw new MaterializationConflictError(
            `Run ${active.id} of package ${packageName} is ${active.status}; ` +
               `drop the table once it settles.`,
         );
      }
      const named =
         materializationId === undefined
            ? undefined
            : runs.find((m) => m.id === materializationId);
      if (materializationId !== undefined && !named) {
         throw new MaterializationNotFoundError(
            `Materialization ${materializationId} not found for package ${packageName}`,
         );
      }
      const inUse = (why: string, run: Materialization) => {
         const versionId = run.version ?? undefined;
         return new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table ${site.where} is not dropped (TABLE_IN_USE): ${why}. ` +
               `Delete or replace that run first.`,
            {
               packageName,
               ...(versionId !== undefined ? { versionId } : {}),
               loaded: isLoadedCopy(environment, packageName, versionId),
               via: "run",
            },
         );
      };
      const atSite = (e: { physicalTableName: string } & ManifestEntryPlace) =>
         namesAtSite(site, e);
      const entriesOf = (m: Materialization) =>
         Object.values(m.manifest?.entries ?? {});
      const versionRows = (
         await this.repository.listVersionsByEnvironment(environmentId)
      ).filter((v) => v.packageName === packageName);
      // The registered versions in service (not archived or deleted).
      const unarchived = new Set(
         versionRows.filter((v) => !v.archivedAt).map((v) => v.versionId),
      );
      // The versions whose runs hold the table, when an archived or deleted
      // version's do not. A run of no version is the package's own, and holds.
      const loaded = site.archivedRunsHold ? undefined : unarchived;
      const holding = runs.find(
         (m) =>
            m.id !== materializationId &&
            m.status === "MANIFEST_FILE_READY" &&
            (loaded === undefined ||
               m.version === null ||
               loaded.has(m.version)) &&
            entriesOf(m).some(atSite),
      );
      if (holding) {
         throw inUse(
            `committed run ${holding.id} of the package names a table ` +
               `'${physicalTableName}'`,
            holding,
         );
      }
      // Whatever version ran it, a run holds the table while a registered
      // reader would serve it as its newest run, loaded or not: a version
      // binds its newest serving run from the store when it next loads, and
      // a `scope: package` version reads an archived version's runs. The
      // readers come from the registry, not the runs: an unarchived version
      // with no run of its own still reads the package's.
      for (const reader of registeredReadersOf(versionRows, unarchived)) {
         const served = newestServingRun(runs, reader);
         if (
            !served ||
            served.id === materializationId ||
            !entriesOf(served).some(atSite)
         ) {
            continue;
         }
         const { versionId } = reader;
         throw new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table ${site.where} is not dropped (TABLE_IN_USE): ` +
               `${versionId !== undefined ? `version ${versionId} of the package` : "the package"} ` +
               `serves run ${served.id}, which names it, as its newest run ` +
               `(${isLoadedCopy(environment, packageName, versionId) ? "loaded" : "not loaded"}). ` +
               `Archive or delete that version, or build it again, first.`,
            {
               packageName,
               ...(versionId !== undefined ? { versionId } : {}),
               loaded: isLoadedCopy(environment, packageName, versionId),
               via: "run",
            },
         );
      }
      if (
         named?.status === "MANIFEST_FILE_READY" &&
         entriesOf(named).some(atSite) &&
         servingReadersOf(runs).some(
            (reader) => newestServingRun(runs, reader)?.id === named.id,
         )
      ) {
         throw inUse(
            `run ${named.id} is the newest run the package or one of its ` +
               `versions serves from`,
            named,
         );
      }
      // A build's staging or backup copy goes with its table (its leftovers),
      // never alone: a backup carries its table's mark, and the next build
      // restores it. Matched as the site matches the table, so a copy
      // reached under another container or case is still the copy.
      const copyOf = runs
         .flatMap((m) => reclaimableEntries(m))
         .find(
            (e) =>
               !!e.physicalTableName &&
               [
                  ...stagingNamesOf(
                     e.physicalTableName,
                     e.sourceEntityId,
                     isGeneration(e.generation) ? e.generation : undefined,
                  ),
                  backupNameOf(e.physicalTableName, e.sourceEntityId),
               ].some((name) => atSite({ ...e, physicalTableName: name })),
         );
      if (copyOf) {
         throw new InvalidArgumentError(
            `Table '${physicalTableName}' is the staging or backup copy of ` +
               `'${copyOf.physicalTableName}', and is dropped with it: drop ` +
               `'${copyOf.physicalTableName}' instead.`,
         );
      }
      // Recorded by a terminal run's manifest entry (none is active here),
      // the named run's first; else only by a run's recorded writes.
      const ordered = named
         ? [named, ...runs.filter((m) => m !== named)]
         : runs;
      const recorded = ordered
         .flatMap((m) => Object.values(m.manifest?.entries ?? {}))
         .find(site.recordsHere);
      const written = recorded
         ? undefined
         : ordered.flatMap((m) => reclaimableEntries(m)).find(site.recordsHere);
      return {
         namedRecordsIt:
            named !== undefined &&
            named.status === "MANIFEST_FILE_READY" &&
            // What it built: an entry a reclaim left to try again may only
            // be a write the run recorded, and has no `realization`.
            entriesOf(named).some(
               (e) => e.realization !== undefined && site.recordsHere(e),
            ),
         ...(recorded ? { recorded } : {}),
         ...(written ? { written } : {}),
      };
   }

   /**
    * Guard 2's bindings: no loaded copy of any package in the environment
    * (its unversioned slot or a loaded version) is bound to a table the
    * site may name, in either binding kind. An over-wide match only
    * refuses.
    */
   private async assertNotBound(
      request: {
         environment: MaterializationEnvironment;
         environmentId: string;
      },
      site: DropSite,
   ): Promise<void> {
      const copies = await this.boundCopies(
         request.environment,
         request.environmentId,
         site.kinds,
      );
      const unknown = copies.find((c) => c.names === undefined);
      if (unknown) {
         throw unknownBindings(
            `Table ${site.where}`,
            unknown.label,
            unknown.kind,
            boundHolder(unknown),
         );
      }
      const bound = copies.find((c) => c.names!.some(site.names));
      if (bound) {
         throw new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table ${site.where} is not dropped (TABLE_IN_USE): ${bound.label} ` +
               `is bound to it and may be serving it. Rebind it (build ` +
               `again, or delete the run it serves) first.`,
            boundHolder(bound),
         );
      }
   }

   /**
    * Guard 4's reads, made before {@link dropRecordedTable} takes its locks,
    * since they go over the network: the current bytes of every registered
    * manifest that holds a table at the site ({@link holdingManifests}),
    * loaded or not, since they are what the next load or rebind binds. Read
    * in parallel, each location once. A read that fails is kept as its
    * error, which refuses the drop.
    */
   private async readRegisteredManifests(
      environment: MaterializationEnvironment,
      site: DropSite,
      /** The registry as already listed: not listed again. */
      listed?: readonly RegisteredManifest[],
   ): Promise<RegisteredManifestsRead> {
      const port = environment as Partial<MaterializationEnvironment>;
      if (
         typeof port.registeredManifests !== "function" ||
         typeof port.readRegisteredManifest !== "function"
      ) {
         return { unknown: true };
      }
      const readManifest = port.readRegisteredManifest.bind(environment);
      let holders: RegisteredManifest[];
      try {
         holders = holdingManifests(
            listed ?? (await port.registeredManifests.call(environment)),
            site,
         );
      } catch {
         // Listed again under the locks, where a failure refuses the drop.
         return { read: [] };
      }
      // Each location once, at most REGISTERED_MANIFEST_READS at a time.
      type Fetched = Awaited<ReturnType<typeof readManifest>>;
      const locations = [
         ...new Set(
            holders
               .filter((h) => h.unreadable === undefined)
               .map((h) => h.manifestLocation),
         ),
      ];
      const fetched = new Map<
         string,
         { manifest: Fetched } | { error: unknown }
      >();
      let next = 0;
      await Promise.all(
         Array.from(
            { length: Math.min(REGISTERED_MANIFEST_READS, locations.length) },
            async () => {
               while (next < locations.length) {
                  const location = locations[next++];
                  try {
                     fetched.set(location, {
                        manifest: await readManifest(location),
                     });
                  } catch (error) {
                     fetched.set(location, { error });
                  }
               }
            },
         ),
      );
      const read = holders.map((holder): RegisteredManifestRead => {
         if (holder.unreadable !== undefined) {
            return { holder, error: holder.unreadable };
         }
         const result = fetched.get(holder.manifestLocation)!;
         if ("error" in result) {
            return {
               holder,
               error: errMessage(result.error),
               // Nothing usable is there: a retry fails the same way.
               permanent: result.error instanceof ManifestUnusableError,
            };
         }
         {
            const { tableNameManifest, extractEntries } = result.manifest;
            return {
               holder,
               entries: [
                  ...Object.values(tableNameManifest).map((e) => ({
                     physicalTableName: e.tableName,
                     connectionName: e.connectionName,
                  })),
                  ...Object.values(extractEntries).map((e) => ({
                     physicalTableName: e.physicalTableName,
                     connectionName: e.connectionName,
                     storageDestinationName: entryDestination(e),
                  })),
               ],
            };
         }
      });
      return { read };
   }

   /**
    * Guard 4 of {@link dropRecordedTable}, under its locks: no registered
    * manifest that holds a table at the site, of any package in the
    * environment, names the table, as its bytes read before the locks
    * (`before`). The registry is listed again first: a manifest placed,
    * rebound, archived or unarchived since those reads refuses the drop, as
    * does a manifest that could not be read, or an environment that cannot
    * list them. A bind that arrives after this check is the host's to order
    * (it serializes its placements and drops for a package).
    */
   private async assertNoRegisteredManifest(
      request: { environment: MaterializationEnvironment },
      site: DropSite,
      before: RegisteredManifestsRead,
   ): Promise<void> {
      const refuse = (why: string, holder?: RegisteredManifest) =>
         new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table ${site.where} is not dropped (TABLE_IN_USE): ${why}`,
            holder ? manifestHolder(holder) : undefined,
         );
      if (before.unknown) {
         throw refuse(
            "this server cannot list the build manifests its registered " +
               "versions bind (its environment does not implement " +
               "registeredManifests), so one may name it.",
         );
      }
      let now: RegisteredManifest[];
      try {
         now = holdingManifests(
            await request.environment.registeredManifests(),
            site,
         );
      } catch (error) {
         throw refuse(
            `the build manifests registered on this server could not be ` +
               `listed (${errMessage(error)}), so one may name it. Retry.`,
         );
      }
      const read = new Set(before.read.map((r) => manifestKey(r.holder)));
      const listed = new Set(now.map(manifestKey));
      const moved =
         now.find((m) => !read.has(manifestKey(m))) ??
         before.read
            .map((r) => r.holder)
            .find((m) => !listed.has(manifestKey(m)));
      // Whether a holder is loaded is taken from this listing, made under
      // the locks, not from the read before them: a load or an unload in
      // between would otherwise report it wrongly in `heldBy.loaded`.
      const listedNow = new Map(now.map((m) => [manifestKey(m), m]));
      const current = (m: RegisteredManifest) =>
         listedNow.get(manifestKey(m)) ?? m;
      if (moved) {
         throw refuse(
            `the manifest of ${manifestLabel(moved)} changed while the drop ` +
               `was checked, so the one it binds now may name it. Retry the ` +
               `drop.`,
            moved,
         );
      }
      for (const { holder: read, entries } of before.read) {
         if (!entries?.some((e) => namesAtSite(site, e))) continue;
         const holder = current(read);
         // An archived version's manifest still holds a connection's table
         // (archivedRunsHold), so archiving clears only a destination's.
         const fix =
            holder.versionId === undefined
               ? "Bind the package to a manifest without it, or delete the package, first."
               : site.archivedRunsHold
                 ? "Delete that version, or bind a manifest without it, first."
                 : "Archive or delete that version, or bind a manifest without it, first.";
         throw refuse(
            `${manifestLabel(holder)} is registered on this server ` +
               `(${holder.loaded ? "loaded" : "not loaded"}) and its ` +
               `manifest names it. ${fix}`,
            holder,
         );
      }
      const unreadRead = before.read.find((r) => r.error !== undefined);
      const unread = unreadRead && {
         ...unreadRead,
         holder: current(unreadRead.holder),
      };
      if (unread?.permanent) {
         // Not there, or not a manifest: a retry fails the same way.
         const fix =
            unread.holder.versionId === undefined
               ? "Bind the package to a manifest that can be read, or delete the package, first."
               : site.archivedRunsHold
                 ? "Bind that version to a manifest that can be read, or delete it, first."
                 : "Bind that version to a manifest that can be read, or archive or delete it, first.";
         throw refuse(
            `the manifest of ${manifestLabel(unread.holder)} cannot be ` +
               `used (${unread.error}), so it may name it. ${fix}`,
            unread.holder,
         );
      }
      if (unread) {
         throw refuse(
            `the manifest of ${manifestLabel(unread.holder)} could not be ` +
               `read (${unread.error}), so it may name it. Retry.`,
            unread.holder,
         );
      }
   }

   /**
    * The one keep-set every reclaim occasion drops past (dropManifestEntries'
    * `stillReferenced`), so none can drop a table another occasion keeps:
    * - a table a committed run of the package names, among the runs
    *   `references` admits (omitted: the occasion decides run references by
    *   its own guards, as the renamed-table reclaim does);
    * - a table a run of the package other than `writer` is writing now: an
    *   active run's recorded writes and write targets, and `inFlight`;
    * - a table any run of the package marks as an ingest's, whichever run
    *   names it ({@link tablesIngested});
    * - a table any loaded copy of any package in the environment is bound
    *   to ({@link boundCopies}).
    *
    * `boundOnly` holds the keys of the tables only a binding keeps (no run
    * references or writes them), which a version's reclaim retries once
    * nothing binds them. `unknownCopy` instead when a loaded copy cannot
    * say which tables it is bound to: the occasion then drops nothing.
    */
   private async keepSet(
      environment: MaterializationEnvironment,
      environmentId: string,
      listed: Materialization[],
      options: {
         references?: (other: Materialization) => boolean;
         writer?: string;
         inFlight?: readonly string[];
         /**
          * The tables the registered manifests name, as the occasion already
          * read them: not read again (see
          * {@link reclaimSupersededGenerations}).
          */
         registered?: { names: readonly string[] };
         /**
          * A package being deleted: its own loaded copies go with it, so
          * what they are bound to keeps nothing (a host's registered
          * manifest still does).
          */
         exceptPackage?: string;
      },
   ): Promise<
      { keep: Set<string>; boundOnly: Set<string> } | { unknownCopy: string }
   > {
      const keep = options.references
         ? tablesStillReferenced(listed, options.references)
         : new Set<string>();
      for (const table of [
         ...activeWrites(listed, options.writer),
         ...(options.inFlight ?? []),
      ]) {
         keep.add(leafReferenceKey(table));
      }
      for (const key of tablesIngested(listed)) keep.add(key);
      const copies = (
         await this.boundCopies(environment, environmentId)
      ).filter((c) => c.packageName !== options.exceptPackage);
      const unknown = copies.find((c) => c.names === undefined);
      if (unknown) return { unknownCopy: unknown.label };
      const boundOnly = new Set<string>();
      for (const copy of copies) {
         for (const name of copy.names!) {
            const key = leafReferenceKey(name);
            if (!keep.has(key)) boundOnly.add(key);
         }
      }
      // A table a registered version's build manifest names, loaded or
      // not: what its next load or rebind binds (a caller drop's guard 4,
      // here for every reclaim). One that cannot be listed or read drops
      // nothing.
      const registered =
         options.registered ??
         (await this.registeredManifestTables(environment));
      if ("unreadable" in registered) {
         return { unknownCopy: registered.unreadable };
      }
      for (const name of registered.names) {
         const key = leafReferenceKey(name);
         if (!keep.has(key)) boundOnly.add(key);
      }
      for (const key of boundOnly) keep.add(key);
      return { keep, boundOnly };
   }

   /**
    * Every table a registered build manifest of the environment names, of
    * every package and version, loaded or not, archived too (an archived
    * version's manifest still holds a connection's table): read as guard 4
    * of a caller drop reads them ({@link readRegisteredManifests}). An
    * environment with no registered-manifest port names none; one that
    * cannot list them, or a manifest that cannot be read, is `unreadable`.
    */
   private async registeredManifestTables(
      environment: MaterializationEnvironment,
   ): Promise<{ names: string[] } | { unreadable: string }> {
      const port = environment as Partial<MaterializationEnvironment>;
      if (typeof port.registeredManifests !== "function") return { names: [] };
      let listed: RegisteredManifest[];
      try {
         listed = await port.registeredManifests.call(environment);
      } catch (error) {
         return {
            unreadable: `the registered build manifests could not be listed (${errMessage(error)})`,
         };
      }
      // Read from this one listing: a second one that failed would read
      // as none listed, and drop what they name.
      const read = await this.readRegisteredManifests(
         environment,
         { archivedRunsHold: true } as DropSite,
         listed,
      );
      if (read.unknown) {
         // Listed, but with no way to read them: what they name is unknown.
         return listed.length === 0
            ? { names: [] }
            : { unreadable: "the registered build manifests cannot be read" };
      }
      const names: string[] = [];
      for (const { holder, entries, error, permanent } of read.read) {
         // A location that holds no usable manifest binds nothing.
         if (permanent) continue;
         if (error !== undefined) {
            return {
               unreadable: `the build manifest of ${manifestLabel(holder)} could not be read (${error})`,
            };
         }
         for (const e of entries ?? []) names.push(e.physicalTableName);
      }
      return { names };
   }

   /**
    * What every loaded copy of every package in the environment is bound
    * to, in each binding kind (`kinds`, in that order): in a database
    * (`boundTableNames`, a host's manifest) or a storage destination
    * (`boundStorageTableNames`, an extract generation). The one source of
    * bound names for every reclaim ({@link keepSet}) and caller drop.
    */
   private async boundCopies(
      environment: MaterializationEnvironment,
      environmentId: string,
      kinds: readonly BindingKind[] = BINDING_KINDS,
   ): Promise<BoundCopy[]> {
      const copies: BoundCopy[] = [];
      for (const kind of kinds) {
         for (const copy of await this.loadedCopies(
            environment,
            environmentId,
            (pkg) => boundNames(pkg, kind),
         )) {
            copies.push({ ...copy, kind });
         }
      }
      return copies;
   }

   /**
    * Each loaded copy of a package in the environment (its unversioned slot
    * or a loaded version), labelled, with the table names `names` reads of
    * it.
    */
   private async loadedCopies(
      environment: MaterializationEnvironment,
      environmentId: string,
      names: (pkg: MaterializationPackage) => string[] | undefined,
   ): Promise<LoadedCopy[]> {
      const copies: LoadedCopy[] = [];
      for (const pkg of environment.getLoadedPackages()) {
         copies.push({
            label: `package '${pkg.getPackageName()}'`,
            packageName: pkg.getPackageName(),
            names: names(pkg),
         });
      }
      const versions =
         environment.getVersionService() === null
            ? []
            : await this.repository.listVersionsByEnvironment(environmentId);
      for (const row of versions) {
         const pkg = environment.peekVersion(row.packageName, row.versionId);
         if (!pkg) continue;
         copies.push({
            label: `version ${row.versionId} of package '${row.packageName}'`,
            packageName: row.packageName,
            versionId: row.versionId,
            names: names(pkg),
         });
      }
      return copies;
   }

   /** The connection site's drop, after {@link dropRecordedTable}'s guards. */
   private async probeAndDrop(
      request: Parameters<Reclaimer["dropConnectionTable"]>[0],
      evidence: DropEvidence,
   ): Promise<"dropped" | "absent"> {
      const {
         environment,
         environmentName,
         packageName,
         connectionName,
         connection,
         physicalTableName,
         materializationId,
      } = request;
      const where = `'${physicalTableName}' on connection '${connectionName}'`;
      const unverified = (why: string) =>
         new MaterializedTableDropRefusedError(
            "TABLE_OWNERSHIP_UNVERIFIED",
            `Table ${where} is not dropped (TABLE_OWNERSHIP_UNVERIFIED): ${why}.`,
         );
      const runOptions = statementRunOptions(environment, connectionName, {
         queryClass: "ops",
         environment: environmentName,
         package: packageName,
         ...(materializationId ? { runId: materializationId } : {}),
      });
      const site = databaseTableSite(connection, runOptions);
      if (!capabilitiesOf(site.dialect).tableOwnership) {
         throw unverified(
            `whose it is cannot be read on dialect '${site.dialect}'`,
         );
      }
      const owner = packageOwner(environmentName, packageName);
      // The driver's text can name a host or echo SQL or a secret: logged
      // redacted, never answered.
      const redacted = (err: unknown) =>
         redactConnectionSecrets(
            errMessage(err),
            apiConnectionOf(environment, connectionName),
         );
      let holder: TableHolder;
      try {
         const segments = site.segments(physicalTableName);
         // A mark is proof only on the place it names, which the probe
         // reads from the catalog wherever the name resolved: a renamed,
         // moved or copied table carries its source's mark (markedFor).
         holder = markedFor(
            await probeAt(site, ownedTableProbeSql(segments, site.dialect)),
            owner,
         );
      } catch (err) {
         logger.warn("Could not read who holds a table a caller would drop", {
            environmentName,
            packageName,
            connectionName,
            physicalTableName,
            code: errorCodeOf(err),
         });
         throw unverified("whose it is could not be read (the probe failed)");
      }
      // Nothing holds the name: no table.
      if (holder.state === "free") {
         if (evidence.recorded) return "absent";
         throw new TableNotFoundError(
            `No table ${where}, and no run of package ${packageName} records ` +
               `one there.`,
         );
      }
      if (holder.state === "taken") {
         // Who holds it (another package's name, a view's) is logged, not
         // answered: the caller learns only that it is not this package's.
         logger.warn("Refused a caller's drop of a table another holds", {
            environmentName,
            packageName,
            connectionName,
            physicalTableName,
            holder: holder.holder,
         });
         throw new MaterializedTableDropRefusedError(
            "TABLE_OWNED_ELSEWHERE",
            `Table ${where} is not dropped (TABLE_OWNED_ELSEWHERE): the name ` +
               `is held by a table or view that is not package ` +
               `${packageName}'s.`,
         );
      }
      if (holder.state === "unmarked" && !evidence.namedRecordsIt) {
         throw unverified(
            materializationId === undefined
               ? `it carries no Publisher ownership mark this route can ` +
                    `match to where the table is. Pass the ` +
                    `materializationId of the run that built it, while that ` +
                    `run's record exists`
               : `it carries no Publisher ownership mark this route can ` +
                    `match to where the table is, and run ` +
                    `${materializationId} did not commit it on this ` +
                    `connection. Name the run that built it, or drop the ` +
                    `table in the database if it is yours`,
         );
      }
      const leftoversOf = evidence.recorded?.sourceEntityId;
      const tier = { connection, runOptions };
      try {
         // The table alone: what the answer reports on.
         await DATABASE.drop(tier, { physicalTableName });
      } catch (err) {
         recordDropTables("failed", "database", "caller");
         logger.warn(
            "Failed to drop a materialized table at a caller's request",
            {
               environmentName,
               packageName,
               connectionName,
               physicalTableName,
               code: errorCodeOf(err),
            },
         );
         throw (
            dropRefusalOf(err, where) ??
            databaseAccessFailure(err) ??
            new Error(`Dropping table ${where} failed: ${redacted(err)}`)
         );
      }
      recordDropTables("success", "database", "caller");
      logger.info("Dropped a materialized table at a caller's request", {
         environmentName,
         packageName,
         connectionName,
         physicalTableName,
         ...(materializationId ? { runId: materializationId } : {}),
         mark: holder.state,
      });
      // Then the staging and backup copies a crashed build can leave,
      // best-effort: the table is gone whatever comes of them, and a copy
      // that cannot be dropped is logged and counted as a failed drop.
      if (leftoversOf) {
         const recordedGeneration = evidence.recorded?.generation;
         for (const copy of [
            ...stagingNamesOf(
               physicalTableName,
               leftoversOf,
               isGeneration(recordedGeneration)
                  ? recordedGeneration
                  : undefined,
            ),
            backupNameOf(physicalTableName, leftoversOf),
            // The named run's own backup name, its swap's.
            ...(materializationId
               ? [runBackupNameOf(physicalTableName, materializationId)]
               : []),
         ]) {
            await DATABASE.drop(tier, { physicalTableName: copy }).catch(
               (err: unknown) => {
                  recordDropTables("failed", "database", "caller");
                  logger.warn(
                     "Dropped a table at a caller's request, but not a build's leftover copy of it",
                     {
                        environmentName,
                        packageName,
                        connectionName,
                        physicalTableName: copy,
                        code: errorCodeOf(err),
                     },
                  );
               },
            );
         }
      }
      return "dropped";
   }

   /**
    * Best-effort drop of the tables a run's manifest entries name, skipping
    * any `stillReferenced` holds. Failures are logged rather than thrown, and
    * returned: the entries whose table may still exist because its drop failed
    * or its destination could not be reached.
    */
   async dropManifestEntries(
      environment: MaterializationEnvironment,
      environmentName: string,
      packageName: string,
      materializationId: string,
      occasion: ReclaimOccasion,
      entries: ManifestEntry[],
      stillReferenced: Set<string>,
      connectionFor: (name: string) => Promise<MalloyConnection | undefined>,
      // Filled with the entries left in place without a drop (still
      // referenced, another package's now, filled by a later release's
      // ingest, or in an unloaded version's in-memory duckdb), for a caller
      // that must not read them as dropped.
      skipped?: ManifestEntry[],
      // Whether this reclaim decides extract generations: an archived or
      // deleted version's own auto-run tables, or a serving line's superseded
      // generations, the only two that may drop one (generationKept;
      // docs/extracts.md, "Garbage collection").
      dropsExtracts = false,
      // Aborted: no further drop starts, and each entry not yet tried is
      // returned as owed.
      signal?: AbortSignal,
      // A package's or environment's delete only: a table no retry could
      // reach (its connection or destination no longer configured) is left
      // and logged, not owed, so it cannot hold the delete for ever. Every
      // other pass keeps it owed: the connection may be configured again.
      leaveUnreachable = false,
   ): Promise<ManifestEntry[]> {
      const m = { id: materializationId };
      const owed: ManifestEntry[] = [];
      if (generationKept({ decidesGenerations: dropsExtracts })) {
         const kept = entries.filter(isExtractGeneration);
         skipped?.push(...kept);
         entries = entries.filter((e) => !isExtractGeneration(e));
      }
      for (const entry of entries.filter((e) =>
         heldByIngest(stillReferenced, e),
      )) {
         // A warning: the run's record goes too, so this may be the table's last trace.
         logger.warn(
            "Skipping drop: a later release's ingest filled this table",
            {
               environmentName,
               packageName,
               runId: m.id,
               physicalTableName: entry.physicalTableName,
               destinationName: entryDestination(entry) ?? entry.connectionName,
            },
         );
         skipped?.push(entry);
      }
      entries = entries.filter((e) => !heldByIngest(stillReferenced, e));
      const reach = {
         ...dropReach(
            environment,
            environmentName,
            packageName,
            materializationId,
            occasion,
            connectionFor,
         ),
         leaveUnreachable,
      };
      for (const [index, entry] of entries.entries()) {
         if (signal?.aborted) {
            owed.push(...entries.slice(index));
            break;
         }
         const connectionName = entry.connectionName;
         const physicalTableName = entry.physicalTableName;
         if (!connectionName || !physicalTableName) {
            logger.warn("Skipping manifest entry with no connection/table", {
               runId: m.id,
               sourceEntityId: entry.sourceEntityId,
            });
            continue;
         }

         const kept = await keptInPlace(
            entry,
            connectionName,
            physicalTableName,
            stillReferenced,
            reach,
            materializationId,
         );
         if (kept === "kept" || kept === "unreachable") {
            skipped?.push(entry);
            continue;
         }
         if (kept === "owed") {
            owed.push(entry);
            continue;
         }
         const leftoversOnly =
            kept === "leftovers"
               ? "all"
               : kept === "staging"
                 ? "staging"
                 : undefined;

         // A table in a storage destination lives there, not in the source
         // warehouse. A failure is logged and the sweep continues.
         const destination = entryDestination(entry);
         if (
            leaveUnreachable &&
            destination &&
            !destinationConfigured(environment, destination)
         ) {
            // No retry can reach it: left, not owed (destination_missing).
            logger.warn(
               "Skipping drop: the table's storage destination is no longer configured",
               {
                  runId: m.id,
                  physicalTableName,
                  destinationName: destination,
                  code: "destination_missing",
               },
            );
            skipped?.push(entry);
            continue;
         }
         // A build there left no staging copy.
         if (destination && leftoversOnly === "staging") continue;
         if (destination) {
            const dropped = await reclaimStorageTable(
               environment,
               destination,
               // Its backup name too, which an earlier release's build could
               // leave after a crash or a failed restore; alone when no
               // table held the name.
               leftoversOnly
                  ? {
                       physicalTableName: backupNameOf(
                          physicalTableName,
                          entry.sourceEntityId,
                       ),
                    }
                  : { physicalTableName, leftoversOf: entry.sourceEntityId },
               occasion,
               m.id,
            );
            if (!dropped) owed.push(entry);
            continue;
         }

         const dropped = await dropDatabaseTable(
            environment,
            environmentName,
            packageName,
            materializationId,
            entry,
            connectionName,
            reach,
            leftoversOnly,
         );
         if (dropped === "skipped") skipped?.push(entry);
         if (dropped === "owed") owed.push(entry);
      }
      return owed;
   }

   /**
    * The one rename rule: once an auto-run has committed and every loaded
    * copy of the package is bound to it, drop each table it, or an earlier
    * run of the same serving line, replaced (RENAMED_TABLES_KEY: a table
    * renamed, moved to another container or destination, or named before
    * readable names) that Publisher can prove
    * is its own, and list the ones it keeps at an author's `name=` or
    * under a name the package serves elsewhere (KEPT_TABLES_KEY). A table is dropped only when every guard holds,
    * and is otherwise left and logged; a table Publisher cannot prove is
    * its own is never dropped:
    *
    * 1. Publisher named it: its table segment ends in one of Publisher's
    *    own suffixes (`__p<8 hex>`, `__v<version>_<8 hex>`), which an
    *    author's `name=` is refused. A table without one is an author's
    *    exact `name=`, never dropped: kept, listed, and logged as
    *    `author_name`.
    * 2. This package's records say so: an earlier committed auto-run that
    *    `reader` reads built it for the same source, on the same connection
    *    and in the same destination. A host-instructed run's tables are the
    *    host's, and never count.
    * 3. No other package has marked it as its own since (`markedElsewhere`,
    *    checked by the drop).
    * 4. The source is served from this run: its entry for the source is
    *    what `reader` serves now. Judged against what is served, not the
    *    replacement the record named, so a source renamed again before its
    *    old table went (A to B to C) is still decided.
    * 5. Nothing else names it: no table the package serves now may be it,
    *    and no run `reader` does not read (another version's own, an
    *    orchestrated run of another version) names it. "May be" is by name
    *    alone, whatever the place: a table's name does not say where it
    *    is, and two places (two names for one DuckLake, a connection that
    *    reaches a destination) can reach one table. So a table left by a
    *    move that kept its name is never dropped: kept,
    *    listed, and logged as `may_be_served`, since it may be the very
    *    table the package serves now.
    * 6. No run writes it now and no loaded copy of any package is bound to
    *    it ({@link keepSet}, checked by the drop): left in place and still
    *    recorded. While a loaded copy cannot say which tables it is bound
    *    to, nothing is dropped.
    *
    * A table in a storage destination that is no longer configured cannot
    * be reached: kept and listed, `destination_missing`.
    *
    * The decision and the drops are made under the lock a run's start takes
    * for its active-run check (`withRunLock`), from a fresh read of the
    * runs, and only while this run is the newest the package serves and no
    * run that writes its tables is active: otherwise nothing is decided,
    * and the run that is newer, or about to be, decides. So no run commits
    * a table between the checks and the drop.
    *
    * A table is forgotten once it is dropped, or decided by a guard that
    * cannot come to pass (2, a name the package serves, or a kept table,
    * which moves to the list); one whose drop failed or was left in place,
    * or that a guard a later run may find passing kept, stays recorded, for
    * the next run to try. While the package is not bound to this run
    * (`ensureBound` false) nothing is dropped and every reclaimable table
    * stays recorded. Best-effort throughout. Within one server: the guards
    * read this server's records, so servers that share a schema must move
    * to this release together.
    *
    * Returns the tables this run lists as kept (carried forward from the
    * serving line's run before it, less any dropped since, by hand or with
    * its runs, or whose name a table of this run takes), for the package's
    * warnings; undefined when the step decided nothing.
    */
   async reclaimRenamedTables(
      environmentName: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
      /**
       * Rebind every loaded copy of the package from the store, answering
       * whether each now reads it; asked before any drop, since a table an
       * earlier run recorded may still be read by a copy this run did not
       * rebind.
       */
      ensureBound: () => Promise<boolean>,
   ): Promise<KeptTable[] | undefined> {
      return withReclaimReport(
         "renamed",
         { environmentName, packageName, runId },
         async () => {
            try {
               const environmentId =
                  await this.resolveEnvironmentId(environmentName);
               const environment = await this.deps.host.getEnvironment(
                  parseEnvironmentName(environmentName),
                  false,
               );
               // Resolved outside the lock: resolving may load the package, which
               // takes the package's lock.
               const connectionFor = await this.connectionResolverFor(
                  environment,
                  packageName,
                  reader.versionId ?? null,
               );
               const decide = async (log: boolean) => {
                  const runs =
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? [];
                  const run = runs.find((m) => m.id === runId);
                  if (run?.status !== "MANIFEST_FILE_READY") return undefined;
                  return {
                     runs,
                     run,
                     ...this.decideRenamedTables(runs, run, reader, log),
                  };
               };
               // Asked before the lock (a rebind takes the package's lock): only
               // when there may be something to drop.
               const before = await decide(false);
               if (!before) return undefined;
               // A table that becomes reclaimable only under the lock waits for a
               // later run: the package was not asked to bind for it.
               const bound =
                  before.reclaimable.length > 0 && (await ensureBound());
               // Whether each table this run may list as kept still exists,
               // probed before the lock (a probe can be slow, and billed) and a
               // few at a time. A table listed only under the lock is not probed,
               // and stays listed.
               const gone = await this.keptTablesGone(
                  keptAfter(before.run, before.runs, reader, before.kept)
                     .tables,
                  dropReach(
                     environment,
                     environmentName,
                     packageName,
                     runId,
                     "reclaim",
                     connectionFor,
                  ).siteContext,
               );
               return await this.underRunLock(
                  environment,
                  environmentId,
                  packageName,
                  reader.versionId,
                  async () => {
                     const now = await decide(true);
                     if (!now) return undefined;
                     const { runs } = now;
                     const busy = runs.find(
                        (m) => isActiveRun(m.status) && readsRun(m, reader),
                     );
                     const newest = newestServingRun(runs, reader);
                     if (busy || newest?.id !== runId) {
                        logger.info(
                           "Deciding nothing about the tables readable names replaced: a newer run commits or has committed",
                           {
                              packageName,
                              runId,
                              ...(busy ? { activeRunId: busy.id } : {}),
                              ...(newest && newest.id !== runId
                                 ? { newerRunId: newest.id }
                                 : {}),
                           },
                        );
                        return undefined;
                     }
                     return this.applyRenamedDecision(
                        environment,
                        environmentName,
                        environmentId,
                        packageName,
                        runId,
                        reader,
                        now,
                        { bound, connectionFor, gone },
                     );
                  },
               );
            } catch (err) {
               logger.warn(
                  "Reclaiming tables readable names replaced did not complete",
                  { code: errorCodeOf(err) },
               );
               return undefined;
            }
         },
      );
   }

   /**
    * The address flip's leftover sweep (docs/addressing-design.md §4.1),
    * once run `runId` has committed: drop the staging and backup copies a
    * crashed build left under another key of each table the run names
    * ({@link addressLeftovers}), `DROP TABLE IF EXISTS` each. Decided and
    * dropped under the package's run lock, from a fresh read of its runs, and
    * only while `runId` is the newest run `reader` serves. Never drops a name
    * the keep-set holds ({@link keepSet}): a table a committed run names,
    * one an active run writes, one a loaded copy is bound to or a registered
    * manifest names; nothing at all while a copy cannot say what it holds.
    *
    * Only where one physical table is built under two addresses: standalone
    * Publisher, which reuses its names. A host that reuses physical names
    * across addresses and rolls replicas drains 0.27 builds before any 0.28
    * build runs, or this may drop an in-flight 0.27 build's backup, then its
    * only served copy. Transitional: removed in 1.0.0
    * (deprecation:address-leftover-sweep). Best-effort: never throws.
    * Answers the names dropped.
    */
   async reclaimAddressLeftovers(
      environmentName: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
   ): Promise<string[]> {
      const dropped: string[] = [];
      try {
         const environmentId = await this.resolveEnvironmentId(environmentName);
         const environment = await this.deps.host.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         const connectionFor = await this.connectionResolverFor(
            environment,
            packageName,
            reader.versionId ?? null,
         );
         await this.underRunLock(
            environment,
            environmentId,
            packageName,
            reader.versionId,
            async () => {
               const runs =
                  (await readRunHistory(
                     this.repository,
                     environmentId,
                     packageName,
                  )) ?? [];
               if (newestServingRun(runs, reader)?.id !== runId) return;
               const leftovers = addressLeftovers(runs, runId);
               if (leftovers.length === 0) return;
               const kept = await this.keepSet(
                  environment,
                  environmentId,
                  runs,
                  {
                     references: () => true,
                     writer: runId,
                  },
               );
               if ("unknownCopy" in kept) {
                  logger.warn(
                     "Keeping the copies a crashed build left under an old address: a loaded copy or a registered build manifest cannot say which tables it holds",
                     { packageName, runId, copy: kept.unknownCopy },
                  );
                  return;
               }
               for (const table of leftovers) {
                  const connection = await connectionFor(table.connectionName);
                  if (!connection) continue;
                  for (const name of table.names) {
                     if (kept.keep.has(leafReferenceKey(name))) continue;
                     // Dropped once already by this process: the old run
                     // stays in history, so it would be named every commit.
                     const sweptKey = JSON.stringify([
                        environmentName,
                        packageName,
                        table.connectionName,
                        name,
                     ]);
                     if (this.sweptLeftovers.has(sweptKey)) continue;
                     try {
                        await onWritableConnection(
                           environment,
                           table.connectionName,
                           name,
                           connection,
                           (writable) =>
                              DATABASE.drop(
                                 {
                                    connection: writable,
                                    runOptions: dropRunSQLOptions(
                                       environment,
                                       table.connectionName,
                                       environmentName,
                                       packageName,
                                       runId,
                                    ),
                                 },
                                 { physicalTableName: name },
                              ),
                        );
                        recordDropTables("success", "database", "reclaim");
                        this.sweptLeftovers.add(sweptKey);
                        dropped.push(name);
                     } catch (err) {
                        recordDropTables("failed", "database", "reclaim");
                        logger.warn(
                           "Could not drop a copy a crashed build left under an old address",
                           {
                              packageName,
                              runId,
                              physicalTableName: name,
                              code: errorCodeOf(err),
                           },
                        );
                     }
                  }
               }
               if (dropped.length > 0) {
                  logger.info(
                     "Dropped the copies crashed builds left under an old address",
                     { packageName, runId, tables: dropped },
                  );
               }
            },
         );
      } catch (err) {
         logger.warn(
            "The sweep of copies left under an old address did not complete",
            { packageName, runId, code: errorCodeOf(err) },
         );
      }
      return dropped;
   }

   /**
    * The retention rule for an extract's generations on a serving line
    * (docs/extracts.md, "Garbage collection"): once standalone run `runId`
    * has committed and its package has bound it, drop each generation table
    * of `reader`'s line that {@link supersededGenerations} gives back (all
    * but the bound generation and the previous one), and expire its
    * generations' snapshots. Each generation dropped is logged, and each
    * table counted as a `reclaim` drop.
    *
    * Kept, whatever the rule says: a table a committed run off the line
    * names (another version's own runs, an orchestrated run: a host's
    * generation), one an active run writes, one a loaded copy of any
    * package is bound to ({@link keepSet}), and one a registered manifest
    * names, loaded or not: every unarchived version's `manifestPath` in the
    * environment and each unversioned slot's `manifestLocation`. A manifest
    * that cannot be read, or a copy that cannot say what it is bound to,
    * drops nothing. A table no longer in its destination is not dropped
    * again.
    *
    * The manifests are read before the run lock (a read can take seconds);
    * under it the runs are read again and the decision made again, and
    * nothing is dropped when the set of registered manifests changed in
    * between. Decided only while `runId` is the newest run `reader` serves
    * and no run of the line is active. A line the package did not bind
    * (`bound` false: a host-owned version, a slot bound to a host manifest)
    * is the host's to reclaim: its superseded generations are only logged.
    * Best-effort: never throws.
    */
   async reclaimSupersededGenerations(
      environmentName: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
      bound: boolean,
   ): Promise<void> {
      if (this.skippedUnderSimulation("superseded_generations")) return;
      const fields = { environmentName, packageName, runId };
      try {
         const environmentId = await this.resolveEnvironmentId(environmentName);
         const environment = await this.deps.host.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         // Asked before the lock: nearly always, nothing is superseded, and
         // then no manifest is read.
         const before = await this.decideSuperseded(
            environmentId,
            packageName,
            runId,
            reader,
         );
         if (!before) return;
         const versionRow =
            reader.versionId !== undefined
               ? await this.repository.getVersion(
                    environmentId,
                    packageName,
                    reader.versionId,
                 )
               : null;
         // A host's by its row, or by a mark this server holds in memory
         // that the row lacks (Environment.isVersionHostOwned).
         const hostOwns = (row: typeof versionRow) =>
            row !== null &&
            row !== undefined &&
            (environment.isVersionHostOwned?.(row) ?? row.hostOwned);
         if (!bound || hostOwns(versionRow)) {
            logger.info(
               "Not reclaiming superseded extract generations: the package does not serve this run's store, so they are its host's to reclaim",
               {
                  ...fields,
                  ...(reader.versionId ? { versionId: reader.versionId } : {}),
                  tables: before.superseded.map((t) => t[0].physicalTableName),
               },
            );
            return;
         }
         const named = await this.registeredManifestEntries(environment);
         if ("unreadable" in named) {
            logger.warn(
               "Not reclaiming superseded extract generations: a registered manifest could not be read, so it may name them",
               {
                  ...fields,
                  holder: named.unreadable,
                  code: errorCodeOf(named.error),
               },
            );
            return;
         }
         await this.underRunLock(
            environment,
            environmentId,
            packageName,
            reader.versionId,
            async () => {
               const locations = await this.registeredManifestLocations(
                  environment,
               ).catch(() => undefined);
               if (!locations || !sameKeys(locations, named.locations)) {
                  logger.info(
                     "Not reclaiming superseded extract generations: the registered manifests changed while they were read",
                     fields,
                  );
                  return;
               }
               // A host may have taken the version over (bound a manifest)
               // since it was read: then its generations are the host's.
               if (
                  reader.versionId !== undefined &&
                  hostOwns(
                     await this.repository.getVersion(
                        environmentId,
                        packageName,
                        reader.versionId,
                     ),
                  )
               ) {
                  logger.info(
                     "Not reclaiming superseded extract generations: a host took the version over while they were read",
                     { ...fields, versionId: reader.versionId },
                  );
                  return;
               }
               const now = await this.decideSuperseded(
                  environmentId,
                  packageName,
                  runId,
                  reader,
               );
               if (!now) return;
               await this.dropSupersededGenerations(
                  environment,
                  environmentName,
                  environmentId,
                  packageName,
                  runId,
                  reader,
                  now,
                  named,
               );
            },
         );
      } catch (err) {
         logger.warn(
            "Reclaiming superseded extract generations did not complete",
            { ...fields, code: errorCodeOf(err) },
         );
      }
   }

   /**
    * The package's runs, `reader`'s serving line (its committed auto-runs)
    * and the generation tables {@link supersededGenerations} gives back on
    * it, from a fresh read; undefined when there are none, `runId` is not
    * the newest run the line serves, or a run of the line is active.
    */
   private async decideSuperseded(
      environmentId: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
   ): Promise<
      | {
           runs: Materialization[];
           line: Materialization[];
           superseded: ManifestEntry[][];
        }
      | undefined
   > {
      const runs =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      const busy = runs.find(
         (m) => isActiveRun(m.status) && readsRun(m, reader),
      );
      if (busy || newestServingRun(runs, reader)?.id !== runId)
         return undefined;
      const line = runs.filter(
         (m) =>
            m.status === "MANIFEST_FILE_READY" &&
            m.mode === "auto" &&
            readsRun(m, reader),
      );
      if (!line.some((m) => m.id === runId)) return undefined;
      const superseded = supersededGenerations(
         line.map((m) => ({
            id: m.id,
            committedAt: committedAt(m),
            // The run being reclaimed for is bound (the caller checked);
            // any other started an older generation's grace only if its
            // package bound it.
            bound: m.id === runId || m.metadata?.autoLoad === "loaded",
            entries: Object.values(m.manifest?.entries ?? {}),
         })),
         runId,
         Date.now() - this.supersededGraceMs(),
      );
      return superseded.length === 0 ? undefined : { runs, line, superseded };
   }

   /** {@link reclaimSupersededGenerations}'s drops, under its lock. */
   private async dropSupersededGenerations(
      environment: MaterializationEnvironment,
      environmentName: string,
      environmentId: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
      decided: {
         runs: Materialization[];
         line: Materialization[];
         superseded: ManifestEntry[][];
      },
      named: { entries: readonly ManifestEntry[]; names: readonly string[] },
   ): Promise<void> {
      const { runs, line, superseded } = decided;
      const lineIds = new Set(line.map((m) => m.id));
      const kept = await this.keepSet(environment, environmentId, runs, {
         references: (other) => !lineIds.has(other.id),
         registered: { names: named.names },
      });
      if ("unknownCopy" in kept) {
         logger.warn(
            "Not reclaiming superseded extract generations: a loaded copy cannot say which tables it is bound to",
            { environmentName, packageName, runId, copy: kept.unknownCopy },
         );
         return;
      }
      const stillReferenced = kept.keep;
      for (const e of named.entries) {
         stillReferenced.add(referencedTableKey(e));
         stillReferenced.add(leafReferenceKey(e.physicalTableName));
      }
      const { present, listed } = await presentGenerationTables(
         environment,
         superseded,
      );
      const candidates = superseded.filter((t) =>
         present.has(recordedTableKey(t[0])),
      );
      // Superseded tables a listed destination no longer holds: dropped by
      // an earlier reclaim whose snapshot expiry may have failed after the
      // drop. Their snapshots are expired again (expiry skips any already
      // gone), so a failed expiry is retried by the next reclaim rather
      // than left until someone expires them in the catalog.
      const gone = superseded
         .filter(
            (t) =>
               !present.has(recordedTableKey(t[0])) &&
               listed.has(entryDestination(t[0]) ?? "") &&
               !heldByIngest(stillReferenced, t[0]) &&
               !stillReferenced.has(referencedTableKey(t[0])) &&
               !stillReferenced.has(leafReferenceKey(t[0].physicalTableName)),
         )
         .flat();
      if (candidates.length === 0) {
         if (gone.length > 0) {
            await expireDroppedGenerations(
               environment,
               gone,
               runs.filter((other) => !lineIds.has(other.id)),
               [...named.entries, ...lineEntriesKept(line, gone)],
            );
         }
         return;
      }
      const connectionFor = await this.connectionResolverFor(
         environment,
         packageName,
         reader.versionId ?? null,
      );
      const tables = candidates.map((t) => t[0]);
      const skipped: ManifestEntry[] = [];
      const owed = await this.deps.dropManifestEntries(
         environment,
         environmentName,
         packageName,
         runId,
         "reclaim",
         tables,
         stillReferenced,
         connectionFor,
         skipped,
         // A serving line's superseded generations.
         true,
      );
      const dropped = candidates
         .filter((t) => !skipped.includes(t[0]) && !owed.includes(t[0]))
         .flat();
      for (const e of dropped) {
         logger.info("Reclaimed a superseded extract generation", {
            environmentName,
            packageName,
            runId,
            destinationName: entryDestination(e),
            physicalTableName: e.physicalTableName,
            address: e.extract?.address,
            generation: entryGeneration(e),
            snapshot: e.extract?.snapshot,
         });
      }
      // Every snapshot something still names stays: a run off the line's, a
      // registered manifest's, and each generation the line keeps.
      const expired = [...dropped, ...gone];
      await expireDroppedGenerations(
         environment,
         expired,
         runs.filter((other) => !lineIds.has(other.id)),
         [...named.entries, ...lineEntriesKept(line, expired)],
      );
   }

   /**
    * How long a superseded generation stays after the commit that superseded
    * it, so a statement that began on it has ended: the longest a query may
    * run, never less than an hour. `query.maxTimeoutMs` 0 sets no cap on a
    * request's own timeout, and `query.timeoutMs` 0 none on the default, so
    * either 0 leaves the hour (or the other setting, if longer).
    */
   private supersededGraceMs(): number {
      if (this.deps.supersededGraceMs !== undefined) {
         return this.deps.supersededGraceMs;
      }
      return supersededGraceFrom({
         maxTimeoutMs: settings.get("query.maxTimeoutMs"),
         timeoutMs: settings.get("query.timeoutMs"),
      });
   }

   /**
    * Every unarchived registered manifest's location in the environment, by
    * its holder's label, loaded or not (Environment.registeredManifests, the
    * port the drop guard reads): each unarchived version's `manifestPath` (a
    * host-owned version's included) and each unversioned slot's
    * `manifestLocation`, from its loaded copy and its publisher.json. Rejects
    * when one cannot be told (a publisher.json that could not be read).
    */
   private async registeredManifestLocations(
      environment: MaterializationEnvironment,
   ): Promise<Map<string, string>> {
      return unarchivedLocations(await environment.registeredManifests());
   }

   /**
    * What every registered manifest of the environment names, read once for
    * a superseded-generation reclaim, before its run lock: the
    * storage-destination entries (extract generations, for the snapshots
    * they keep), every table name (for {@link keepSet}, which then reads
    * none again under the lock), and the unarchived locations
    * ({@link registeredManifestLocations}), which the lock compares against
    * a fresh listing. Archived versions' manifests are read too, as the
    * keep-set reads them. A location that holds no usable manifest
    * ({@link ManifestUnusableError}: none there, or not a manifest) names
    * nothing, as the keep-set has it; any other failed read, or a registry
    * that cannot be listed, is `unreadable`, and the reclaim drops nothing.
    */
   private async registeredManifestEntries(
      environment: MaterializationEnvironment,
   ): Promise<
      | {
           entries: ManifestEntry[];
           /** Each stored (database) entry's build: table, address, generation. */
           builds: CommittedBuild[];
           names: string[];
           locations: Map<string, string>;
        }
      | { unreadable: string; error?: unknown }
   > {
      let listed: RegisteredManifest[];
      let locations: Map<string, string>;
      try {
         listed = await environment.registeredManifests();
         locations = unarchivedLocations(listed);
      } catch (error) {
         return { unreadable: "the registered manifests", error };
      }
      const all = new Map<string, string>();
      for (const m of listed) {
         if (!all.has(m.manifestLocation)) {
            all.set(m.manifestLocation, manifestLabel(m));
         }
      }
      const entries: ManifestEntry[] = [];
      const builds: CommittedBuild[] = [];
      const names: string[] = [];
      if (all.size === 0) return { entries, builds, names, locations };
      const results = await Promise.allSettled(
         [...all.keys()].map((location) =>
            environment.readRegisteredManifest(location),
         ),
      );
      for (const [index, result] of results.entries()) {
         if (result.status === "rejected") {
            // Nothing usable is there, so it binds nothing.
            if (result.reason instanceof ManifestUnusableError) continue;
            return {
               unreadable: [...all.values()][index],
               error: result.reason,
            };
         }
         const { tableNameManifest, extractEntries } = result.value;
         for (const [sourceEntityId, e] of Object.entries(tableNameManifest)) {
            names.push(e.tableName);
            if (e.generation !== undefined) {
               builds.push({
                  physicalTableName: e.tableName,
                  address: e.builtAddress ?? sourceEntityId,
                  generation: e.generation,
               });
            }
         }
         for (const e of Object.values(extractEntries)) {
            entries.push(e);
            names.push(e.physicalTableName);
         }
      }
      return { entries, builds, names, locations };
   }

   /**
    * Under the run lock, act on one decision of
    * {@link reclaimRenamedTables}: set aside the tables a missing
    * destination keeps, drop the rest while the package is bound, list what
    * is kept (less the tables gone since), and record what was decided.
    */
   private async applyRenamedDecision(
      environment: MaterializationEnvironment,
      environmentName: string,
      environmentId: string,
      packageName: string,
      runId: string,
      reader: ServingReader,
      decision: ReturnType<Reclaimer["decideRenamedTables"]> & {
         runs: Materialization[];
         run: Materialization;
      },
      options: {
         bound: boolean;
         connectionFor: (name: string) => Promise<MalloyConnection | undefined>;
         /** The kept tables found gone, by keptKey. */
         gone: ReadonlySet<string>;
      },
   ): Promise<KeptTable[]> {
      const { runs, run, recordedOn, decided, retried, kept } = decision;
      // A table in a destination no longer configured cannot be reached.
      const toDrop: ManifestEntry[] = [];
      for (const entry of decision.reclaimable) {
         const destination = entryDestination(entry);
         if (destination && !destinationConfigured(environment, destination)) {
            logKept(entry, "destination_missing");
            kept.push(keptOf(entry, "destination_missing"));
            continue;
         }
         toDrop.push(entry);
      }
      if (toDrop.length > 0 && !options.bound) {
         logger.warn(
            "Keeping the tables readable names replaced: a loaded copy of the package did not rebind",
            { packageName },
         );
         for (const entry of toDrop) retried.add(entryRenamedKey(entry));
         toDrop.length = 0;
      }
      // The guards decided the run references; a table a run writes now or
      // a loaded copy is bound to is kept as every reclaim keeps it.
      const keeping =
         toDrop.length > 0
            ? await this.keepSet(environment, environmentId, runs, {})
            : { keep: new Set<string>() };
      if ("unknownCopy" in keeping) {
         logger.warn(
            "Keeping the tables readable names replaced: a loaded copy or a registered build manifest cannot say which tables it holds",
            { packageName, copy: keeping.unknownCopy },
         );
         for (const entry of toDrop) retried.add(entryRenamedKey(entry));
         toDrop.length = 0;
      }
      let owed: ManifestEntry[] = [];
      const skipped: ManifestEntry[] = [];
      if (toDrop.length > 0 && "keep" in keeping) {
         // 3 is checked by the drop, table by table.
         owed = await this.deps.dropManifestEntries(
            environment,
            environmentName,
            packageName,
            runId,
            "reclaim",
            toDrop,
            keeping.keep,
            options.connectionFor,
            skipped,
         );
      }
      const skippedKeys = new Set(skipped.map(entryRenamedKey));
      const owedKeys = new Set(owed.map(entryRenamedKey));
      for (const entry of owed) {
         logger.warn("Could not drop a table a readable name replaced", {
            physicalTableName: entry.physicalTableName,
         });
      }
      const listed = keptAfter(run, runs, reader, kept);
      // A kept table dropped by hand is no longer listed.
      const present = listed.tables.filter(
         (t) => !options.gone.has(keptKey(t)),
      );
      const write = listed.write || present.length !== listed.tables.length;
      // Forget what was decided; keep what a drop still owes, what it left
      // in place, and what a passing guard may yet let a later run drop.
      // This run lists what it keeps.
      const record = async () => {
         const recorded = new Set([...recordedOn, run].map((m) => m.id));
         const current =
            (await readRunHistory(
               this.repository,
               environmentId,
               packageName,
            )) ?? [];
         for (const m of current.filter(({ id }) => recorded.has(id))) {
            const metadata = { ...(m.metadata ?? {}) };
            let changed = false;
            const tables = renamedTablesIn(m.metadata ?? null);
            const left = tables.filter(
               (t) =>
                  !decided.has(renamedKey(t)) ||
                  owedKeys.has(renamedKey(t)) ||
                  skippedKeys.has(renamedKey(t)) ||
                  retried.has(renamedKey(t)),
            );
            if (left.length !== tables.length) {
               if (left.length > 0) metadata[RENAMED_TABLES_KEY] = left;
               else delete metadata[RENAMED_TABLES_KEY];
               changed = true;
            }
            if (m.id === runId && write) {
               metadata[KEPT_TABLES_KEY] = present;
               changed = true;
            }
            if (changed) {
               await this.repository.updateMaterialization(m.id, { metadata });
            }
         }
      };
      // Each run as it is now, under the table lock, as the drops took their
      // time and a version's run may have marked it since. A version's run
      // lock holds that lock already.
      await (reader.versionId === undefined
         ? this.underTableLock(environmentId, packageName, record)
         : record());
      return present;
   }

   /**
    * The keptKeys of `tables` found gone, probed a few at a time. A table
    * whose site cannot be asked, or that a dialect may hide from the
    * session (Snowflake, MySQL: not visible need not mean gone), is not.
    */
   private async keptTablesGone(
      tables: KeptTable[],
      context: TableSiteContext,
   ): Promise<Set<string>> {
      const gone = new Set<string>();
      const queue = [...tables];
      const worker = async () => {
         for (let table = queue.shift(); table; table = queue.shift()) {
            const current = table;
            const exists = await atTableSite(current, context, async (site) =>
               capabilitiesOf(site.dialect).catalogHidesTables
                  ? undefined
                  : tableExistsAt(site, current.physicalTableName),
            ).catch(() => undefined);
            if (exists === false) {
               logger.info("No longer listing a kept table: it is gone", {
                  physicalTableName: current.physicalTableName,
               });
               gone.add(keptKey(current));
            }
         }
      };
      await Promise.all(
         Array.from(
            { length: Math.min(KEPT_PROBES_AT_ONCE, queue.length) },
            worker,
         ),
      );
      return gone;
   }

   /**
    * Decide each table recorded on the runs of `reader`'s serving line once:
    * kept by a guard of {@link reclaimRenamedTables} (logged, `retried` when
    * a later run may find that guard passing, and `kept` when it is
    * listed), else reclaimable, as an entry at its old place.
    */
   private decideRenamedTables(
      runs: Materialization[],
      run: Materialization,
      reader: ServingReader,
      /** Log each kept table's guard (the pass that acts on the decision). */
      log: boolean,
   ): {
      recordedOn: Materialization[];
      decided: Set<string>;
      retried: Set<string>;
      reclaimable: ManifestEntry[];
      kept: KeptTable[];
   } {
      // Where each table was recorded, so a decided one can be forgotten.
      const recordedOn = runs.filter(
         (m) =>
            m.status === "MANIFEST_FILE_READY" &&
            (m.id === run.id || readsRun(m, reader)) &&
            renamedTablesIn(m.metadata ?? null).length > 0,
      );
      const decided = new Set<string>();
      const retried = new Set<string>();
      const reclaimable: ManifestEntry[] = [];
      const kept: KeptTable[] = [];
      for (const table of recordedOn.flatMap((m) =>
         renamedTablesIn(m.metadata ?? null),
      )) {
         const key = renamedKey(table);
         if (decided.has(key)) continue;
         const guard = this.renamedTableGuard(table, run, runs, reader);
         decided.add(key);
         const entry: ManifestEntry = {
            sourceEntityId: table.sourceEntityId,
            physicalTableName: table.previousName,
            connectionName: table.connectionName,
            ...(previousDestinationOf(table)
               ? { storageDestinationName: previousDestinationOf(table) }
               : {}),
         };
         if (guard === undefined) {
            reclaimable.push(entry);
            continue;
         }
         // A guard that a later run may find passing keeps the record.
         if (isTransientGuard(guard)) retried.add(key);
         if (log) {
            logger.info("Keeping a table a readable name replaced", {
               physicalTableName: table.previousName,
               replacedBy: table.physicalTableName,
               guard,
            });
         }
         const reason = keptReasonOf(guard);
         if (reason) {
            kept.push({
               ...keptOf(entry, reason),
               ...(table.sourceName ? { sourceName: table.sourceName } : {}),
            });
         }
      }
      return { recordedOn, decided, retried, reclaimable, kept };
   }

   /**
    * Which guard of {@link reclaimRenamedTables} keeps `table`, or undefined
    * when none does ({@link renameVerdict} over what the runs say).
    */
   private renamedTableGuard(
      table: RenamedTable,
      run: Materialization,
      runs: Materialization[],
      reader: ServingReader,
   ): RenameGuard | undefined {
      const place = placeKey;
      const oldAt: Place = {
         connectionName: table.connectionName,
         storageDestinationName: previousDestinationOf(table),
      };
      const current = run.manifest?.entries?.[table.sourceEntityId];
      const serving = newestServingEntries(runs, reader);
      const served = serving[table.sourceEntityId];
      // An earlier auto-run of this package built it for this source,
      // there. A host's run named its tables itself.
      const builtIt = (m: Materialization) => {
         const e = m.manifest?.entries?.[table.sourceEntityId];
         return (
            e?.physicalTableName === table.previousName &&
            place(e) === place(oldAt)
         );
      };
      // By table segment alone (leafKey): a table's name does not say where
      // it is, and two places (two names for one DuckLake, a connection that
      // reaches a destination) can reach one table, which no config or probe
      // proves otherwise; nor does a container (on DuckDB `memory.t` and
      // `main.t` are one table).
      const namesIt = (e: ManifestEntry) =>
         !!e.physicalTableName &&
         leafKey(e.physicalTableName) === leafKey(table.previousName);
      const servedUnderName = Object.values(serving).filter(namesIt);
      return renameVerdict({
         replacementCommitted: !!current?.physicalTableName,
         replacementServed:
            served?.physicalTableName === current?.physicalTableName &&
            !!current &&
            place(served ?? {}) === place(current),
         builtByPackage: runs.some(
            (m) =>
               m.id !== run.id &&
               m.status === "MANIFEST_FILE_READY" &&
               m.mode !== "orchestrated" &&
               readsRun(m, reader) &&
               builtIt(m),
         ),
         servedThere: servedUnderName.some(
            (e) =>
               place(e) === place(oldAt) &&
               mayBeSameTable(e.physicalTableName, table.previousName),
         ),
         servedByLeaf: servedUnderName.length > 0,
         referencedElsewhere: runs.some(
            (m) =>
               m.status === "MANIFEST_FILE_READY" &&
               !readsRun(m, reader) &&
               Object.values(m.manifest?.entries ?? {}).some(namesIt),
         ),
         // An orchestrated run of another version, say.
         claimedByActiveRun: runs.some(
            (m) =>
               isActiveRun(m.status) &&
               tableNamesIn(m.metadata, WRITES_TABLES_KEY).some(
                  (name) => leafKey(name) === leafKey(table.previousName),
               ),
         ),
         publisherNamed: hasReservedTableSuffix(table.previousName),
      });
   }

   /**
    * Whether simulated materialization is on, which skips every reclaim: a
    * simulating server makes no materialization write. Logged, so a skipped
    * reclaim is visible. `occasion` names what would have started it.
    */
   private skippedUnderSimulation(occasion: string): boolean {
      if (!simulationActive()) return false;
      logger.info("Reclaim skipped: simulated materialization is on", {
         occasion,
      });
      return true;
   }

   /**
    * Reclaim what an archived or deleted version alone owns: the tables its
    * auto-runs built under `scope: version` (named for it, see
    * readableTableName). Started by the archive or the delete, off the
    * request path, after it committed; best-effort throughout, and tried
    * once.
    *
    * Left alone: a table any other run of the package still references; the
    * tables of an orchestrated run, whose names and lifetime the caller that
    * assigned them owns; and everything under `scope: package`, whose tables
    * the package's versions share. A run that
    * failed or was cancelled before it committed is reclaimed too: its
    * manifest names no table, so the tables it recorded writing before it
    * built are dropped instead (reclaimableEntries). The reclaimed runs are
    * then deleted, whether or not every drop succeeded, so an unarchived
    * version serves live until it is built again rather than binding to
    * tables that are gone; a table that could not be dropped is named in one
    * warning and left. A table only a loaded copy's binding kept is the one
    * exception: its run stays, naming only such tables, and the reclaim is
    * tried again (retryVetoedReclaims, the startup sweep) until nothing
    * binds them.
    *
    * Waits for the version's builds to settle (a delete stops its auto-runs), then runs
    * under the version's lock, and only while the version is still archived,
    * or deleted and not published again: an unarchive, a publish of the
    * version, and a run of it (which is refused while it is archived) take
    * the same lock.
    */
   async reclaimVersionTables(
      environmentName: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      return this.reclaimVersion(
         environmentName,
         packageName,
         versionId,
         false,
      );
   }

   /**
    * {@link reclaimVersionTables}; with `retry` (retryVetoedReclaims, a
    * retry of tables a binding kept), decided and dropped under the
    * package's lock as well, then the version's, so the bindings it reads
    * are the ones at the drop.
    */
   private async reclaimVersion(
      environmentName: string,
      packageName: string,
      versionId: string,
      retry: boolean,
   ): Promise<void> {
      return withReclaimReport(
         "version_archived",
         { environmentName, packageName, versionId },
         async () => {
            if (this.skippedUnderSimulation("version_archived")) return;
            try {
               const environment = await this.deps.host.getEnvironment(
                  parseEnvironmentName(environmentName),
                  false,
               );
               const versions = environment.getVersionService();
               if (!versions) return;
               const environmentId =
                  await this.resolveEnvironmentId(environmentName);
               await environment.versionBuildsSettled(packageName, versionId);
               const reclaim = async () => {
                  const row = await this.repository.getVersion(
                     environmentId,
                     packageName,
                     versionId,
                  );
                  if (row !== null && !row.archived) return;
                  await this.reclaimOwnedRuns(
                     environment,
                     environmentName,
                     environmentId,
                     packageName,
                     versionId,
                     row === null ? "deleted" : "archived",
                     true,
                  );
               };
               if (!retry) {
                  await versions.withVersionLock(
                     packageName,
                     versionId,
                     reclaim,
                  );
                  return;
               }
               // The package's lock, then the version's, in the run lock
               // order (run/README.md); the reclaim takes the table lock to
               // decide only, never across its DROPs (reclaimOwnedRuns).
               await this.underRunLock(
                  environment,
                  environmentId,
                  packageName,
                  undefined,
                  () =>
                     versions.withVersionLock(packageName, versionId, reclaim),
               );
            } catch (err) {
               logger.warn("Failed to reclaim a version's tables", {
                  environmentName,
                  packageName,
                  versionId,
                  code: errorCodeOf(err),
               });
            }
         },
      );
   }

   /**
    * Before a publish creates a version's row: reclaim now what a deleted
    * version of the same id still owes, when that delete's cleanup has not
    * run yet (it waits for the version's builds to settle, an orchestrated
    * one included). Otherwise the new version could bind those tables, and
    * its row clears the records naming them, leaving the tables to nothing.
    * Called holding the version's lock, so it neither takes the lock nor
    * waits: a run still settling is left, as reclaimOwnedRuns leaves it.
    * A run naming a table whose drop failed, or whose ownership could not
    * be read, is kept naming it, and the publish keeps it too
    * (OWES_DROPS_KEY), so the version's next reclaim tries it again.
    * With no such runs, it reclaims nothing. Takes the Environment, never
    * looks it up: a configured package publishes while the store is still
    * initializing, and a lookup would wait for that. Best-effort: never
    * throws.
    */
   async reclaimOwedNow(
      environment: MaterializationEnvironment,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      // The environment's name is read inside the pass, after the
      // simulation check: a simulated server reads nothing of it.
      return withReclaimReport("owed", { packageName, versionId }, async () => {
         if (this.skippedUnderSimulation("owed")) return;
         const environmentName = environment.getEnvironmentName();
         try {
            const environmentId =
               await this.resolveEnvironmentId(environmentName);
            await this.reclaimOwnedRuns(
               environment,
               environmentName,
               environmentId,
               packageName,
               versionId,
               "deleted",
               false,
            );
         } catch (err) {
            logger.warn("Failed to reclaim what a deleted version owed", {
               environmentName,
               packageName,
               versionId,
               code: errorCodeOf(err),
            });
         }
      });
   }

   /**
    * Before an unarchive puts a version back in service, holding the
    * version's lock while its row still says archived: probe each table its
    * kept committed runs name in a storage destination, and mark each one
    * found gone superseded (SUPERSEDED_TABLES_KEY) on the runs naming it, so
    * the version treats it as not built here. An extract then answers 409
    * `SOURCE_REFUSED` (`load-table-unbuilt`) until a build binds a
    * generation, and a stored table follows its fallback. A destination drop
    * does not count an archived version's runs as holders (docs/extracts.md),
    * so a host may drop such a table after the archive and before its
    * reclaim runs, which an unarchive then skips. A table whose existence
    * cannot be read (an unreachable destination, a failed probe) stays as
    * recorded. Best-effort: never throws.
    */
   async recheckUnarchivedVersion(
      environment: MaterializationEnvironment,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      // A simulating server makes no materialization write.
      if (simulationActive()) return;
      const environmentName = environment.getEnvironmentName();
      try {
         const environmentId = await this.resolveEnvironmentId(environmentName);
         // A host-driven version (host-owned, or bound to a host manifest)
         // serves its host's tables, never its runs': left alone.
         const row = await this.repository.getVersion(
            environmentId,
            packageName,
            versionId,
         );
         if (row && (row.hostOwned || row.manifestPath !== null)) return;
         const kept = async () =>
            (
               (await readRunHistory(
                  this.repository,
                  environmentId,
                  packageName,
                  { version: versionId },
               )) ?? []
            ).filter(
               (m) =>
                  m.version === versionId && m.status === "MANIFEST_FILE_READY",
            );
         const placeOf = (e: ManifestEntry) =>
            JSON.stringify([entryDestination(e), e.physicalTableName]);
         const tables = new Map<string, ManifestEntry>();
         for (const m of await kept()) {
            const superseded = new Set(
               tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY).map(leafKey),
            );
            for (const e of Object.values(m.manifest?.entries ?? {})) {
               if (!entryDestination(e) || !e.physicalTableName) continue;
               if (superseded.has(leafKey(e.physicalTableName))) continue;
               tables.set(placeOf(e), e);
            }
         }
         if (tables.size === 0) return;
         // Destination tables only, each read on a read-only session, with a
         // deadline: the version's lock is held meanwhile.
         const siteContext = {
            destinationFor: (name: string) => {
               try {
                  return environment.getStorageDestination(name);
               } catch (error) {
                  logger.warn(
                     "An unarchived version's storage destination is not configured: its tables are left as recorded",
                     {
                        environmentName,
                        packageName,
                        versionId,
                        storageDestinationName: name,
                        code: errorCodeOf(error),
                     },
                  );
                  return undefined;
               }
            },
            get environmentPath() {
               return environment.getEnvironmentPath();
            },
         };
         // One deadline for every probe: past it, nothing is marked and the
         // unarchive goes on, the records as they were.
         const deadline =
            Date.now() +
            (this.deps.destinationProbeTimeoutMs ??
               DESTINATION_PROBE_TIMEOUT_MS);
         const gone = new Set<string>();
         let unchecked = 0;
         for (const [place, e] of tables) {
            const exists = await destinationTableExists(
               siteContext,
               entryDestination(e)!,
               e.physicalTableName,
               async (site, name) => {
                  if (capabilitiesOf(site.dialect).catalogHidesTables) {
                     return undefined;
                  }
                  try {
                     return await tableExistsAt(site, name);
                  } catch (error) {
                     logger.warn(
                        "Could not probe an unarchived version's destination table: it is left as recorded",
                        {
                           environmentName,
                           packageName,
                           versionId,
                           storageDestinationName: entryDestination(e),
                           code: errorCodeOf(error),
                        },
                     );
                     return undefined;
                  }
               },
               Math.max(1, deadline - Date.now()),
            );
            if (Date.now() >= deadline) {
               logger.warn(
                  "Re-checking an unarchived version's destination tables timed out: none is marked",
                  { environmentName, packageName, versionId },
               );
               return;
            }
            if (exists === undefined) unchecked++;
            if (exists !== false) continue;
            gone.add(place);
            logger.warn(
               "An unarchived version's run names a destination table that is gone: it is not built here until a build replaces it",
               {
                  environmentName,
                  packageName,
                  versionId,
                  physicalTableName: e.physicalTableName,
                  storageDestinationName: entryDestination(e),
               },
            );
         }
         if (unchecked > 0) {
            logger.warn(
               "Some of an unarchived version's destination tables could not be checked: they are left as recorded",
               { environmentName, packageName, versionId, unchecked },
            );
         }
         if (gone.size === 0) return;
         await this.underTableLock(environmentId, packageName, async () => {
            for (const m of await kept()) {
               const marked = tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY);
               const missing = Object.values(m.manifest?.entries ?? {})
                  .filter((e) => entryDestination(e) && gone.has(placeOf(e)))
                  .map((e) => e.physicalTableName)
                  .filter((t) => !marked.includes(t));
               if (missing.length === 0) continue;
               await this.repository.updateMaterialization(m.id, {
                  metadata: {
                     ...(m.metadata ?? {}),
                     [SUPERSEDED_TABLES_KEY]: [
                        ...new Set([...marked, ...missing]),
                     ],
                  },
               });
            }
         });
      } catch (err) {
         logger.warn(
            "Could not re-check the destination tables of an unarchived version",
            {
               environmentName,
               packageName,
               versionId,
               code: errorCodeOf(err),
            },
         );
      }
   }

   /**
    * After a version is deleted: stop its own running auto-runs, then reclaim
    * what it alone owns, as an archive does (see reclaimVersionTables, which
    * waits for its builds to settle first). An orchestrated run is left to the
    * caller that instructed it, as its tables are. Best-effort: never throws.
    */
   async cleanUpDeletedVersion(
      environmentName: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      return withReclaimReport(
         "version_deleted",
         { environmentName, packageName, versionId },
         async () => {
            if (this.skippedUnderSimulation("version_deleted")) return;
            try {
               await this.stopVersionRuns(
                  environmentName,
                  packageName,
                  versionId,
               );
            } catch (err) {
               logger.warn("Failed to stop a deleted version's builds", {
                  environmentName,
                  packageName,
                  versionId,
                  code: errorCodeOf(err),
               });
            }
            await this.reclaimVersionTables(
               environmentName,
               packageName,
               versionId,
            );
         },
      );
   }

   /**
    * A package delete's reclaim, fail-closed (composite 2's fail-closed
    * mode, with composite 6P): drop the tables of every
    * auto-run of the package, of every version and of its unversioned
    * slot, whatever its `scope`, and delete those runs. Called by the
    * delete holding the package's lock and every version's, after its
    * runs were aborted and settled, and before anything of the package is
    * removed. Host-owned tables are untouched: an orchestrated run's
    * tables, and a table a host's registered manifest names, are kept.
    *
    * Throws {@link PackageVersionError} `DELETE_INCOMPLETE` when anything
    * it owns is left: an auto-run still active, a loaded copy of another
    * package or a registered manifest that cannot say which tables it
    * holds, or a table whose drop failed or whose ownership mark could not
    * be read. A run naming such a table stays, naming only it, so the
    * retry the caller is told to make drops it; what was dropped is not
    * tried again. Under simulation nothing is reclaimed (a simulating
    * server refuses the delete of a package that has run records).
    */
   async reclaimDeletingPackage(
      environment: MaterializationEnvironment,
      packageName: string,
   ): Promise<void> {
      if (simulationActive()) return;
      const environmentName = environment.getEnvironmentName();
      return withReclaimReport(
         "package_deleted",
         { environmentName, packageName },
         async () => {
            const environmentId =
               await this.resolveEnvironmentId(environmentName);
            const incomplete = (why: string) =>
               new PackageVersionError(
                  "DELETE_INCOMPLETE",
                  `Package ${packageName} in environment ${environmentName} was not deleted: ${why}. ` +
                     `Nothing of it was removed; delete it again to finish.`,
               );
            const owned = (listed: Materialization[]) =>
               listed.filter((m) => m.mode === "auto");
            const firstRead =
               (await readRunHistory(
                  this.repository,
                  environmentId,
                  packageName,
               )) ?? [];
            if (owned(firstRead).length === 0) return;
            const firstReclaimed = new Set(owned(firstRead).map((m) => m.id));
            const kept = await this.keepSet(
               environment,
               environmentId,
               firstRead,
               {
                  references: (other) => !firstReclaimed.has(other.id),
                  exceptPackage: packageName,
               },
            );
            if ("unknownCopy" in kept) {
               throw incomplete(
                  `which tables ${kept.unknownCopy} holds cannot be told, so none of the package's tables could be dropped`,
               );
            }
            // A version's copy, else the package's loaded unversioned
            // copy, else the environment's connection: never through
            // getPackage, whose lock this delete holds.
            const connectionFor = (version: string | null) => {
               const pkg =
                  version !== null
                     ? environment.peekVersion(packageName, version)
                     : environment
                          .getLoadedPackages()
                          .find((p) => p.getPackageName() === packageName);
               return resolverThrough(environment, pkg);
            };
            const withDropClaims =
               this.deps.withDropClaims ??
               (async <D, T>(
                  environmentId: string,
                  packageName: string,
                  decide: () => Promise<{
                     tables: readonly string[];
                     decided: D;
                  }>,
                  drop: (decided: D) => Promise<T>,
               ): Promise<T> => {
                  const withTableLock =
                     this.deps.withTableLock ??
                     (<U>(_i: string, _p: string, fn: () => Promise<U>) =>
                        fn());
                  const { decided } = await withTableLock(
                     environmentId,
                     packageName,
                     decide,
                  );
                  return drop(decided);
               });
            const owedTables = await withDropClaims(
               environmentId,
               packageName,
               async () => {
                  const listed =
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? [];
                  const runs = owned(listed);
                  const active = runs.find((m) => isActiveRun(m.status));
                  if (active) {
                     throw incomplete(
                        `its build ${active.id} is still running`,
                     );
                  }
                  const reclaimed = new Set(runs.map((m) => m.id));
                  const stillReferenced = new Set([
                     ...kept.keep,
                     ...tablesStillReferenced(
                        listed,
                        (o) => !reclaimed.has(o.id),
                     ),
                     ...tablesIngested(listed),
                     ...activeWrites(listed).map(leafReferenceKey),
                  ]);
                  const tables = runs
                     .flatMap((m) => reclaimableEntries(m))
                     .map((e) => e.physicalTableName)
                     .filter(
                        (t) => t && !stillReferenced.has(leafReferenceKey(t)),
                     );
                  return {
                     tables,
                     decided: { listed, runs, reclaimed, stillReferenced },
                  };
               },
               ({ listed, runs, reclaimed, stillReferenced }) =>
                  this.dropDeletingPackageRuns(
                     environment,
                     environmentName,
                     packageName,
                     { listed, runs, reclaimed, stillReferenced },
                     connectionFor,
                  ),
            );
            if (owedTables.length > 0) {
               throw incomplete(
                  `${owedTables.length} of its warehouse tables could not be dropped (${owedTables.join(", ")})`,
               );
            }
         },
      );
   }

   /**
    * The drops of {@link reclaimDeletingPackage}, as it decided them; no
    * lock but the delete's held. Each run whose tables all went is
    * deleted; one that owes a table stays naming only what it owes.
    * Returns the tables owed.
    */
   private async dropDeletingPackageRuns(
      environment: MaterializationEnvironment,
      environmentName: string,
      packageName: string,
      {
         listed,
         runs,
         reclaimed,
         stillReferenced,
      }: {
         listed: Materialization[];
         runs: Materialization[];
         reclaimed: Set<string>;
         stillReferenced: Set<string>;
      },
      connectionFor: (
         version: string | null,
      ) => (name: string) => Promise<MalloyConnection | undefined>,
   ): Promise<string[]> {
      const owedTables: string[] = [];
      const droppedGenerations: ManifestEntry[] = [];
      for (const m of ingestedLast(runs)) {
         const skipped: ManifestEntry[] = [];
         const entries = reclaimableEntries(m);
         const owed = await this.deps.dropManifestEntries(
            environment,
            environmentName,
            packageName,
            m.id,
            "reclaim",
            entries,
            stillReferenced,
            connectionFor(m.version),
            skipped,
            // The package's own auto-run generations: it is going.
            true,
            undefined,
            // A delete: a table no retry could reach does not hold it.
            true,
         );
         droppedGenerations.push(
            ...entries.filter(
               (e) =>
                  isExtractGeneration(e) &&
                  !skipped.includes(e) &&
                  !owed.includes(e),
            ),
         );
         if (owed.length === 0) {
            await this.repository.deleteMaterialization(m.id);
            continue;
         }
         owedTables.push(...owed.map((e) => e.physicalTableName));
         await this.repository.updateMaterialization(m.id, {
            manifest: {
               ...(m.manifest ?? {}),
               entries: Object.fromEntries(
                  owed.map((e) => [e.sourceEntityId, e]),
               ),
            } as Materialization["manifest"],
            metadata: {
               ...withWriteTargets(m.metadata ?? null, []),
               [SUPERSEDED_TABLES_KEY]: [
                  ...new Set([
                     ...tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY),
                     ...owed.map((e) => e.physicalTableName),
                  ]),
               ],
            },
         });
      }
      await expireDroppedGenerations(
         environment,
         droppedGenerations,
         listed.filter((other) => !reclaimed.has(other.id)),
      );
      if (owedTables.length > 0) {
         logger.warn(
            "A package delete left tables it could not drop; the package is kept, and a retry of the delete tries them again",
            { environmentName, packageName, tables: owedTables },
         );
      } else {
         logger.info("Reclaimed a deleted package's tables", {
            environmentName,
            packageName,
            runs: runs.length,
         });
      }
      return owedTables;
   }

   /**
    * Stop every auto-run of a version that has not settled, as stopping each
    * one does (see MaterializationService.stopMaterialization), without
    * looking the version up: it is already deleted.
    */
   private async stopVersionRuns(
      environmentName: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      const environmentId = await this.resolveEnvironmentId(environmentName);
      const runs = await readRunHistory(
         this.repository,
         environmentId,
         packageName,
         { version: versionId },
      );
      for (const m of runs) {
         if (m.mode !== "auto" || !isActiveRun(m.status)) {
            continue;
         }
         await this.deps.lifecycle.cancel(m.id);
      }
   }

   /**
    * Drop the tables of a version's own committed or failed auto-runs that no
    * other run references, and delete those runs, once each: a table that
    * could not be dropped is named in a warning and left. Called holding the
    * version's lock, with the version archived or deleted, so nothing serves
    * those tables or writes them.
    */
   private async reclaimOwnedRuns(
      environment: MaterializationEnvironment,
      environmentName: string,
      environmentId: string,
      packageName: string,
      versionId: string,
      ended: "archived" | "deleted",
      /**
       * Keep a run whose tables only a binding kept, to be retried (an
       * archive or a delete). False before a publish of a freed version id
       * (reclaimOwedNow): a deleted version is bound by no copy, and every
       * run it tried is deleted, so the new version never binds the old
       * version's tables, except one still owing a drop, kept superseded
       * and flagged for the publish to keep (OWES_DROPS_KEY).
       */
      keepVetoed: boolean,
   ): Promise<void> {
      // A first read, outside the table lock, for what the bindings and the
      // registered manifests keep (keepSet reads them over the network). The
      // version is out of service, so it starts no run; another version's
      // host run may name its tables, which the decision under the lock
      // reads again.
      const firstRead =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      const ownedRuns = (listed: Materialization[]) =>
         listed.filter(
            (m) =>
               m.version === versionId &&
               isVersionOwnedRun(m) &&
               m.mode === "auto" &&
               !isActiveRun(m.status),
         );
      if (ownedRuns(firstRead).length === 0) return;
      const firstReclaimed = new Set(ownedRuns(firstRead).map((m) => m.id));
      // A table another run references or writes, or a loaded copy is
      // bound to (a host's manifest, an extract generation it serves), is
      // kept.
      const kept = await this.keepSet(environment, environmentId, firstRead, {
         references: (other) => !firstReclaimed.has(other.id),
      });
      if ("unknownCopy" in kept) {
         // Which tables it serves cannot be told: nothing is reclaimed.
         logger.warn(
            "A retired version's tables are kept: a loaded copy or a registered build manifest cannot say which tables it holds",
            { environmentId, packageName, copy: kept.unknownCopy },
         );
         return;
      }
      // Never through getPackage: the version is out of service, and its
      // package-local duckdb went with its unload.
      const connectionFor = await this.connectionResolverFor(
         environment,
         packageName,
         versionId,
      );
      const withDropClaims =
         this.deps.withDropClaims ??
         (async <D, T>(
            environmentId: string,
            packageName: string,
            decide: () => Promise<{ tables: readonly string[]; decided: D }>,
            drop: (decided: D) => Promise<T>,
         ): Promise<T> => {
            const withTableLock =
               this.deps.withTableLock ??
               (<U>(_i: string, _p: string, fn: () => Promise<U>) => fn());
            const { decided } = await withTableLock(
               environmentId,
               packageName,
               decide,
            );
            return drop(decided);
         });
      // Decided under the package's table lock, from the runs as they stand
      // then: what another run claims is kept, and each table it will drop
      // is claimed for the drop, so no run's claim takes it from here until
      // the drops settle. No lock is held across the DROPs (F5).
      return withDropClaims(
         environmentId,
         packageName,
         async () => {
            const listed =
               (await readRunHistory(
                  this.repository,
                  environmentId,
                  packageName,
               )) ?? [];
            const runs = ownedRuns(listed);
            const reclaimed = new Set(runs.map((m) => m.id));
            const stillReferenced = new Set([
               ...kept.keep,
               ...tablesStillReferenced(listed, (o) => !reclaimed.has(o.id)),
               ...tablesIngested(listed),
               ...activeWrites(listed).map(leafReferenceKey),
            ]);
            const tables = runs
               .flatMap((m) => reclaimableEntries(m))
               .map((e) => e.physicalTableName)
               .filter((t) => t && !stillReferenced.has(leafReferenceKey(t)));
            return {
               tables,
               decided: { listed, runs, reclaimed, stillReferenced },
            };
         },
         ({ listed, runs, reclaimed, stillReferenced }) =>
            this.dropOwnedRuns(
               environment,
               environmentName,
               packageName,
               versionId,
               ended,
               keepVetoed,
               {
                  listed,
                  runs,
                  reclaimed,
                  stillReferenced,
                  kept,
                  connectionFor,
               },
            ),
      );
   }

   /** The drops and run deletions of {@link reclaimOwnedRuns}, as it decided them; no lock held. */
   private async dropOwnedRuns(
      environment: MaterializationEnvironment,
      environmentName: string,
      packageName: string,
      versionId: string,
      ended: "archived" | "deleted",
      keepVetoed: boolean,
      {
         listed,
         runs,
         reclaimed,
         stillReferenced,
         kept,
         connectionFor,
      }: {
         listed: Materialization[];
         runs: Materialization[];
         reclaimed: Set<string>;
         stillReferenced: Set<string>;
         kept: { keep: Set<string>; boundOnly: Set<string> };
         connectionFor: Awaited<ReturnType<Reclaimer["connectionResolverFor"]>>;
      },
   ): Promise<void> {
      if (runs.length === 0) return;
      const droppedGenerations: ManifestEntry[] = [];
      for (const m of ingestedLast(runs)) {
         const skipped: ManifestEntry[] = [];
         const entries = reclaimableEntries(m);
         const owed = await this.deps.dropManifestEntries(
            environment,
            environmentName,
            packageName,
            m.id,
            "reclaim",
            entries,
            stillReferenced,
            connectionFor,
            skipped,
            // An archived or deleted version's own auto-run generations.
            true,
         );
         droppedGenerations.push(
            ...entries.filter(
               (e) =>
                  isExtractGeneration(e) &&
                  !skipped.includes(e) &&
                  !owed.includes(e),
            ),
         );
         // A table only a loaded copy's binding kept stays owed: the run
         // stays, naming only those tables, so a later reclaim of the
         // version (retryVetoedReclaims, or the startup sweep) drops them
         // once nothing binds them. They are marked superseded on it, so
         // the run is a cleanup record only: an unarchived version neither
         // serves nor extends them (newestServingEntries,
         // newestIncrementalEntries): until a build, its stored sources
         // follow their fallback and its extracts are refused unbuilt.
         //
         // So does a table whose drop failed or whose ownership mark could
         // not be read (`owed`), on every path: the run stays naming it, so
         // a later reclaim tries it again rather than leaving it named by no
         // run. Before a publish of a freed version id (`keepVetoed` false)
         // the run is flagged so the publish keeps it (OWES_DROPS_KEY); the
         // new version then reclaims it when it is archived or deleted.
         const bound = keepVetoed
            ? skipped.filter(
                 (e) =>
                    // Never dropped, so no later reclaim needs its record.
                    !heldByIngest(stillReferenced, e) &&
                    kept.boundOnly.has(leafReferenceKey(e.physicalTableName)),
              )
            : [];
         const vetoed = [...bound, ...owed];
         if (vetoed.length > 0) {
            await this.repository.updateMaterialization(m.id, {
               manifest: {
                  ...(m.manifest ?? {}),
                  entries: Object.fromEntries(
                     vetoed.map((e) => [e.sourceEntityId, e]),
                  ),
               } as Materialization["manifest"],
               metadata: {
                  ...withWriteTargets(m.metadata ?? null, []),
                  [SUPERSEDED_TABLES_KEY]: [
                     ...new Set([
                        ...tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY),
                        ...vetoed.map((e) => e.physicalTableName),
                     ]),
                  ],
                  ...(keepVetoed ? {} : { [OWES_DROPS_KEY]: true }),
               },
            });
            if (bound.length > 0) {
               logger.info(
                  "Reclaiming a version kept tables a loaded copy is bound to; they are tried again once nothing binds them",
                  {
                     environmentName,
                     packageName,
                     versionId,
                     cause: ended,
                     runId: m.id,
                     tables: bound.map((e) => e.physicalTableName),
                  },
               );
            }
         } else {
            await this.repository.deleteMaterialization(m.id);
         }
         if (owed.length > 0) {
            logger.warn(
               "Reclaiming a version left tables it could not drop; they are tried again",
               {
                  environmentName,
                  packageName,
                  versionId,
                  cause: ended,
                  runId: m.id,
                  tables: owed.map((e) => e.physicalTableName),
               },
            );
         }
      }
      await expireDroppedGenerations(
         environment,
         droppedGenerations,
         listed.filter((other) => !reclaimed.has(other.id)),
      );
      logger.info(
         `Reclaimed ${ended === "archived" ? "an archived" : "a deleted"} version's tables`,
         {
            environmentName,
            packageName,
            versionId,
            runs: runs.length,
         },
      );
   }

   /**
    * Once an auto-run of the package committed, and its loaded copies may
    * have rebound off a table: reclaim again each archived or deleted
    * version of the package whose own auto-runs are still recorded, which
    * is a version whose reclaim kept tables a loaded copy was bound to
    * (reclaimOwnedRuns), or one whose reclaim has not run yet. Started off
    * the run's path; best-effort, never throws.
    */
   async retryVetoedReclaims(
      environmentName: string,
      packageName: string,
   ): Promise<void> {
      if (simulationActive()) return;
      try {
         const environmentId = await this.resolveEnvironmentId(environmentName);
         const runs =
            (await readRunHistory(
               this.repository,
               environmentId,
               packageName,
            )) ?? [];
         for (const { versionId } of await this.versionsOwingReclaim(
            environmentId,
            runs,
         )) {
            await this.reclaimVersion(
               environmentName,
               packageName,
               versionId,
               true,
            );
         }
      } catch (err) {
         logger.warn("Failed to retry a version's kept tables", {
            environmentName,
            packageName,
            code: errorCodeOf(err),
         });
      }
   }

   /**
    * Each version, once, with its own auto-runs still recorded among `runs`
    * while it is archived, or deleted (it has no row, even when its package
    * went with it): a reclaim that has not run, or kept tables a loaded copy
    * was bound to.
    */
   private async versionsOwingReclaim(
      environmentId: string,
      runs: Materialization[],
   ): Promise<{ packageName: string; versionId: string }[]> {
      const rows =
         await this.repository.listVersionsByEnvironment(environmentId);
      const held = new Set(
         rows.map((row) => `${row.packageName}@${row.versionId}`),
      );
      const archived = new Set(
         rows
            .filter((row) => row.archived)
            .map((row) => `${row.packageName}@${row.versionId}`),
      );
      const owing = new Map<
         string,
         { packageName: string; versionId: string }
      >();
      for (const m of runs) {
         if (!isVersionOwnedRun(m) || m.version === null || m.mode !== "auto") {
            continue;
         }
         const key = `${m.packageName}@${m.version}`;
         if (archived.has(key) || !held.has(key)) {
            owing.set(key, {
               packageName: m.packageName,
               versionId: m.version,
            });
         }
      }
      return [...owing.values()];
   }

   /**
    * Finish, once the environments have loaded, a reclaim that a crash cut
    * short, or one that kept tables a loaded copy was bound to: every
    * archived version that still has its own auto-runs, and every deleted
    * version whose own auto-runs are still recorded, across the
    * environments this server holds. A reclaim deletes the runs it tried,
    * whatever came of its drops, except a run naming a table a binding
    * kept. Best-effort, one at a time.
    */
   async reclaimArchivedVersions(): Promise<void> {
      return withReclaimReport("startup", {}, async () => {
         if (this.skippedUnderSimulation("startup")) return;
         for (const environment of this.deps.host.getLoadedEnvironments()) {
            const environmentName = environment.getEnvironmentName();
            try {
               const environmentId =
                  await this.resolveEnvironmentId(environmentName);
               const toFinish = await this.versionsOwingReclaim(
                  environmentId,
                  await this.repository.listEnvironmentMaterializations(
                     environmentId,
                  ),
               );
               for (const { packageName, versionId } of toFinish) {
                  await this.reclaimVersionTables(
                     environmentName,
                     packageName,
                     versionId,
                  );
               }
            } catch (err) {
               logger.warn("Failed to finish reclaiming versions at startup", {
                  environmentName,
                  code: errorCodeOf(err),
               });
            }
         }
      });
   }
}

/** A loaded copy of a package, and the tables it is bound to: undefined when it cannot say. */
interface LoadedCopy {
   label: string;
   packageName: string;
   /** Absent for the package's unversioned slot. */
   versionId?: string;
   names: string[] | undefined;
}

/** The host methods that say what a loaded copy is bound to. */
type BindingKind = "boundTableNames" | "boundStorageTableNames";

const BINDING_KINDS: readonly BindingKind[] = [
   "boundTableNames",
   "boundStorageTableNames",
];

/** A {@link LoadedCopy}'s names in one binding kind. */
interface BoundCopy extends LoadedCopy {
   kind: BindingKind;
}

/** Where a manifest entry's table lives. */
type ManifestEntryPlace = Pick<
   ManifestEntry,
   "connectionName" | "storageDestinationName"
>;

/** What the run records say about a table a caller drops. */
interface DropEvidence {
   /** The run `materializationId` names committed, and built it at the site. */
   namedRecordsIt: boolean;
   /** A terminal run's manifest entry recording it at the site. */
   recorded?: ManifestEntry;
   /**
    * Else, a run's recorded write of it there (a failed build's table),
    * which names a table the run may never have built.
    */
   written?: ManifestEntry;
}

/**
 * Where a caller's drop reaches its table ({@link Reclaimer.dropRecordedTable}):
 * a connection's table, or a storage destination's. The site says how a
 * recorded or bound name may be the table, whose runs hold it, and how it is
 * dropped; the guards are the drop's own.
 */
interface DropSite {
   /** The table, as a refusal names it. */
   where: string;
   /** Whether a recorded or bound name may be the table (fails closed). */
   names(physicalTableName: string): boolean;
   /** Narrows a recorded entry to the site's place; absent, any place. */
   place?(e: ManifestEntryPlace): boolean;
   /** Whether an entry records exactly this table here: the proof it is the package's. */
   recordsHere(e: ManifestEntry): boolean;
   /** The binding kinds checked, the site's own first. */
   kinds: readonly BindingKind[];
   /**
    * Whether a committed run of an archived or deleted version holds the
    * table. A destination's do not (docs/extracts.md), so a host's retention of an
    * incremental chain is not blocked by archived versions' runs.
    */
   archivedRunsHold: boolean;
   /** The drop, once the guards pass. */
   drop(evidence: DropEvidence): Promise<"dropped" | "absent">;
}

/**
 * The tables `pkg` is bound to, by host method `method`; undefined for a
 * host object without it (one built against older types, or plain JS),
 * which is then taken to be bound to every table.
 */
function boundNames(
   pkg: MaterializationPackage,
   method: BindingKind,
): string[] | undefined {
   const read = (pkg as Partial<MaterializationPackage>)[method];
   if (typeof read !== "function") return undefined;
   return method === "boundStorageTableNames"
      ? pkg.boundStorageTableNames()
      : pkg.boundTableNames();
}

/** A drop refused because `label`'s host cannot say which tables it is bound to. */
function unknownBindings(
   table: string,
   label: string,
   method: string,
   heldBy?: TableHeldBy,
): MaterializedTableDropRefusedError {
   return new MaterializedTableDropRefusedError(
      "TABLE_IN_USE",
      `${table} is not dropped (TABLE_IN_USE): ${label} cannot say which ` +
         `tables it is bound to (its host does not implement ${method}), so ` +
         `it may be serving it.`,
      heldBy,
   );
}

/** A loaded copy, as the holder a `TABLE_IN_USE` names. */
function boundHolder(copy: LoadedCopy): TableHeldBy {
   return {
      packageName: copy.packageName,
      ...(copy.versionId !== undefined ? { versionId: copy.versionId } : {}),
      loaded: true,
      via: "binding",
   };
}

/**
 * Whether a copy of the package's version `versionId` (its unversioned slot
 * when absent) is in memory now. Never loads anything.
 */
function isLoadedCopy(
   environment: MaterializationEnvironment,
   packageName: string,
   versionId: string | undefined,
): boolean {
   const port = environment as Partial<MaterializationEnvironment>;
   if (versionId !== undefined) {
      return (
         typeof port.peekVersion === "function" &&
         port.peekVersion.call(environment, packageName, versionId) !==
            undefined
      );
   }
   return (
      typeof port.getLoadedPackages === "function" &&
      port.getLoadedPackages
         .call(environment)
         .some((pkg) => pkg.getPackageName() === packageName)
   );
}

/** Whether an entry names a table the drop's site may be. */
function namesAtSite(
   site: Pick<DropSite, "place" | "names">,
   e: { physicalTableName?: string | null } & ManifestEntryPlace,
): boolean {
   return (
      !!e.physicalTableName &&
      (site.place?.(e) ?? true) &&
      site.names(e.physicalTableName)
   );
}

/** A registered manifest a drop read before its locks: its entries, or why it could not be read. */
interface RegisteredManifestRead {
   holder: RegisteredManifest;
   entries?: ({ physicalTableName: string } & ManifestEntryPlace)[];
   error?: string;
   /** The location holds no usable manifest (`ManifestUnusableError`): a retry fails the same way. */
   permanent?: boolean;
}

/** How many registered manifests one drop reads at a time. */
const REGISTERED_MANIFEST_READS = 8;

/**
 * What {@link Reclaimer.dropRecordedTable} read of the registered manifests
 * before its locks; `unknown` when the environment cannot list them.
 */
type RegisteredManifestsRead =
   | { unknown: true }
   | { unknown?: false; read: RegisteredManifestRead[] };

/**
 * The registered manifests that hold a table at the site: every one, but an
 * archived version's only where the site's archived runs hold
 * (`archivedRunsHold`), so manifests hold as runs do.
 */
function holdingManifests(
   all: readonly RegisteredManifest[],
   site: Pick<DropSite, "archivedRunsHold">,
): RegisteredManifest[] {
   return all.filter((m) => site.archivedRunsHold || !m.archived);
}

/** One registered manifest's identity, to tell the set read before the locks from the one under them. */
function manifestKey(m: RegisteredManifest): string {
   return JSON.stringify([
      m.packageName,
      m.versionId ?? null,
      m.manifestLocation,
      m.unreadable ?? null,
   ]);
}

/** A registered manifest, as a refusal names it. */
function manifestLabel(m: RegisteredManifest): string {
   return m.versionId !== undefined
      ? `version ${m.versionId} of package '${m.packageName}'`
      : `package '${m.packageName}'`;
}

/** A registered manifest, as the holder a `TABLE_IN_USE` names. */
function manifestHolder(m: RegisteredManifest): TableHeldBy {
   return {
      packageName: m.packageName,
      ...(m.versionId !== undefined ? { versionId: m.versionId } : {}),
      loaded: m.loaded,
      via: "manifest",
   };
}

/**
 * Reach a run's connection through `pkg`, the loaded copy the build used,
 * or, with none loaded, through the environment: a package-local `duckdb`
 * went with its copy's unload (undefined: nothing to drop there).
 */
function resolverThrough(
   environment: MaterializationEnvironment,
   pkg:
      | { getMalloyConnection(name: string): Promise<MalloyConnection> }
      | undefined,
): (name: string) => Promise<MalloyConnection | undefined> {
   if (pkg) return (name) => pkg.getMalloyConnection(name);
   return async (name) =>
      name === "duckdb" ? undefined : environment.getMalloyConnection(name);
}
