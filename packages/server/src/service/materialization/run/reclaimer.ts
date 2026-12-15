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

import { errorCodeOf } from "../../../error_code";
import {
   dropVerdict,
   droppedGenerationSnapshots,
   generationKept,
   isExtractGeneration,
   isTransientGuard,
   keptReasonOf,
   renameVerdict,
   supersededGenerations,
   type RenameGuard,
} from "../domain/table_ledger";
import { entryGeneration } from "../domain/extract_generation";
import { settings } from "../../../settings";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import {
   databaseAccessFailure,
   InvalidArgumentError,
   MaterializationConflictError,
   MaterializationNotFoundError,
   MaterializedTableDropRefusedError,
   TableNotFoundError,
} from "../../../errors";
import { logger } from "../../../logger";
import { UnquotableIdentifierError } from "../../quoting";
import {
   recordDropTables,
   reportReclaimKept,
   withReclaimReport,
} from "./run_telemetry";
import type { DropOccasion } from "../../../materialization_metrics";
import {
   isSweptRun,
   Materialization,
} from "../../../storage/DatabaseInterface";
import { errMessage } from "../../../utils";
import { parseEnvironmentName, parsePackageName } from "../../identity";
import type { ApiConnection } from "../../model";
import type { QueryMetadata } from "../../query_metadata";
import { resolveEnvironmentId } from "../../resolve_environment";
import { refuseUnderSimulation, simulationActive } from "../../simulation";
import {
   isVersionOwnedRun,
   newestServingEntries,
   readsRun,
   type ServingReader,
   tableNamesIn,
   WRITES_TABLES_KEY,
   WRITES_TARGETS_KEY,
   writeTargetsIn,
   type WriteTarget,
} from "../../versions/materialization_scope";
import type {
   MaterializationEnvironment,
   MaterializationPackage,
   MaterializationHost,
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
   dropStorageTable as dropDestinationTableSql,
   expireGenerationSnapshots,
   listStorageTables,
} from "./storage_admin";
import { backupNameOf, stagingNameOf } from "./build_table_names";
import { BuildEnvironment } from "./build_upstreams";
import { statementRunOptions } from "./build_query_tag";
import { isActiveRun } from "./run_status";
import { redactConnectionSecrets } from "./connection_redaction";
import { packageOwner } from "./table_mark_sql";
import {
   ownedElsewhere,
   markedFor,
   tableExistsAt,
   type TableHolder,
   withOwnedNameLock,
} from "./table_ownership";
import { ownedTableProbeSql } from "./warehouse_sql";
import { dependedOn } from "./database_build_strategy";
import { onWritableConnection } from "./managed_build";
import {
   atTableSite,
   databaseTableSite,
   type TableSiteContext,
} from "./table_site";
import { capabilitiesOf } from "../domain/dialect";
import { type RunLifecycle } from "./run_lifecycle";
import {
   leafKey,
   mayBeSameTable,
   recordedTableKey,
   referencedTableKey,
} from "../domain/physical_table";
import { previousDestinationOf, type RenamedTable } from "./run_instructions";
import { hasReservedTableSuffix } from "../domain/table_name";
import { destinationSchemaOf } from "../domain/storage_table_path";
import { readRunHistory } from "../../versions/run_history";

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

/** When a committed run committed; the serving line is ordered by it. */
function committedAt(m: Materialization): number {
   return (m.completedAt ?? m.createdAt).getTime();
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
export const SUPERSEDED_GRACE_FLOOR_MS = 60 * 60 * 1000;

/** Whether two maps hold the same keys. */
function sameKeys(a: Map<string, unknown>, b: Map<string, unknown>): boolean {
   return a.size === b.size && [...a.keys()].every((k) => b.has(k));
}

/**
 * The generation tables among `tables` (each a list of the generations on
 * one table) still in their destinations, by {@link recordedTableKey} of
 * each list's first entry: one read-only listing per destination, so a
 * reclaim never drops, or logs as reclaimed, a table already gone. A
 * destination that cannot be listed, or is no longer configured, holds none.
 */
async function presentGenerationTables(
   environment: BuildEnvironment,
   tables: readonly (readonly ManifestEntry[])[],
): Promise<Set<string>> {
   const present = new Set<string>();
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
         const listed = new Set(
            (
               await listStorageTables({
                  destinationName,
                  destinationConnection,
                  schemaName: destinationSchemaOf(destinationConnection),
                  environmentPath: environment.getEnvironmentPath(),
               })
            ).map((t) => t.toLowerCase()),
         );
         for (const e of entries) {
            if (listed.has(leafKey(e.physicalTableName))) {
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
   return present;
}

/**
 * The tables an archived version's run owes back: its manifest's entries, and
 * every table it recorded writing (WRITES_TARGETS_KEY) that the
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
export const SWEPT_DROP_DEADLINE_MS = 60_000;

/** The `code` logged when a reclaim of swept runs reaches {@link SWEPT_DROP_DEADLINE_MS}. */
export const SWEPT_DROP_TIMED_OUT_CODE = "swept_drop_timed_out";

/**
 * Set on a swept run once {@link Reclaimer.reclaimSweptRunTables} has
 * decided every table it owed: it is not decided again.
 */
const SWEPT_RECLAIMED_KEY = "sweptReclaimed";

/**
 * The tables swept auto-run `m` recorded writing that a reclaim of swept
 * runs drops ({@link Reclaimer.reclaimSweptRunTables}): Publisher-named ones,
 * since a table at an author's `name=` may have stood before the run wrote
 * it, and no extract generation, which only its version's reclaim drops.
 * Empty for any other run.
 */
function sweptTablesOwed(m: Materialization): WriteTarget[] {
   if (
      !isSweptRun(m) ||
      m.metadata?.mode !== "auto" ||
      m.metadata?.[SWEPT_RECLAIMED_KEY] === true
   ) {
      return [];
   }
   return writeTargetsIn(m.metadata ?? null).filter(
      (t) =>
         hasReservedTableSuffix(t.physicalTableName) && !isExtractGeneration(t),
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
async function dropStorageTable(
   environment: BuildEnvironment,
   destinationName: string,
   table: { physicalTableName: string; leftoversOf?: string },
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
      await dropDestinationTableSql({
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
      });
      recordDropTables("success", "extract", occasion);
      logger.info("Dropped a table in a storage destination", context);
      return true;
   } catch (err) {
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
 * Whether a run's entry is left in place without a drop: another committed
 * run still references its table, or another package has marked the table as
 * its own since this run built it (it holds that package's `name=` now), so
 * it is no longer this package's to drop: retired, not owed
 * (table_ownership.ts). Logged either way.
 */
async function keptInPlace(
   entry: ManifestEntry,
   connectionName: string,
   physicalTableName: string,
   stillReferenced: Set<string>,
   { siteContext, owner }: ReturnType<typeof dropReach>,
   materializationId: string,
): Promise<boolean> {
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
      return true;
   }
   if (verdict === "may_be_served") {
      logger.info("Keeping a table a reclaim would drop: it may be served", {
         runId: materializationId,
         physicalTableName,
         destinationName: destForKey,
         guard: "may_be_served",
      });
      return true;
   }
   const markedBy = await atTableSite(
      {
         connectionName,
         ...(entryDestination(entry)
            ? { storageDestinationName: entryDestination(entry) }
            : {}),
      },
      siteContext,
      (site) => ownedElsewhere(site, physicalTableName, owner),
   ).catch(() => undefined);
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
      return true;
   }
   return false;
}

/**
 * Drop one database table, with its staging and backup names, on its own
 * connection. Best-effort: `owed` when the drop failed, which is logged;
 * `skipped` when the table lived in an unloaded version's in-memory duckdb;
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
   { cachedConnection, occasion }: ReturnType<typeof dropReach>,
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
               },
            ),
      );
      recordDropTables("success", "database", occasion);
      logger.info("Dropped materialized table on delete", {
         runId: materializationId,
         physicalTableName,
         connectionName,
      });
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
 * a `scope: version` one (which it is is the package's setting, not the
 * run's). Over-wide on purpose: a reader that does not exist only keeps a
 * table.
 */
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
      },
   ) {}

   private get repository(): RunStore {
      return this.deps.repository();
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
                     "Not dropping a retired run's tables: a loaded copy cannot say which tables it is bound to",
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
                  logger.warn("A retired run left tables it could not drop", {
                     runId,
                     packageName,
                     tables: owed.map((e) => e.physicalTableName),
                  });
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
               const withRunLock =
                  this.deps.withRunLock ??
                  ((_e, _i, _p, _v, fn: () => Promise<void>) => fn());
               const withTableLock =
                  this.deps.withTableLock ??
                  ((_i, _p, fn: () => Promise<void>) => fn());
               await withRunLock(
                  environment,
                  environmentId,
                  packageName,
                  undefined,
                  () =>
                     withTableLock(environmentId, packageName, () =>
                        this.dropSweptRunTables(
                           environment,
                           environmentName,
                           environmentId,
                           packageName,
                           resolvers,
                           request,
                        ),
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
            "Keeping the tables of swept runs: a loaded copy cannot say which tables it is bound to",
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
      const metadata = { ...(current.metadata ?? {}) };
      const kept = writeTargetsIn(current.metadata ?? null).filter(
         (t) => !dropped.has(recordedTableKey(t)),
      );
      if (kept.length > 0) metadata[WRITES_TARGETS_KEY] = kept;
      else delete metadata[WRITES_TARGETS_KEY];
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
      if (pkg) return (name) => pkg.getMalloyConnection(name);
      return async (name) =>
         name === "duckdb" ? undefined : environment.getMalloyConnection(name);
   }

   /**
    * A caller's drop of one database-tier table a materialization of the
    * package built on `connection` (one the package reaches; resolved by the
    * caller, outside every lock, since resolving may load the package). It
    * refuses rather than skips, and says why: unlike a reclaim, nothing in
    * Publisher's records asked for this drop.
    *
    * Decided and dropped under the package's lock and its table lock (so no
    * run of any version starts) and then the name's owned-name lock (so no
    * `name=` build claims it), in the run lock order (run/README.md), from a
    * fresh read of the package's runs:
    *
    * 1. No run of the package is active: `MaterializationConflictError`.
    *    A build's staging or backup copy of a table a run records is
    *    refused (`InvalidArgumentError`): it is dropped with its table.
    * 2. Not in use (`TABLE_IN_USE`): no committed run of the package, of any
    *    version, other than `materializationId`'s names a table with this
    *    table segment in any place (a name does not say where it is); the
    *    run `materializationId` names is not the newest any version or the
    *    package reads; and no loaded copy of any package in the environment
    *    is bound to a table with this identity.
    * 3. The package's (probed at the table's site): a table marked as
    *    another package's, or a view Publisher did not make or another
    *    package's, is `TABLE_OWNED_ELSEWHERE`. A table with no mark is
    *    dropped only when the terminal run `materializationId` names records
    *    exactly this table on this connection; otherwise, or when the probe
    *    fails or the dialect cannot be asked, `TABLE_OWNERSHIP_UNVERIFIED`.
    * 4. No table at the name: nothing to drop. "absent" when a terminal run
    *    of the package records the table on this connection (a retried
    *    drop), else `TableNotFoundError`: nothing proves it was ever the
    *    package's.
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
      refuseUnderSimulation("dropping a materialized table");
      const { environment, environmentId, packageName, physicalTableName } =
         request;
      const withRunLock =
         this.deps.withRunLock ??
         (<T>(
            _e: MaterializationEnvironment,
            _i: string,
            _p: string,
            _v: string | undefined,
            fn: () => Promise<T>,
         ) => fn());
      const withTableLock =
         this.deps.withTableLock ??
         (<T>(_i: string, _p: string, fn: () => Promise<T>) => fn());
      return withRunLock(
         environment,
         environmentId,
         packageName,
         undefined,
         () =>
            withTableLock(environmentId, packageName, () =>
               withOwnedNameLock(physicalTableName, async () => {
                  const runs =
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? [];
                  const evidence = this.assertDroppable(request, runs);
                  // A loaded copy's binding: read after the records, under the
                  // lock no run's start or commit passes.
                  await this.assertNotBound(request);
                  // A managed DuckLake connection's serve attach is
                  // read-only: its tables are probed and dropped on a
                  // read-write session, as they were built.
                  return onWritableConnection(
                     environment,
                     request.connectionName,
                     request.connection,
                     (connection) =>
                        this.probeAndDrop({ ...request, connection }, evidence),
                  );
               }),
            ),
      );
   }

   /**
    * Guards 1 and 2 of {@link dropConnectionTable} on the package's runs:
    * throws when a run is active or a committed run names the table.
    * Returns what the records say about the table: the run
    * `materializationId` names, if it records it here, and the entry of any
    * terminal run that does.
    */
   private assertDroppable(
      request: Parameters<Reclaimer["dropConnectionTable"]>[0],
      runs: Materialization[],
   ): { namedRecordsIt: boolean; recorded?: ManifestEntry } {
      const {
         packageName,
         connectionName,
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
      const inUse = (why: string) =>
         new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table '${physicalTableName}' on connection '${connectionName}' ` +
               `is not dropped (TABLE_IN_USE): ${why}. Delete or replace ` +
               `that run first.`,
         );
      const namesIt = (e: ManifestEntry) =>
         !!e.physicalTableName &&
         leafKey(e.physicalTableName) === leafKey(physicalTableName);
      const committedNaming = runs.find(
         (m) =>
            m.id !== materializationId &&
            m.status === "MANIFEST_FILE_READY" &&
            Object.values(m.manifest?.entries ?? {}).some(namesIt),
      );
      if (committedNaming) {
         throw inUse(
            `committed run ${committedNaming.id} of the package names a ` +
               `table '${physicalTableName}'`,
         );
      }
      if (
         named?.status === "MANIFEST_FILE_READY" &&
         Object.values(named.manifest?.entries ?? {}).some(namesIt) &&
         servingReadersOf(runs).some(
            (reader) => newestServingRun(runs, reader)?.id === named.id,
         )
      ) {
         throw inUse(
            `run ${named.id} is the newest run the package or one of its ` +
               `versions serves from`,
         );
      }
      // A build's staging or backup copy goes with its table (its leftovers),
      // never alone: a backup carries its table's mark, and the next build
      // restores it.
      // By table segment, as the in-use check compares: a copy reached
      // under another container or case is still the copy.
      const copyOf = runs
         .flatMap((m) => reclaimableEntries(m))
         .find(
            (e) =>
               e.physicalTableName &&
               [stagingNameOf, backupNameOf].some(
                  (nameOf) =>
                     leafKey(physicalTableName) ===
                     leafKey(nameOf(e.physicalTableName, e.sourceEntityId)),
               ),
         );
      if (copyOf) {
         throw new InvalidArgumentError(
            `Table '${physicalTableName}' is the staging or backup copy of ` +
               `'${copyOf.physicalTableName}', and is dropped with it: drop ` +
               `'${copyOf.physicalTableName}' instead.`,
         );
      }
      const recordsHere = (m: Materialization) =>
         reclaimableEntries(m).find(
            (e) =>
               !entryDestination(e) &&
               e.connectionName === connectionName &&
               e.physicalTableName === physicalTableName,
         );
      const namedEntry = named ? recordsHere(named) : undefined;
      let recorded = namedEntry;
      for (const m of runs) {
         if (recorded) break;
         if (!isActiveRun(m.status)) recorded = recordsHere(m);
      }
      return {
         namedRecordsIt: namedEntry !== undefined,
         ...(recorded ? { recorded } : {}),
      };
   }

   /**
    * Guard 2's bindings: no loaded copy of any package in the environment
    * (its unversioned slot or a loaded version) is bound to a table with
    * this identity. By identity alone, whatever the connection: an
    * over-wide match only refuses.
    */
   private async assertNotBound(
      request: Parameters<Reclaimer["dropConnectionTable"]>[0],
   ): Promise<void> {
      const { environment, environmentId, connectionName, physicalTableName } =
         request;
      const identity = leafKey(physicalTableName);
      const copies = await this.loadedCopies(
         environment,
         environmentId,
         (pkg) => boundNames(pkg, "boundTableNames"),
      );
      const bound = copies.find(
         (c) =>
            c.names === undefined ||
            c.names.some((name) => leafKey(name) === identity),
      );
      if (bound?.names === undefined && bound) {
         throw unknownBindings(
            `Table '${physicalTableName}' on connection '${connectionName}'`,
            bound.label,
            "boundTableNames",
         );
      }
      if (bound) {
         throw new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table '${physicalTableName}' on connection '${connectionName}' ` +
               `is not dropped (TABLE_IN_USE): ${bound.label} is bound to a ` +
               `table by that name and may be serving it. Rebind it (build ` +
               `again, or delete the run it serves) first.`,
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
    * - a table any loaded copy of any package in the environment is bound
    *   to, in a database (`boundTableNames`) or a storage destination
    *   (`boundStorageTableNames`): a host's manifest, an extract generation.
    *
    * `unknownCopy` instead when a loaded copy cannot say which tables it is
    * bound to: the occasion then drops nothing.
    */
   private async keepSet(
      environment: MaterializationEnvironment,
      environmentId: string,
      listed: Materialization[],
      options: {
         references?: (other: Materialization) => boolean;
         writer?: string;
         inFlight?: readonly string[];
      },
   ): Promise<{ keep: Set<string> } | { unknownCopy: string }> {
      const keep = options.references
         ? tablesStillReferenced(listed, options.references)
         : new Set<string>();
      for (const table of [
         ...listed
            .filter((m) => m.id !== options.writer && isActiveRun(m.status))
            .flatMap((m) => [
               ...tableNamesIn(m.metadata, WRITES_TABLES_KEY),
               ...writeTargetsIn(m.metadata ?? null).map(
                  (t) => t.physicalTableName,
               ),
            ]),
         ...(options.inFlight ?? []),
      ]) {
         keep.add(leafReferenceKey(table));
      }
      const copies = [
         ...(await this.loadedCopies(environment, environmentId, (pkg) =>
            boundNames(pkg, "boundTableNames"),
         )),
         ...(await this.loadedCopies(environment, environmentId, (pkg) =>
            boundNames(pkg, "boundStorageTableNames"),
         )),
      ];
      const unknown = copies.find((c) => c.names === undefined);
      if (unknown) return { unknownCopy: unknown.label };
      for (const copy of copies) {
         for (const name of copy.names!) keep.add(leafReferenceKey(name));
      }
      return { keep };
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
            names: names(pkg),
         });
      }
      return copies;
   }

   /**
    * Drop one table a run of the package built in storage destination
    * `destinationName` (an extract's generation table), at a caller's
    * request (`drop-storage-materialized-table`), under the package's run
    * lock and the table's lock. Refused while a run of the package is
    * active (`MaterializationConflictError`); `TABLE_IN_USE` while a
    * committed run of a loaded (not archived or deleted) version, other
    * than `materializationId`'s, names it, while `materializationId`'s run
    * is the one the package or a version serves, or while a loaded copy
    * here is bound to it (an extract generation on it); 400 for a build's staging or backup copy; and
    * `TableNotFoundError` when no run record of the package records it in
    * this destination.
    */
   async dropDestinationTable(request: {
      environment: MaterializationEnvironment;
      environmentId: string;
      packageName: string;
      destinationName: string;
      physicalTableName: string;
      materializationId?: string;
   }): Promise<void> {
      refuseUnderSimulation("dropping a materialized table");
      const { environment, environmentId, packageName, physicalTableName } =
         request;
      const withRunLock =
         this.deps.withRunLock ??
         (<T>(
            _e: MaterializationEnvironment,
            _i: string,
            _p: string,
            _v: string | undefined,
            fn: () => Promise<T>,
         ) => fn());
      const withTableLock =
         this.deps.withTableLock ??
         (<T>(_i: string, _p: string, fn: () => Promise<T>) => fn());
      return withRunLock(
         environment,
         environmentId,
         packageName,
         undefined,
         () =>
            withTableLock(environmentId, packageName, () =>
               withOwnedNameLock(physicalTableName, async (): Promise<void> => {
                  const runs =
                     (await readRunHistory(
                        this.repository,
                        environmentId,
                        packageName,
                     )) ?? [];
                  const recorded = await this.assertDestinationDroppable(
                     request,
                     runs,
                  );
                  const where = `'${physicalTableName}' in destination '${request.destinationName}'`;
                  const bound = (
                     await this.loadedCopies(
                        environment,
                        environmentId,
                        (pkg) =>
                           boundNames(
                              pkg,
                              "boundStorageTableNames",
                              request.destinationName,
                           ),
                     )
                  ).find(
                     (c) =>
                        c.names === undefined ||
                        c.names.some((n) =>
                           mayBeSameTable(n, physicalTableName),
                        ),
                  );
                  if (bound?.names === undefined && bound) {
                     throw unknownBindings(
                        `Table ${where}`,
                        bound.label,
                        "boundStorageTableNames",
                     );
                  }
                  if (bound) {
                     throw new MaterializedTableDropRefusedError(
                        "TABLE_IN_USE",
                        `Table ${where} is not dropped (TABLE_IN_USE): ${bound.label} is bound to it and may be serving it. Rebind it (build again, or delete the run it serves) first.`,
                     );
                  }
                  const dropped = await dropStorageTable(
                     environment,
                     request.destinationName,
                     {
                        physicalTableName,
                        leftoversOf: recorded.sourceEntityId,
                     },
                     "caller",
                     request.materializationId,
                  );
                  if (!dropped) {
                     throw new Error(
                        `Table ${where} could not be dropped; retry the drop.`,
                     );
                  }
               }),
            ),
      );
   }

   /**
    * The run-record guards of {@link dropDestinationTable}: returns the
    * entry a run of the package records the table by.
    */
   private async assertDestinationDroppable(
      request: Parameters<Reclaimer["dropDestinationTable"]>[0],
      runs: Materialization[],
   ): Promise<ManifestEntry> {
      const {
         environmentId,
         packageName,
         destinationName,
         physicalTableName,
         materializationId,
      } = request;
      const where = `'${physicalTableName}' in destination '${destinationName}'`;
      const active = runs.find((m) => isActiveRun(m.status));
      if (active) {
         throw new MaterializationConflictError(
            `Run ${active.id} of package ${packageName} is ${active.status}; drop the table once it settles.`,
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
      const here = (e: ManifestEntry) =>
         entryDestination(e) === destinationName &&
         !!e.physicalTableName &&
         mayBeSameTable(e.physicalTableName, physicalTableName);
      const entriesOf = (m: Materialization) =>
         Object.values(m.manifest?.entries ?? {});
      const inUse = (why: string) =>
         new MaterializedTableDropRefusedError(
            "TABLE_IN_USE",
            `Table ${where} is not dropped (TABLE_IN_USE): ${why}. Delete or replace that run first.`,
         );
      // Only a run of a loaded version holds the table: an archived or
      // deleted version's runs (its incremental chain) do not block its
      // drop. A run of no version is the package's own, and holds.
      const loaded = new Set(
         (await this.repository.listVersionsByEnvironment(environmentId))
            .filter((v) => v.packageName === packageName && !v.archivedAt)
            .map((v) => v.versionId),
      );
      const holding = runs.find(
         (m) =>
            m.id !== materializationId &&
            m.status === "MANIFEST_FILE_READY" &&
            (m.version === null || loaded.has(m.version)) &&
            entriesOf(m).some(here),
      );
      if (holding) {
         throw inUse(`committed run ${holding.id} of the package names it`);
      }
      if (
         named?.status === "MANIFEST_FILE_READY" &&
         entriesOf(named).some(here) &&
         servingReadersOf(runs).some(
            (reader) => newestServingRun(runs, reader)?.id === named.id,
         )
      ) {
         throw inUse(
            `run ${named.id} is the newest run the package or one of its versions serves from`,
         );
      }
      const copyOf = runs
         .flatMap((m) => entriesOf(m))
         .find(
            (e) =>
               e.storageDestinationName === destinationName &&
               e.physicalTableName &&
               [stagingNameOf, backupNameOf].some((nameOf) =>
                  mayBeSameTable(
                     physicalTableName,
                     nameOf(e.physicalTableName, e.sourceEntityId),
                  ),
               ),
         );
      if (copyOf) {
         throw new InvalidArgumentError(
            `Table '${physicalTableName}' is the staging or backup copy of '${copyOf.physicalTableName}', and is dropped with it: drop '${copyOf.physicalTableName}' instead.`,
         );
      }
      const recorded = runs
         .filter((m) => !isActiveRun(m.status))
         .flatMap((m) => entriesOf(m))
         .find(here);
      if (!recorded) {
         throw new TableNotFoundError(
            `Table ${where} is not dropped (TABLE_NOT_FOUND): no run record of package ${packageName} records it there, so nothing proves it is this package's.`,
         );
      }
      return recorded;
   }

   /** Guards 3 and 4 of {@link dropConnectionTable}, then the drop. */
   private async probeAndDrop(
      request: Parameters<Reclaimer["dropConnectionTable"]>[0],
      evidence: { namedRecordsIt: boolean; recorded?: ManifestEntry },
   ): Promise<"dropped" | "absent"> {
      const {
         environment,
         environmentName,
         environmentId,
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
            await site.run(ownedTableProbeSql(segments, site.dialect)),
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
               ? `it carries no Publisher ownership mark. Pass the ` +
                    `materializationId of the run that built it, while that ` +
                    `run's record exists`
               : `it carries no Publisher ownership mark, and run ` +
                    `${materializationId} does not record it on this connection`,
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
         for (const copy of [
            stagingNameOf(physicalTableName, leftoversOf),
            backupNameOf(physicalTableName, leftoversOf),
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
      await this.forgetBoundaries(environmentId, [
         {
            sourceEntityId: leftoversOf ?? "",
            connectionName,
            physicalTableName,
         },
      ]);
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
      // referenced, another package's now, or in an unloaded version's
      // in-memory duckdb), for a caller that must not read them as dropped.
      skipped?: ManifestEntry[],
      // Whether this reclaim decides extract generations: an archived or
      // deleted version's own auto-run tables, or a serving line's superseded
      // generations, the only two that may drop one (generationKept;
      // docs/extracts.md, "Garbage collection").
      dropsExtracts = false,
      // Aborted: no further drop starts, and each entry not yet tried is
      // returned as owed.
      signal?: AbortSignal,
   ): Promise<ManifestEntry[]> {
      const m = { id: materializationId };
      const owed: ManifestEntry[] = [];
      if (generationKept({ decidesGenerations: dropsExtracts })) {
         const kept = entries.filter(isExtractGeneration);
         skipped?.push(...kept);
         entries = entries.filter((e) => !isExtractGeneration(e));
      }
      const reach = dropReach(
         environment,
         environmentName,
         packageName,
         materializationId,
         occasion,
         connectionFor,
      );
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

         if (
            await keptInPlace(
               entry,
               connectionName,
               physicalTableName,
               stillReferenced,
               reach,
               materializationId,
            )
         ) {
            skipped?.push(entry);
            continue;
         }

         // A table in a storage destination lives there, not in the source
         // warehouse. A failure is logged and the sweep continues.
         const destination = entryDestination(entry);
         if (destination) {
            const dropped = await dropStorageTable(
               environment,
               destination,
               {
                  physicalTableName,
                  // Its backup name, which an earlier release's build could
                  // leave after a crash or a failed restore.
                  leftoversOf: entry.sourceEntityId,
               },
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
    * 3. No other package has marked it as its own since (`ownedElsewhere`,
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
               const withRunLock =
                  this.deps.withRunLock ??
                  ((
                     _e,
                     _i,
                     _p,
                     _v,
                     fn: () => Promise<KeptTable[] | undefined>,
                  ) => fn());
               return await withRunLock(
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
         if (!bound || versionRow?.hostOwned) {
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
         const named = await this.registeredManifestEntries(
            environment,
            environmentId,
         );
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
         const withRunLock =
            this.deps.withRunLock ??
            ((_e, _i, _p, _v, fn: () => Promise<void>) => fn());
         await withRunLock(
            environment,
            environmentId,
            packageName,
            reader.versionId,
            async () => {
               const locations = await this.registeredManifestLocations(
                  environment,
                  environmentId,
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
                  (
                     await this.repository.getVersion(
                        environmentId,
                        packageName,
                        reader.versionId,
                     )
                  )?.hostOwned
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
                  named.entries,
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
            m.metadata?.mode === "auto" &&
            readsRun(m, reader),
      );
      if (!line.some((m) => m.id === runId)) return undefined;
      const superseded = supersededGenerations(
         line.map((m) => ({
            id: m.id,
            committedAt: committedAt(m),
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
      named: readonly ManifestEntry[],
   ): Promise<void> {
      const { runs, line, superseded } = decided;
      const lineIds = new Set(line.map((m) => m.id));
      const kept = await this.keepSet(environment, environmentId, runs, {
         references: (other) => !lineIds.has(other.id),
      });
      if ("unknownCopy" in kept) {
         logger.warn(
            "Not reclaiming superseded extract generations: a loaded copy cannot say which tables it is bound to",
            { environmentName, packageName, runId, copy: kept.unknownCopy },
         );
         return;
      }
      const stillReferenced = kept.keep;
      for (const e of named) {
         stillReferenced.add(referencedTableKey(e));
         stillReferenced.add(leafReferenceKey(e.physicalTableName));
      }
      const present = await presentGenerationTables(environment, superseded);
      const candidates = superseded.filter((t) =>
         present.has(recordedTableKey(t[0])),
      );
      if (candidates.length === 0) return;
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
      // Indexed once by table, so the history is scanned in one pass.
      const droppedGenerations = new Map<string, Set<number | undefined>>();
      for (const d of dropped) {
         const key = recordedTableKey(d);
         const gens = droppedGenerations.get(key) ?? new Set();
         gens.add(entryGeneration(d));
         droppedGenerations.set(key, gens);
      }
      const lineKept = line.flatMap((m) =>
         Object.values(m.manifest?.entries ?? {}).filter(
            (e) =>
               isExtractGeneration(e) &&
               !droppedGenerations
                  .get(recordedTableKey(e))
                  ?.has(entryGeneration(e)),
         ),
      );
      await expireDroppedGenerations(
         environment,
         dropped,
         runs.filter((other) => !lineIds.has(other.id)),
         [...named, ...lineKept],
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
    * Every registered manifest's location in the environment, by its
    * holder's label, loaded or not: each unarchived version's
    * `manifestPath` (a host-owned version's included) and each unversioned
    * slot's `manifestLocation`. Rejects when one cannot be told.
    */
   private async registeredManifestLocations(
      environment: MaterializationEnvironment,
      environmentId: string,
   ): Promise<Map<string, string>> {
      const locations = new Map<string, string>();
      if (environment.unversionedManifestLocations) {
         for (const {
            packageName,
            location,
         } of await environment.unversionedManifestLocations()) {
            locations.set(location, `package '${packageName}'`);
         }
      } else {
         for (const pkg of environment.getLoadedPackages()) {
            const location = pkg.getManifestLocation?.();
            if (location) {
               locations.set(location, `package '${pkg.getPackageName()}'`);
            }
         }
      }
      const rows =
         environment.getVersionService() === null
            ? []
            : await this.repository.listVersionsByEnvironment(environmentId);
      for (const row of rows) {
         if (row.archived || !row.manifestPath) continue;
         locations.set(
            row.manifestPath,
            `version ${row.versionId} of package '${row.packageName}'`,
         );
      }
      return locations;
   }

   /**
    * The storage-destination entries of every registered manifest
    * ({@link registeredManifestLocations}), with the locations read.
    * `unreadable` names the first that could not be read, or the
    * environment that cannot read one.
    */
   private async registeredManifestEntries(
      environment: MaterializationEnvironment,
      environmentId: string,
   ): Promise<
      | { entries: ManifestEntry[]; locations: Map<string, string> }
      | { unreadable: string; error?: unknown }
   > {
      let locations: Map<string, string>;
      try {
         locations = await this.registeredManifestLocations(
            environment,
            environmentId,
         );
      } catch (error) {
         return {
            unreadable: "an unversioned package's publisher.json",
            error,
         };
      }
      if (locations.size === 0) return { entries: [], locations };
      const read = environment.readRegisteredManifest?.bind(environment);
      if (!read) return { unreadable: [...locations.values()][0] };
      const entries: ManifestEntry[] = [];
      const results = await Promise.allSettled(
         [...locations.keys()].map((location) => read(location)),
      );
      for (const [index, result] of results.entries()) {
         if (result.status === "rejected") {
            return {
               unreadable: [...locations.values()][index],
               error: result.reason,
            };
         }
         entries.push(...result.value);
      }
      return { entries, locations };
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
            "Keeping the tables readable names replaced: a loaded copy cannot say which tables it is bound to",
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
      // A dropped table's incremental boundary describes nothing now.
      // Owed, or left in place by the drop: not dropped.
      await this.forgetBoundaries(
         environmentId,
         toDrop.filter(
            (e) =>
               !owedKeys.has(entryRenamedKey(e)) &&
               !skippedKeys.has(entryRenamedKey(e)),
         ),
      );
      const listed = keptAfter(run, runs, reader, kept);
      // A kept table dropped by hand is no longer listed.
      const present = listed.tables.filter(
         (t) => !options.gone.has(keptKey(t)),
      );
      const write = listed.write || present.length !== listed.tables.length;
      // Forget what was decided; keep what a drop still owes, what it left
      // in place, and what a passing guard may yet let a later run drop.
      // This run lists what it keeps.
      for (const m of new Set([...recordedOn, run])) {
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

   /** Forget the incremental boundaries of dropped tables; best-effort. */
   private async forgetBoundaries(
      environmentId: string,
      dropped: ManifestEntry[],
   ): Promise<void> {
      for (const entry of dropped) {
         await this.repository
            .deleteIncrementalLedgerEntry(environmentId, {
               connectionName: entry.connectionName ?? "",
               ...(entryDestination(entry)
                  ? { storageDestinationName: entryDestination(entry) }
                  : {}),
               physicalTableName: entry.physicalTableName,
            })
            .catch((err) =>
               logger.warn(
                  "Could not forget the incremental boundary of a dropped table",
                  {
                     physicalTableName: entry.physicalTableName,
                     code: errorCodeOf(err),
                  },
               ),
            );
      }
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
               m.metadata?.mode !== "orchestrated" &&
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
    * versionTableSuffix). Started by the archive or the delete, off the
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
    * warning and left.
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
               await versions.withVersionLock(
                  packageName,
                  versionId,
                  async () => {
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
                     );
                  },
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
         if (m.metadata?.mode !== "auto" || !isActiveRun(m.status)) {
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
   ): Promise<void> {
      // Read once, the references with the runs they exclude: the version is
      // out of service, so it starts no run, and its tables carry its name,
      // so no other version's run writes them.
      const listed =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      const runs = listed.filter(
         (m) =>
            m.version === versionId &&
            isVersionOwnedRun(m) &&
            m.metadata?.mode === "auto" &&
            !isActiveRun(m.status),
      );
      if (runs.length === 0) return;
      const reclaimed = new Set(runs.map((m) => m.id));
      // A table another run references or writes, or a loaded copy is
      // bound to (a host's manifest, an extract generation it serves), is
      // kept.
      const kept = await this.keepSet(environment, environmentId, listed, {
         references: (other) => !reclaimed.has(other.id),
      });
      if ("unknownCopy" in kept) {
         // Which tables it serves cannot be told: nothing is reclaimed.
         logger.warn(
            "A retired version's tables are kept: a loaded copy cannot say which tables it is bound to",
            { environmentId, packageName, copy: kept.unknownCopy },
         );
         return;
      }
      const stillReferenced = kept.keep;
      // Never through getPackage: the version is out of service, and its
      // package-local duckdb went with its unload.
      const connectionFor = await this.connectionResolverFor(
         environment,
         packageName,
         versionId,
      );
      const droppedGenerations: ManifestEntry[] = [];
      for (const m of runs) {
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
         await this.repository.deleteMaterialization(m.id);
         if (owed.length > 0) {
            logger.warn(
               "Reclaiming a version left tables it could not drop; they are not tried again",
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
    * Finish, once the environments have loaded, a reclaim that a crash cut
    * short: every archived version that still has its own auto-runs, and
    * every deleted version whose own auto-runs are still recorded, across
    * the environments this server holds. A reclaim deletes the runs it
    * tried, whatever came of its drops, so this finds only reclaims that
    * never ran, and finds nothing on a later start. Best-effort, one at a
    * time.
    */
   async reclaimArchivedVersions(): Promise<void> {
      return withReclaimReport("startup", {}, async () => {
         if (this.skippedUnderSimulation("startup")) return;
         for (const environment of this.deps.host.getLoadedEnvironments()) {
            const environmentName = environment.getEnvironmentName();
            try {
               const environmentId =
                  await this.resolveEnvironmentId(environmentName);
               const rows =
                  await this.repository.listVersionsByEnvironment(
                     environmentId,
                  );
               const held = new Set(
                  rows.map((row) => `${row.packageName}@${row.versionId}`),
               );
               const archived = new Set(
                  rows
                     .filter((row) => row.archived)
                     .map((row) => `${row.packageName}@${row.versionId}`),
               );
               // Each version with its own auto-runs still recorded, once:
               // archived (it was not reclaimed), or deleted (it has no row,
               // even when its package went with it).
               const toFinish = new Map<
                  string,
                  { packageName: string; versionId: string }
               >();
               for (const m of await this.repository.listEnvironmentMaterializations(
                  environmentId,
               )) {
                  if (
                     !isVersionOwnedRun(m) ||
                     m.version === null ||
                     m.metadata?.mode !== "auto"
                  ) {
                     continue;
                  }
                  const key = `${m.packageName}@${m.version}`;
                  if (archived.has(key) || !held.has(key)) {
                     toFinish.set(key, {
                        packageName: m.packageName,
                        versionId: m.version,
                     });
                  }
               }
               for (const { packageName, versionId } of toFinish.values()) {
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
   names: string[] | undefined;
}

/**
 * The tables `pkg` is bound to, by host method `method`; undefined for a
 * host object without it (one built against older types, or plain JS),
 * which is then taken to be bound to every table.
 */
function boundNames(
   pkg: MaterializationPackage,
   method: "boundTableNames" | "boundStorageTableNames",
   destination?: string,
): string[] | undefined {
   const read = (pkg as Partial<MaterializationPackage>)[method];
   if (typeof read !== "function") return undefined;
   return method === "boundStorageTableNames"
      ? pkg.boundStorageTableNames(destination)
      : pkg.boundTableNames();
}

/** A drop refused because `label`'s host cannot say which tables it is bound to. */
function unknownBindings(
   table: string,
   label: string,
   method: string,
): MaterializedTableDropRefusedError {
   return new MaterializedTableDropRefusedError(
      "TABLE_IN_USE",
      `${table} is not dropped (TABLE_IN_USE): ${label} cannot say which ` +
         `tables it is bound to (its host does not implement ${method}), so ` +
         `it may be serving it.`,
   );
}
