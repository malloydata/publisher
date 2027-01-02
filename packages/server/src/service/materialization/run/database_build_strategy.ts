// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The database tier: a table built in its source's own warehouse, by a
 * delta or by a staging table swapped onto the served name
 * ({@link DatabaseTier}, {@link swapIntoPlace}); its schema capture, its
 * drop and its key check on the source's connection. The swap's transaction
 * text, which differs by dialect, is warehouse_sql.ts's.
 */

import { runFence } from "../domain/fence";
import { catalogFormatRefusal, FenceStaleError } from "../../../errors";
import { fenceStaleOf, inPlaceFence } from "./fence_in_place";
import type { ColumnContract } from "../domain/column_contract";
import { captureDatabaseContract } from "./column_contract_capture";
import {
   castToDeclaredTypes,
   isExactIntegerOverflow,
   persistSourceDeclaredColumns,
   wideIntegerColumns,
} from "../stored_column_types";
import { selectAsStored } from "../ducklake_column_types";
import { isDuckLakeTable } from "./database_column_read";
import { BuildCancelledError } from "../domain/build_cancelled";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { errMessage } from "../../../utils";
import { isTableNotFound } from "../../../relation_errors";
import { TablePath } from "../../core/quoting";
import { builtTableSchema } from "./database_schema_capture";
import {
   capturedNativeSchema,
   NATIVE_SCHEMA_ROW_LIMIT,
} from "./database_native_types";
import { ManifestEntry } from "../domain/types";
import { isGeneration } from "../domain/generation";
import { capabilitiesOf } from "../domain/dialect";
import { assertStatementAllowed } from "../../duckdb/duckdb_lockdown";
import { markRule } from "../domain/watermark";
import type {
   DatabaseBuildRequest,
   DatabaseSite,
   DroppedTable,
   KeyCheck,
   KeyCheckRecord,
} from "./tier";
import { recordingRealColumns } from "./real_columns_record";
import { runKeyCheck } from "./inline_uniqueness";
import { buildDatabaseDelta } from "./incremental_delta_strategy";
import {
   boundaryAfterSeed,
   liveTypesFor,
   ledgerExtensionKeys,
   ledgerFields,
   mergeKeyNotUniqueFields,
   refreshFields,
} from "./incremental_build";
import {
   backupNameOf,
   swapBackupNameOf,
   stagingNameOf,
   stagingNamesOf,
} from "./build_table_names";
import { transactionalSwapSql } from "./warehouse_sql";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import { enterSessionScope, withCancelSignal } from "../../sessions/scope";
import { ContainerNotFoundError } from "../../../errors";
import {
   containerOfTableName,
   missingContainerReason,
} from "../domain/target_containers";
import { readTargetContainerOrUnread } from "./target_container_read";
import type { TargetCheckpoint } from "./target_checkpoints";
import {
   ownedTableMarkSql,
   readBuildStamp,
   stampStagingTable,
} from "./table_ownership";
import {
   stampAddress,
   stampSecondsNow,
   type BuildStamp,
} from "./table_mark_sql";
import { databaseTableSite } from "./table_site";

/**
 * Throw {@link ContainerNotFoundError} when the table's `name=` places it in
 * a container (a BigQuery dataset, a schema) its warehouse does not hold, or
 * holds in another location than the connection declares, as the plan's
 * `container_not_found` refusal says. A read that fails stops nothing.
 */
async function assertContainerExists(args: {
   connection: MalloyConnection;
   physicalTableName: string;
   connectionName: string;
   sourceName: string;
   runOptions: DatabaseBuildRequest["runOptions"];
}): Promise<void> {
   const container = containerOfTableName(args.physicalTableName);
   if (container === undefined) return;
   const target = { connectionName: args.connectionName, container };
   const reading = await readTargetContainerOrUnread(
      async () => args.connection,
      target,
      { runOptions: args.runOptions, throwPoolExhausted: true },
   );
   if ("notFound" in reading || "otherLocation" in reading) {
      throw new ContainerNotFoundError(
         `Source '${args.sourceName}' cannot be built: ` +
            `${missingContainerReason(target, args.connection.dialectName, reading)}.`,
      );
   }
}

/**
 * A full rebuild of a database table in the source's own warehouse: COPY into
 * a staging table, then swap it onto the physical name (see
 * {@link swapIntoPlace}). The served table is never written in place, so it is
 * never half-written. What the swap guarantees depends on the dialect:
 * - Postgres and DuckDB (transactional DDL): the drop of the served table and
 *   the rename onto its name are one transaction. A reader never finds the
 *   name missing, and a failure, including a Postgres view that depends on
 *   the served table, leaves it exactly as it was.
 * - every other dialect: two renames, the served table moved aside to a
 *   backup name and dropped only once the new one holds its name. Between
 *   them a reader finds no table under the physical name (a not-found error,
 *   never a partial table), and a crash there leaves the previous table under
 *   the backup name, which the next build of the source restores or replaces.
 * The staging and backup names derive from the sourceEntityId. For an
 * incremental source it also clears the ledger before the rebuild and records
 * the new boundary after it.
 */
export class DatabaseTier {
   readonly tier = "database" as const;

   /** A delta for an incremental table the run can advance, else a rebuild in full. */
   async build(request: DatabaseBuildRequest): Promise<ManifestEntry> {
      await refuseGenerationNotNewer(request);
      try {
         // The SELECT is checked as a statement of its own.
         await assertStatementAllowed(request.connection, request.buildSQL);
         const typed = await withDuckLakeTypes(request);
         return await recordingRealColumns(
            typed,
            async () =>
               (await buildDatabaseDelta(typed)) ??
               (await this.buildInFull(typed)),
         );
      } catch (err) {
         throw catalogFormatRefusal(err) ?? err;
      }
   }

   /**
    * Drop the table, quoted as the build quoted it so what built also drops,
    * then the staging table a crash between its create and the swap can
    * leave, and the previous copy a crash between the swap's two renames
    * can leave. The leftovers are dropped even when the table's own drop
    * fails (another object, such as a view, holds its name), and that
    * failure is thrown after them.
    */
   async drop(site: DatabaseSite, table: DroppedTable): Promise<void> {
      const { connection, runOptions } = site;
      const dialect = connection.dialectName;
      const dropTable = async (name: string) => {
         await connection.runSQL(
            `DROP TABLE IF EXISTS ${TablePath.renderManifest(name, dialect)}`,
            runOptions,
         );
      };
      let dropErr: unknown;
      try {
         if (!table.leftoversOnly) await dropTable(table.physicalTableName);
      } catch (err) {
         dropErr = err;
      }
      if (table.leftoversOf !== undefined) {
         for (const staging of stagingNamesOf(
            table.physicalTableName,
            table.leftoversOf,
            table.leftoverGeneration,
         )) {
            await dropTable(staging);
         }
         if (table.leftoversOnly !== "staging") {
            await dropTable(
               backupNameOf(table.physicalTableName, table.leftoversOf),
            );
         }
      }
      if (dropErr !== undefined) throw dropErr;
   }

   /**
    * Run a key check over a table on the warehouse connection itself: what
    * it found, or undefined when it did not run. A throw is read as the
    * same: the key is unknown and the build goes on (instructed_build.ts,
    * checkKeyAndWarn).
    */
   checkKey(
      site: DatabaseSite,
      check: KeyCheck,
   ): Promise<KeyCheckRecord | undefined> {
      return runKeyCheck(check, site.connection);
   }

   /** The staging CTAS and the swap onto the served name. */
   private async buildInFull(
      request: DatabaseBuildRequest,
   ): Promise<ManifestEntry> {
      const {
         persistSource,
         instruction,
         connection,
         manifest,
         runOptions,
         incrementalRefresh,
         signal,
      } = request;
      const sourceEntityId = instruction.sourceEntityId;
      const physicalTableName = instruction.physicalTableName;
      const dialect = persistSource.dialectName;

      const stagingTableName = stagingNameOf(
         physicalTableName,
         sourceEntityId,
         generationOf(instruction),
      );
      // Names arrive logical (unquoted); quote for valid DDL (e.g. a hyphenated
      // BigQuery project id). The manifest echoes the logical name.
      const quotedStaging = TablePath.renderManifest(stagingTableName, dialect);
      const quotedPhysical = TablePath.renderManifest(
         physicalTableName,
         dialect,
      );

      // Before any statement: a container the warehouse does not hold fails
      // every attempt the same way, and a precheck that fails writes
      // nothing, so the next refresh keeps its delta.
      await assertContainerExists({
         connection,
         physicalTableName,
         connectionName: persistSource.connectionName,
         sourceName: persistSource.name,
         runOptions,
      });

      if (signal?.aborted) throw new BuildCancelledError();

      // The upstream types its ledger entry records, read before the CTAS
      // reads the rows: a column retyped between the two is seen by the next
      // refresh, never missed.
      if (incrementalRefresh) {
         await liveTypesFor(
            incrementalRefresh.context,
            incrementalRefresh.lineage,
            persistSource.sourceID,
         );
      }

      // An incremental source's old boundary stays on the manifest entry
      // in force through the rebuild; only the manifest this run commits
      // replaces it. A rebuild never writes the served name until the swap
      // below, so a crash before it leaves the old table, which the old
      // boundary describes. Every full rebuild must stay staging + swap.
      // Past the swap the table holds the new rows, which the old boundary
      // does not describe (a merge seed may hold a key twice), so the run
      // records the rebuild first (noteReseed): no delta starts from a
      // boundary built before it.

      // A build that stops before the swap drops its staging table and
      // leaves the previous table serving.
      const dropStaging = () =>
         dropStagingAfterFailure({
            connection,
            runOptions,
            dialect,
            stagingTableName,
            connectionName: persistSource.connectionName,
         });
      const startTime = performance.now();
      // Recorded before anything is written under the staging name, so a
      // boot after a crash knows the name may hold a table, and that a
      // statement of this build may still be running.
      await request.checkpoint?.phase("building", { stagingTableName });
      await connection.runSQL(
         `DROP TABLE IF EXISTS ${quotedStaging}`,
         runOptions,
      );
      // Only the CTAS reads source data, so only its cost is reported.
      // Undefined on backends that do not report one.
      let buildCostBytes: number | undefined;
      try {
         buildCostBytes = await createStaging(request, quotedStaging);
      } catch (err) {
         await dropStaging();
         throw err;
      }
      const contract = await stagingContract(
         request,
         stagingTableName,
         dropStaging,
      );
      // Last check before the served table changes: an abort that arrived
      // after the CTAS's own check (while the contract was read) stops the
      // run here, with the previous table still serving. One that arrives
      // during the swap can still land.
      if (signal?.aborted) {
         await dropStaging();
         throw new BuildCancelledError();
      }
      await noteReseedOrDrop(request, dropStaging);
      // The build that wrote it, stamped on the staging table so the swap's
      // rename carries it onto the served name.
      await stampStaging(request, stagingTableName);
      // The staging table is complete and its contract read; then the swap
      // may begin. Each recorded before the swap's first statement: one
      // that cannot be written drops the staging table and leaves the
      // previous table serving.
      await checkpointOrDrop(request.checkpoint, dropStaging);
      // The stamp and the checkpoint are awaited writes: an abort that
      // arrived during them stops the run before the swap as well.
      if (signal?.aborted) {
         await dropStaging();
         throw new BuildCancelledError();
      }
      // From here the build finishes: a stop no longer ends a statement's
      // wait for a session (the scope's `waitSignal`), so the swap's
      // statements, and the reads after it, are never cut between.
      enterSessionScope({ waitSignal: undefined });
      await swapIntoPlace({
         connection,
         runOptions,
         dialect,
         physicalTableName,
         stagingTableName,
         // This run's own: no other runner's swap or repair touches it.
         backupTableName: swapBackupNameOf(
            physicalTableName,
            sourceEntityId,
            request.stampAs?.run,
         ),
         connectionName: persistSource.connectionName,
      });

      // Visible to later downstreams in this run, under the SAME quoted path
      // the CREATE used (pasted into a downstream `FROM` verbatim). The returned
      // entry keeps the logical name.
      manifest.update(sourceEntityId, { tableName: quotedPhysical });

      const durationMs = Math.round(performance.now() - startTime);
      const { nativeSchema, schema } = await builtColumns(request);

      // The table now holds a full snapshot; its boundary turns the NEXT
      // refresh into a delta.
      const seededThrough = incrementalRefresh
         ? await boundaryAfterSeed({
              context: incrementalRefresh.context,
              lineage: incrementalRefresh.lineage,
              quotedTablePath: quotedPhysical,
              dialect,
              // Statements and one-row reads; a read of a row per column
              // bounds itself (incremental_apply.ts).
              // eslint-disable-next-line no-restricted-syntax
              runner: (sql) => connection.runSQL(sql, runOptions),
           })
         : undefined;

      return {
         sourceEntityId,
         sourceName: persistSource.name,
         materializedTableId: instruction.materializedTableId,
         physicalTableName,
         connectionName: persistSource.connectionName,
         realization: "COPY",
         ...ledgerFields(
            incrementalRefresh?.lineage,
            seededThrough,
            seededThrough ? markRule(seededThrough.malloyType) : "unknown",
            ledgerExtensionKeys(
               incrementalRefresh,
               instruction.reseed,
               incrementalRefresh?.context.materializationId,
               incrementalRefresh ? "full" : undefined,
               instruction.generation,
            ),
         ),
         // Reported for any incremental source that rebuilt, so a full rebuild
         // is distinguishable from a delta.
         ...refreshFields(incrementalRefresh ? "full" : undefined),
         ...mergeKeyNotUniqueFields(
            incrementalRefresh?.context,
            incrementalRefresh?.lineage,
         ),
         rowCount: null,
         buildDurationMs: durationMs,
         // The recurring warehouse cost of keeping this source materialized.
         queryCostBytes: buildCostBytes ?? null,
         schema,
         ...(nativeSchema?.length ? { nativeSchema } : {}),
         ...request.upstreamReuse,
         contract,
      };
   }
}

/**
 * The columns a full build wrote, which every built entry carries: each
 * column's type as the warehouse names it, so the served copy reads a
 * big-integer column through a cast to exactly that type and never narrows
 * one (captured on every build: a `#(materialize)` table records no other
 * schema), and its columns, read back, else spelled from the native types,
 * else derived from the build source (a host's binder requires them). An
 * entry is never written without them: the build fails instead.
 */
async function builtColumns({
   connection,
   runOptions,
   persistSource,
   instruction,
}: DatabaseBuildRequest): Promise<{
   nativeSchema: Awaited<ReturnType<typeof capturedNativeSchema>>;
   schema: NonNullable<Awaited<ReturnType<typeof builtTableSchema>>>;
}> {
   const physicalTableName = instruction.physicalTableName;
   const dialect = persistSource.dialectName;
   const nativeSchema = await capturedNativeSchema({
      run: (sql, options) =>
         connection.runSQL(sql, { ...runOptions, ...options }),
      physicalTableName,
      dialect,
      sourceName: persistSource.name,
   });
   const schema = await builtTableSchema({
      connection,
      physicalTableName,
      dialect,
      sourceName: persistSource.name,
      ...(nativeSchema?.length ? { nativeSchema } : {}),
      declared: persistSource,
   });
   if (!schema?.length) {
      throw new Error(
         `the columns of the table built for ${persistSource.name} could not be read or derived, so no manifest entry is written for it`,
      );
   }
   return { nativeSchema, schema };
}

/**
 * Stamp `stagingTableName` with the build that wrote it, the mark's
 * `build=` field ({@link stampStagingTable}): best-effort.
 */
async function stampStaging(
   request: DatabaseBuildRequest,
   stagingTableName: string,
): Promise<void> {
   const build = stagingStamp(request);
   // Written with the CTAS itself where the dialect commits them together.
   if (!build || stampsWithCreate(request)) return;
   await stampStagingTable(
      databaseTableSite(request.connection, request.runOptions),
      stagingTableName,
      request.stampAs!.owner,
      build,
   );
}

/**
 * Refuse an instruction whose generation is older than the build the
 * table's stamp names at the same address, with or without a host fence
 * (docs/design/stored-generations.md, "A non-newer generation may be
 * refused"): a newer build is there. The same generation is a re-send,
 * which already_built.ts answers. A stamp that cannot be read refuses
 * nothing.
 */
async function refuseGenerationNotNewer(
   request: DatabaseBuildRequest,
): Promise<void> {
   const generation = generationOf(request.instruction);
   if (generation === undefined || !request.stampAs) return;
   const { physicalTableName } = request.instruction;
   const stamp = await readBuildStamp(
      databaseTableSite(request.connection, request.runOptions),
      physicalTableName,
   );
   if (
      typeof stamp === "object" &&
      stamp.address === stampAddress(request.stampAs.address) &&
      stamp.generation > generation
   ) {
      throw new FenceStaleError(
         `${physicalTableName} was not written: generation ${generation} is older than generation ${stamp.generation}, which its table already holds`,
         runFence(),
      );
   }
}

/** The build a staging table is stamped with, or undefined when it names no generation. */
function stagingStamp(request: DatabaseBuildRequest): BuildStamp | undefined {
   const generation = generationOf(request.instruction);
   if (!request.stampAs || generation === undefined) return undefined;
   return {
      address: request.stampAs.address,
      generation,
      // A full build of an incremental table is a reseed.
      reseed:
         request.incrementalRefresh !== undefined ||
         request.instruction.reseed === true,
      // The run that wrote this staging table: what tells it from another
      // runner's build of the same generation (target_repair.ts).
      ...(request.stampAs.run !== undefined
         ? { run: request.stampAs.run }
         : {}),
      ...(request.stampAs.host ? { host: true } : {}),
      at: stampSecondsNow(),
   };
}

/** Whether the staging CTAS carries its stamp, committed with it. */
function stampsWithCreate(request: DatabaseBuildRequest): boolean {
   return (
      capabilitiesOf(request.persistSource.dialectName).stampsWithCreate &&
      stagingStamp(request) !== undefined
   );
}

/**
 * The statement that stamps `stagingTableName` with its build, appended to
 * its CTAS where the dialect commits the two together; empty otherwise.
 */
function stampWithCreate(
   request: DatabaseBuildRequest,
   stagingTableName: string,
): string {
   const build = stagingStamp(request);
   if (!build || !stampsWithCreate(request)) return "";
   return `;\n${ownedTableMarkSql(
      stagingTableName.split("."),
      request.stampAs!.owner,
      request.persistSource.dialectName,
      undefined,
      build,
   )}`;
}

/** The generation an instruction builds, when it names one. */
function generationOf(instruction: {
   generation?: unknown;
}): number | undefined {
   return isGeneration(instruction.generation)
      ? instruction.generation
      : undefined;
}

/**
 * The column contract, read over the staging table before the swap: a
 * capture that fails, or an input that changed while the CTAS read it, drops
 * it and leaves the previous table serving.
 */
async function stagingContract(
   {
      connection,
      runOptions,
      persistSource,
      instruction,
      assertInputsHold,
   }: DatabaseBuildRequest,
   stagingTableName: string,
   dropStaging: () => Promise<void>,
): Promise<ColumnContract> {
   try {
      const contract = await captureDatabaseContract({
         connection: {
            dialectName: persistSource.dialectName,
            runSQL: (sql, options) =>
               connection.runSQL(sql, { ...runOptions, ...options }),
         },
         tableName: stagingTableName,
         physicalTableName: instruction.physicalTableName,
         declared: persistSourceDeclaredColumns(persistSource),
      });
      await assertInputsHold?.();
      return contract;
   } catch (err) {
      await dropStaging();
      throw err;
   }
}

/**
 * The staging CTAS, under the run's signal; its cost in bytes where the
 * backend reports one. Into a DuckLake catalog, each column the build SELECT
 * computes as a 128-bit integer (DuckDB's sum of BIGINTs) is stored as
 * DECIMAL(38,0), as an extract build stores it: DuckLake would write the
 * 128-bit type to Parquet as a DOUBLE, losing every digit past 2^53, and the
 * served copy would leave the column out. A value past 38 digits fails that
 * cast, and the CTAS runs again uncast, as before.
 */
async function createStaging(
   request: DatabaseBuildRequest,
   quotedStaging: string,
): Promise<number | undefined> {
   const { connection, buildSQL, runOptions, signal, instruction } = request;
   const stagingTableName = stagingNameOf(
      instruction.physicalTableName,
      instruction.sourceEntityId,
      generationOf(instruction),
   );
   // A run cancelled before its read starts reads nothing; a driver
   // that honours the signal cancels the read in flight.
   if (signal?.aborted) throw new BuildCancelledError();
   // On a dialect that commits them together, the stamp rides the CTAS.
   const stamp = stampWithCreate(request, stagingTableName);
   const ctas = (selectSQL: string) =>
      withCancelSignal(signal, () =>
         connection.runSQL(
            `CREATE TABLE ${quotedStaging} AS (${selectSQL})${stamp}`,
            signal ? { ...runOptions, abortSignal: signal } : runOptions,
         ),
      );
   const exactIntegers = await ducklakeExactIntegers(request, stagingTableName);
   let created: Awaited<ReturnType<typeof ctas>>;
   if (exactIntegers.length === 0) {
      created = await ctas(buildSQL);
   } else {
      try {
         created = await ctas(
            castToDeclaredTypes(buildSQL, [], { exactIntegers }),
         );
      } catch (err) {
         if (!isExactIntegerOverflow(err) || signal?.aborted) throw err;
         logger.warn(
            "A computed 128-bit integer has more digits than DECIMAL(38,0) keeps; the table is built with the types the build computed",
            { stagingTableName, code: errorCodeOf(err) },
         );
         await connection.runSQL(
            `DROP TABLE IF EXISTS ${quotedStaging}`,
            runOptions,
         );
         created = await ctas(buildSQL);
      }
   }
   // Cancelled while it read (a driver that ignores the signal): the
   // staging table is dropped and never swapped into place.
   if (signal?.aborted) throw new BuildCancelledError();
   return created?.runStats?.queryCostBytes;
}

/**
 * `request` with its build SQL answering each column as the type a DuckLake
 * table stores it as (ducklake_column_types.ts), for a full build and
 * a delta alike; `request` itself for any other target.
 */
async function withDuckLakeTypes(
   request: DatabaseBuildRequest,
): Promise<DatabaseBuildRequest> {
   const { connection, buildSQL, instruction } = request;
   if (!(await isDuckLakeTable(connection, instruction.physicalTableName))) {
      return request;
   }
   const described = await describedBuild(request);
   return described
      ? { ...request, buildSQL: selectAsStored(buildSQL, described) }
      : request;
}

/**
 * The columns of the build SELECT, which is prepared and not run; undefined
 * when it does not describe, which the statement that runs it reports.
 */
async function describedBuild({
   connection,
   buildSQL,
   runOptions,
   instruction,
}: DatabaseBuildRequest): Promise<
   { name: string; type: string }[] | undefined
> {
   try {
      // One row per column: bounded as a schema read is, never the
      // driver's default of 10 rows.
      const described = await connection.runSQL(`DESCRIBE (${buildSQL})`, {
         ...runOptions,
         rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
      });
      return (described.rows as Record<string, unknown>[]).map((r) => ({
         name: String(r.column_name ?? ""),
         type: String(r.column_type ?? ""),
      }));
   } catch (err) {
      logger.warn(
         "Could not describe a DuckLake build's columns; storing them with the types the build computes",
         {
            physicalTableName: instruction.physicalTableName,
            code: errorCodeOf(err),
         },
      );
      return undefined;
   }
}

/**
 * The columns of a DuckDB build into a DuckLake catalog that the build SELECT
 * computes as a 128-bit integer ({@link wideIntegerColumns}); none for any
 * other target. Read by describing the SELECT, which prepares it and runs
 * nothing. A describe that fails casts nothing: the CTAS reports the error.
 */
async function ducklakeExactIntegers(
   request: DatabaseBuildRequest,
   stagingTableName: string,
): Promise<string[]> {
   // Only DuckDB's dialect names an attached catalog, so any other target
   // answers false here without a read.
   if (!(await isDuckLakeTable(request.connection, stagingTableName))) {
      return [];
   }
   return wideIntegerColumns((await describedBuild(request)) ?? []);
}

/**
 * Drop the staging table of a build that failed. Never throws: the build's own
 * failure is what the caller reports, so a failed drop is only logged, as the
 * table it leaves behind in the warehouse.
 */
async function dropStagingAfterFailure({
   connection,
   runOptions,
   dialect,
   stagingTableName,
   connectionName,
}: {
   connection: Pick<MalloyConnection, "runSQL">;
   runOptions: DatabaseBuildRequest["runOptions"];
   dialect: string;
   stagingTableName: string;
   connectionName: string;
}): Promise<void> {
   try {
      await connection.runSQL(
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(stagingTableName, dialect)}`,
         runOptions,
      );
   } catch (cleanupErr) {
      logger.error(
         "Failed to clean up staging table after a failed build; physical leak",
         {
            stagingTableName,
            connectionName,
            cleanupCode: errorCodeOf(cleanupErr),
         },
      );
   }
}

interface SwapArgs {
   connection: Pick<MalloyConnection, "runSQL">;
   runOptions: DatabaseBuildRequest["runOptions"];
   dialect: string;
   physicalTableName: string;
   stagingTableName: string;
   backupTableName: string;
   connectionName: string;
}

/**
 * Put a built staging table in place of the served one. On a dialect with
 * transactional DDL the swap is one atomic transaction
 * ({@link swapInTransaction}); elsewhere the served table is renamed aside
 * first and dropped only once the new one holds its name
 * ({@link swapByRenamingAside}). Either way a failure leaves the physical name
 * holding the previous table or the new one, never neither for good, and gives
 * back the staging table once the served one is intact.
 */
/**
 * Record a full rebuild of an incremental table on its run's record before
 * its swap (`noteReseed`), at the address its boundary is kept under and the
 * generation it writes: a record that fails drops the staging table and
 * fails the build, with the previous table still serving.
 */
async function noteReseedOrDrop(
   request: Pick<
      DatabaseBuildRequest,
      "incrementalRefresh" | "instruction" | "persistSource"
   >,
   dropStaging: () => Promise<void>,
): Promise<void> {
   const { incrementalRefresh, instruction, persistSource } = request;
   const noteReseed = incrementalRefresh?.context.noteReseed;
   if (!incrementalRefresh || !noteReseed) return;
   try {
      await noteReseed({
         sourceEntityId: incrementalRefresh.lineage.sourceEntityId,
         physicalTableName: instruction.physicalTableName,
         connectionName: persistSource.connectionName,
         ...(isGeneration(instruction.generation)
            ? { generation: instruction.generation }
            : {}),
      });
   } catch (err) {
      await dropStaging();
      throw err;
   }
}

/**
 * Record a built staging table, then the swap about to begin
 * (target_checkpoints.ts): a record that fails drops the staging table and
 * fails the build, with the previous table still serving.
 */
async function checkpointOrDrop(
   checkpoint: TargetCheckpoint | undefined,
   dropStaging: () => Promise<void>,
): Promise<void> {
   if (!checkpoint) return;
   try {
      await checkpoint.phase("built");
      await checkpoint.phase("swapping");
   } catch (err) {
      await dropStaging();
      throw err;
   }
}

/**
 * Set (`true`) on a connection whose swap renames aside whatever its dialect
 * says: a test warehouse standing in for one whose DDL is not transactional.
 */
export const SWAP_RENAMES_ASIDE = Symbol.for("publisher.swapRenamesAside");

/**
 * Whether a swap onto `connection`'s tables renames the served table aside
 * (and can leave a backup), rather than running as one transaction.
 */
export function swapRenamesAside(connection: object, dialect: string): boolean {
   return (
      (connection as Record<symbol, unknown>)[SWAP_RENAMES_ASIDE] === true ||
      !capabilitiesOf(dialect).transactionalSwap
   );
}

export async function swapIntoPlace(args: SwapArgs): Promise<void> {
   if (!swapRenamesAside(args.connection, args.dialect)) {
      await swapInTransaction(args);
      return;
   }
   await swapByRenamingAside(args);
}

/**
 * `DROP TABLE IF EXISTS <physical>` then `ALTER TABLE <staging> RENAME TO
 * <physical>`, as one transaction sent as ONE driver call. A reader sees the
 * previous table or the new one, never no table, and a failure of either
 * statement rolls both back, leaving the served table as it was. That covers
 * a Postgres view over the served table: it makes the DROP fail, so the build
 * fails with the table intact (rather than the view following a rename to a
 * name that is then dropped). No existence probe is needed.
 *
 * One call, because the transaction must not span calls: Malloy's Postgres
 * connections take a session per call (a pooled one from `pg.Pool`, or a new
 * client each time), so a BEGIN sent on its own would bracket nothing.
 * - Postgres: no BEGIN/COMMIT in the text. The simple query protocol runs a
 *   multi-statement string as one implicit transaction, which a failure rolls
 *   back and ends, so no session is left in an aborted transaction.
 * - DuckDB: a multi-statement string autocommits each statement, so it is
 *   bracketed by BEGIN TRANSACTION/COMMIT, and a ROLLBACK follows a failure as
 *   its own call. That reaches the same session: a DuckDB connection holds one.
 */
async function swapInTransaction({
   connection,
   runOptions,
   dialect,
   physicalTableName,
   stagingTableName,
   connectionName,
}: SwapArgs): Promise<void> {
   const run = async (sql: string) => {
      await connection.runSQL(sql, runOptions);
   };
   // Unset until the swap's statements are made: a failure making the
   // fence table opens no transaction, and still gives the staging back.
   let rollback: string | undefined;
   try {
      // A fenced run's epoch, checked and raised in the swap's transaction.
      const prelude = await inPlaceFence({ dialect, physicalTableName, run });
      const swap = transactionalSwapSql(dialect, {
         quotedPhysical: TablePath.renderManifest(physicalTableName, dialect),
         quotedStaging: TablePath.renderManifest(stagingTableName, dialect),
         renameTarget: TablePath.renderRenameTarget(physicalTableName, dialect),
         ...(prelude ? { prelude } : {}),
      });
      rollback = swap.rollback;
      // Publisher's own transaction, several statements in one call: admitted
      // past a locked instance's one-statement rule for this exact text only
      // (duckdb_lockdown.ts). It embeds no author SQL.
      await runAsInternalStatement(swap.sql, () => run(swap.sql));
      return;
   } catch (failure) {
      if (rollback !== undefined) {
         try {
            await run(rollback);
         } catch (rollbackErr) {
            // Usually no transaction was left open, which is harmless.
            logger.warn("Failed to roll back a materialized table swap", {
               physicalTableName,
               connectionName,
               code: errorCodeOf(rollbackErr),
               // The swap's error can quote its SQL; it reaches the run's
               // record.
               causeCode: errorCodeOf(failure),
            });
         }
      }
      // Rolled back, so the served table is as it was.
      await dropStagingAfterFailure({
         connection,
         runOptions,
         dialect,
         stagingTableName,
         connectionName,
      });
      throw fenceStaleOf(failure, physicalTableName) ?? failure;
   }
}

/** Whether a statement failed because other objects depend on what it drops. */
export function dependedOn(err: unknown): boolean {
   const code = (err as { code?: unknown } | null)?.code;
   return (
      code === "2BP01" ||
      /depend on it|dependent objects|has dependent/i.test(errMessage(err))
   );
}

export { isTableNotFound };

/**
 * The swap where DDL is not transactional: the served table is renamed aside
 * to `backupTableName`, the staging table renamed onto the physical name, and
 * only then is the backup dropped. Plain `ALTER TABLE ... RENAME TO` and
 * `DROP TABLE IF EXISTS`: three statements on a rebuild and no existence
 * probe, since a not-found from moving the served table aside is what says
 * there is none. Between the two renames a reader finds no table under the
 * physical name (a not-found error, never a partial table).
 *
 * What survives each failure:
 * - moving the served table aside fails, other than as not-found: when a
 *   probe (`SELECT 1 ... WHERE 1 = 0`, reading no rows) shows the served table
 *   is there, the backup name is stale, so it is dropped and the move retried
 *   once. Otherwise, or when the retry fails, the served table is untouched,
 *   staging is dropped and the error raised. This is the only probe, and only
 *   its success counts: a probe that fails for any reason aborts the swap.
 * - renaming staging into place fails: the backup is renamed back, then
 *   staging is dropped; when that restore fails too, both are kept (an error
 *   names them) and nothing is dropped.
 * - dropping the backup fails: the new table is already served; the backup is
 *   left (a warning names it). Named for its run, no later build drops it:
 *   an operator does.
 *
 * A backup with no table under the physical name is what a crash between the
 * two renames leaves: it is the last served copy, so it is restored if this
 * swap fails, and dropped only once the new table holds the name.
 */
async function swapByRenamingAside({
   connection,
   runOptions,
   dialect,
   physicalTableName,
   stagingTableName,
   backupTableName,
   connectionName,
}: SwapArgs): Promise<void> {
   const run = async (sql: string) => {
      await connection.runSQL(sql, runOptions);
   };
   const quotedPhysical = TablePath.renderManifest(physicalTableName, dialect);
   const quotedStaging = TablePath.renderManifest(stagingTableName, dialect);
   const quotedBackup = TablePath.renderManifest(backupTableName, dialect);
   // Not always the bare name: on some dialects a bare rename target moves
   // the table into the session's default container.
   const renameToPhysical = TablePath.renderRenameTarget(
      physicalTableName,
      dialect,
   );
   const moveAside = `ALTER TABLE ${quotedPhysical} RENAME TO ${TablePath.renderRenameTarget(backupTableName, dialect)}`;
   const dropStaging = () =>
      dropStagingAfterFailure({
         connection,
         runOptions,
         dialect,
         stagingTableName,
         connectionName,
      });

   // Whether the previous table is known to sit under the backup name. False
   // also when a crash stranded it there: that copy is restored or dropped
   // below by trying, not by knowing.
   let movedAside = true;
   try {
      await run(moveAside);
   } catch (moveErr) {
      if (isTableNotFound(moveErr)) {
         movedAside = false;
      } else {
         try {
            await run(`SELECT 1 FROM ${quotedPhysical} WHERE 1 = 0`);
         } catch {
            // Whether the served table is there is unknown, so the backup may
            // be the last served copy: touch nothing.
            await dropStaging();
            throw moveErr;
         }
         // The served table is there, so a table under the backup name is
         // stale, and may be what the move collided with.
         try {
            await run(`DROP TABLE IF EXISTS ${quotedBackup}`);
            await run(moveAside);
         } catch (retryErr) {
            // The served table was not moved: it is as it was.
            await dropStaging();
            throw retryErr;
         }
      }
   }

   try {
      await run(`ALTER TABLE ${quotedStaging} RENAME TO ${renameToPhysical}`);
   } catch (err) {
      // Put the previous table back: the one just moved aside, or one a crash
      // stranded under the backup name.
      try {
         await run(`ALTER TABLE ${quotedBackup} RENAME TO ${renameToPhysical}`);
      } catch (restoreErr) {
         if (movedAside || !isTableNotFound(restoreErr)) {
            // Nothing is dropped: the previous table is (or may be) under the
            // backup name and the new one under the staging name.
            logger.error(
               "Failed to put a materialized table in place or restore the previous one; both are kept",
               {
                  physicalTableName,
                  backupTableName,
                  stagingTableName,
                  connectionName,
                  code: errorCodeOf(err),
                  restoreCode: errorCodeOf(restoreErr),
               },
            );
            throw err;
         }
         // No backup: there was nothing to restore.
      }
      await dropStaging();
      throw err;
   }

   // Also drops a copy a crash stranded under the backup name, now replaced.
   try {
      await run(`DROP TABLE IF EXISTS ${quotedBackup}`);
   } catch (dropErr) {
      logger.warn(
         "Failed to drop the previous copy of a rebuilt materialized table; it is left under its backup name for an operator to drop",
         {
            physicalTableName,
            backupTableName,
            connectionName,
            code: errorCodeOf(dropErr),
         },
      );
   }
}
