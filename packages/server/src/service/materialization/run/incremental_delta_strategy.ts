// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The database tier's incremental path ({@link buildDatabaseDelta}): a
 * bounded delta applied by the source's own warehouse to the table it serves,
 * or `undefined` when the table must be rebuilt in full. Called by the
 * database tier (database_build_strategy.ts) before its staging CTAS.
 *
 * The decision (seed, delta or skip) is the shared planner's in
 * incremental_build.ts; the delta's SQL is incremental_apply.ts's. This module
 * only joins them for one warehouse table.
 */

import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";
import { transactsInScriptingBlock } from "./warehouse_sql";
import { enforceBuildGate, ROW_LOCAL_CHECKS } from "../../testing/build_gate";
import { TablePath } from "../../core/quoting";
import { ManifestEntry } from "../domain/types";
import type { DatabaseBuildRequest } from "./tier";
import { warehouseDeltaTarget } from "./incremental_apply";
import { refreshOneSourceIncrementally } from "./incremental_build";
import { stagingNameOf } from "./build_table_names";
import { createStagingTable, dropStagingAfterFailure } from "./staging_table";
import { BuildCancelledError } from "../domain/build_cancelled";

/**
 * Incremental refresh of a database table: a source with
 * `refresh="incremental"` and a usable watermark advances by a bounded delta
 * the warehouse applies to its own table. Answers `undefined` — rebuild it in
 * full — for any other source, and for one whose ledger says a delta cannot be
 * trusted (the shared planner decides seed, delta or skip).
 */
export async function buildDatabaseDelta(
   request: DatabaseBuildRequest,
): Promise<ManifestEntry | undefined> {
   const {
      persistSource,
      instruction,
      connection,
      manifest,
      buildSQL,
      runOptions,
      incrementalRefresh,
      checkpoint,
   } = request;
   if (!incrementalRefresh) return undefined;
   const dialect = persistSource.dialectName;
   // The build gate on a delta: the checks one row answers alone, over the
   // delta's rows, before they reach the table that serves. A key, a row
   // count or recency is a question of the whole table, which a delta writes
   // in place: a data run answers it.
   const rowChecks = request.testGate?.filter((t) =>
      ROW_LOCAL_CHECKS.has(t.check.kind),
   );
   const read = async (sql: string) => {
      const result = await connection.runSQL(sql, {
         ...runOptions,
         ...(request.signal ? { abortSignal: request.signal } : {}),
         rowLimit: 1,
      });
      return { rows: result.rows as Record<string, unknown>[] };
   };
   // Gated, the delta is staged as a full build stages its table: written
   // once under the staging name, then gated and applied from there, so the
   // gate checks the rows the apply writes. Dropped whatever the outcome.
   const stagingTableName = stagingNameOf(
      instruction.physicalTableName,
      instruction.sourceEntityId,
   );
   const dropStaging = () =>
      dropStagingAfterFailure({
         connection,
         runOptions,
         dialect,
         stagingTableName,
         connectionName: persistSource.connectionName,
      });
   const gated =
      rowChecks && rowChecks.length > 0
         ? {
              stageDelta: async (deltaSQL: string) => {
                 const quotedStaging = TablePath.renderManifest(
                    stagingTableName,
                    dialect,
                 );
                 await connection.runSQL(
                    `DROP TABLE IF EXISTS ${quotedStaging}`,
                    runOptions,
                 );
                 try {
                    if (request.signal?.aborted)
                       throw new BuildCancelledError();
                    // Through the full build's CTAS, so a DuckLake target
                    // keeps a 128-bit sum's every digit here too.
                    await createStagingTable({
                       connection,
                       runOptions,
                       signal: request.signal,
                       stagingTableName,
                       quotedStaging,
                       selectSQL: deltaSQL,
                    });
                    if (request.signal?.aborted)
                       throw new BuildCancelledError();
                 } catch (err) {
                    await dropStaging();
                    throw err;
                 }
                 return {
                    rowsSQL: `SELECT * FROM ${quotedStaging}`,
                    drop: dropStaging,
                 };
              },
              beforeApply: (rowsSQL: string) =>
                 enforceBuildGate(persistSource.name, rowChecks, {
                    table: `(${rowsSQL}) AS __gate_delta`,
                    dialect,
                    read,
                    ...(request.signal ? { signal: request.signal } : {}),
                 }),
           }
         : {};
   return refreshOneSourceIncrementally({
      ...incrementalRefresh,
      persistSource,
      instruction,
      target: {
         ...warehouseDeltaTarget({
            dialect,
            runner: (sql, options) =>
               connection.runSQL(sql, { ...runOptions, ...options }),
            quotedTablePath: TablePath.renderManifest(
               instruction.physicalTableName,
               dialect,
            ),
            lineage: incrementalRefresh.lineage,
            // The CTAS's own SQL, so a delta computes what a rebuild would
            // (see deltaSelect).
            sourceSQL: buildSQL,
            // The run's cancel reaches the delta's script, which runs in a
            // transaction its failure rolls back. Not on Snowflake: there the
            // script is one EXECUTE IMMEDIATE block whose rollback is its own
            // EXCEPTION handler, which a cancelled statement is not known to run,
            // so the delta finishes and the build stops after it.
            ...(request.signal && !transactsInScriptingBlock(dialect)
               ? { abortSignal: request.signal }
               : {}),
            // Checked before the delta commits on every warehouse, Snowflake
            // too: a cancel that arrived before the script starts stops it.
            ...(request.signal ? { runSignal: request.signal } : {}),
         }),
         // The build stamp on the table, which the delta guard compares
         // with the build its boundary describes.
         readStamp: async () => {
            const stamp = await readBuildStamp(
               databaseTableSite(connection, runOptions),
               instruction.physicalTableName,
            );
            if (stamp === "unread") return "unread";
            return typeof stamp === "object" ? stamp : undefined;
         },
         ...(checkpoint
            ? {
                 // The range and the generation recorded before the delta's
                 // script runs (target_checkpoints.ts).
                 beforeDelta: (range) =>
                    checkpoint.phase("building", {
                       deltaRange: { start: range.start, end: range.end },
                       ...(typeof instruction.generation === "number"
                          ? { generation: instruction.generation }
                          : {}),
                    }),
              }
            : {}),
         // The build gate on the delta (staged, then gated before apply).
         ...gated,
      },
      manifest,
      upstreamReuse: request.upstreamReuse,
      schemaReader: connection,
   });
}
