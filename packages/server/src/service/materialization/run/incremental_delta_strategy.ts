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

import { inPlaceFence } from "./fence_in_place";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";
import { transactsInScriptingBlock } from "./warehouse_sql";
import { TablePath } from "../../core/quoting";
import { ManifestEntry } from "../domain/types";
import type { DatabaseBuildRequest } from "./tier";
import { warehouseDeltaTarget } from "./incremental_apply";
import { refreshOneSourceIncrementally } from "./incremental_build";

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
         // A fenced run's epoch, checked and raised in the delta's transaction.
         fence: () =>
            inPlaceFence({
               dialect,
               physicalTableName: instruction.physicalTableName,
               run: (sql) =>
                  connection.runSQL(sql, { ...runOptions, rowLimit: 1 }),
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
      },
      manifest,
      upstreamReuse: request.upstreamReuse,
      schemaReader: connection,
   });
}
