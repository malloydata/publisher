// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   IncrementalLedgerEntry,
   IncrementalStrategy,
   LedgerTableIdentity,
} from "../DatabaseInterface";
import { DuckDBConnection } from "./DuckDBConnection";

/**
 * DuckDB-backed store for the incremental `covered_through` boundaries.
 *
 * One row per (environment, connection, physical table): the exclusive upper end
 * of the watermark range that table is known to contain, plus the declarations it
 * was computed under and the source address it was computed for.
 *
 * Keyed on the table because that is what the boundary is a fact about. The source
 * address and package name are recorded but are NOT keys, so a table shared across
 * package versions keeps one boundary (see the schema comment).
 *
 * The key includes the STORE: a database table and a destination table with the
 * same name are different tables. Without it they would share one row and each
 * would overwrite the other, so both would re-seed forever.
 *
 * No locking of its own: the `active_key` unique index on `materializations`
 * already guarantees one active run per (environment, package).
 *
 * Writes are upserts because a boundary has one current value; a retried advance
 * lands on the same row and is a no-op.
 */
export class IncrementalLedgerRepository {
   constructor(private db: DuckDBConnection) {}

   async get(
      environmentId: string,
      table: LedgerTableIdentity,
   ): Promise<IncrementalLedgerEntry | null> {
      const row = await this.db.get<Record<string, unknown>>(
         `SELECT * FROM incremental_ledger
           WHERE environment_id = ? AND connection_name = ?
             AND storage_destination_name = ? AND physical_table_name = ?`,
         [
            environmentId,
            table.connectionName,
            // '' is the database sentinel the key stores; see the schema comment
            // for why the key cannot carry a NULL.
            table.storageDestinationName ?? "",
            table.physicalTableName,
         ],
      );
      return row ? mapRow(row) : null;
   }

   /**
    * Record a boundary, replacing whatever this table had before. `created_at`
    * survives a replace (it dates the table's first seed, which is the useful
    * thing to know), while `advanced_at` moves with every write.
    *
    * `package_name` and `source_entity_id` are overwritten with the writer's, so
    * the row always names whoever last advanced it — which is the honest answer
    * for a table that several versions of a package refresh in turn.
    */
   async upsert(
      entry: Omit<IncrementalLedgerEntry, "createdAt" | "advancedAt">,
   ): Promise<IncrementalLedgerEntry> {
      const now = new Date().toISOString();
      const rows = await this.db.all<Record<string, unknown>>(
         `INSERT INTO incremental_ledger (
             environment_id, package_name, source_entity_id,
             covered_through_value, covered_through_type,
             watermark_dimension, merge_key_dimensions, derived_strategy,
             physical_table_name, connection_name, storage_destination_name,
             advanced_by_materialization_id, advanced_at, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (environment_id, connection_name,
                       storage_destination_name, physical_table_name)
          DO UPDATE SET
             package_name = EXCLUDED.package_name,
             source_entity_id = EXCLUDED.source_entity_id,
             covered_through_value = EXCLUDED.covered_through_value,
             covered_through_type = EXCLUDED.covered_through_type,
             watermark_dimension = EXCLUDED.watermark_dimension,
             merge_key_dimensions = EXCLUDED.merge_key_dimensions,
             derived_strategy = EXCLUDED.derived_strategy,
             storage_destination_name = EXCLUDED.storage_destination_name,
             advanced_by_materialization_id = EXCLUDED.advanced_by_materialization_id,
             advanced_at = EXCLUDED.advanced_at
          RETURNING *`,
         [
            entry.environmentId,
            entry.packageName,
            entry.sourceEntityId,
            entry.coveredThroughValue,
            entry.coveredThroughType,
            entry.watermarkDimension,
            JSON.stringify(entry.mergeKeyDimensions),
            entry.derivedStrategy,
            entry.physicalTableName,
            entry.connectionName,
            entry.storageDestinationName ?? "",
            entry.advancedByMaterializationId,
            now,
            now,
         ],
      );
      return mapRow(rows[0]);
   }

   /**
    * Forget a table's boundary. Used when a forced full rebuild replaces the
    * table's contents wholesale: the old boundary describes data that no longer
    * exists, and leaving it would let the next delta start mid-table.
    */
   async deleteEntry(
      environmentId: string,
      table: LedgerTableIdentity,
   ): Promise<void> {
      // Exactly the row this table owns. The key carries the store, so a rebuild
      // of one table cannot clear a boundary measured on another that happens to
      // share its connection and name.
      await this.db.run(
         `DELETE FROM incremental_ledger
           WHERE environment_id = ? AND connection_name = ?
             AND storage_destination_name = ? AND physical_table_name = ?`,
         [
            environmentId,
            table.connectionName,
            table.storageDestinationName ?? "",
            table.physicalTableName,
         ],
      );
   }

   async deleteByEnvironmentId(environmentId: string): Promise<void> {
      await this.db.run(
         "DELETE FROM incremental_ledger WHERE environment_id = ?",
         [environmentId],
      );
   }

   /** Whether any boundary is tagged with a package (see deleteByPackage). */
   async hasAnyForPackage(
      environmentId: string,
      packageName: string,
   ): Promise<boolean> {
      const row = await this.db.get<{ one: number }>(
         "SELECT 1 AS one FROM incremental_ledger WHERE environment_id = ? AND package_name = ? LIMIT 1",
         [environmentId, packageName],
      );
      return row !== null;
   }

   /**
    * Forget every boundary tagged with a package, for when that package is
    * deleted. Best-effort because the package is not part of the key: the tag
    * names whoever last advanced a row, so a table shared across versions keeps
    * its boundary if another version wrote it last. That costs at most one seed.
    */
   async deleteByPackage(
      environmentId: string,
      packageName: string,
   ): Promise<void> {
      await this.db.run(
         "DELETE FROM incremental_ledger WHERE environment_id = ? AND package_name = ?",
         [environmentId, packageName],
      );
   }
}

function mapRow(row: Record<string, unknown>): IncrementalLedgerEntry {
   return {
      environmentId: row.environment_id as string,
      packageName: row.package_name as string,
      sourceEntityId: row.source_entity_id as string,
      coveredThroughValue: row.covered_through_value as string,
      coveredThroughType: row.covered_through_type as string,
      watermarkDimension: row.watermark_dimension as string,
      mergeKeyDimensions: parseNameList(row.merge_key_dimensions),
      derivedStrategy: row.derived_strategy as IncrementalStrategy,
      physicalTableName: row.physical_table_name as string,
      connectionName: row.connection_name as string,
      storageDestinationName:
         typeof row.storage_destination_name === "string" &&
         row.storage_destination_name.length > 0
            ? row.storage_destination_name
            : undefined,
      advancedByMaterializationId:
         row.advanced_by_materialization_id != null
            ? (row.advanced_by_materialization_id as string)
            : null,
      advancedAt: new Date(row.advanced_at as string),
      createdAt: new Date(row.created_at as string),
   };
}

/**
 * The recorded merge keys. An unreadable value degrades to `[]`, which reads as
 * "range replace" and therefore as a MISMATCH against any merge declaration —
 * the direction that forces a re-seed rather than a merge applied under keys we
 * could not confirm.
 */
function parseNameList(value: unknown): string[] {
   if (value == null) return [];
   if (Array.isArray(value)) return value.map(String);
   try {
      const parsed = JSON.parse(String(value));
      return Array.isArray(parsed) ? parsed.map(String) : [];
   } catch {
      return [];
   }
}
