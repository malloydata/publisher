// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   MaterializationTarget,
   MaterializationTargetPhase,
   MaterializationTargetWrite,
   StatementHandles,
} from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { logger } from "../../logger";
import type { Row } from "./rows";

const COLUMNS =
   "materialization_id, source_entity_id, environment_id, kind, address, generation, physical_name, staging_name, phase, statement_handles, entry, delta_range, owes, updated_at, started_at";

/**
 * The `materialization_targets` table (migration 0032, and
 * `materialization_target_started_at`): one row per table a run builds, keyed
 * by the run, the source entity and the table, each phase written before the
 * warehouse step it guards. A run's rows go with its record
 * (MaterializationRepository and the package and version deletes prune what
 * no record names). `updated_at` also moves on each renewal of the run's
 * lease while the target is in flight (MaterializationRepository.renewLease);
 * `started_at` is written on the first `building` and never again.
 */
export class MaterializationTargetRepository {
   constructor(
      private readonly db: CatalogDriver,
      // Epoch millis: the run lease's clock, so a spec decides the time.
      private readonly now: () => number = () => Date.now(),
   ) {}

   /**
    * Write one target's row. A write naming `kind` and `address` inserts
    * the row, or updates the row of the same key (its statement handles
    * kept once recorded: they change only through {@link writeHandles});
    * any other write updates the row, and throws when there is none (a phase
    * for a target the run never planned). A field left out keeps its value.
    */
   async write(write: MaterializationTargetWrite): Promise<void> {
      await writeTarget(this.db, write, this.now());
   }

   /** Several targets' rows, in one transaction: all of them or none. */
   async writeAll(
      writes: readonly MaterializationTargetWrite[],
   ): Promise<void> {
      if (writes.length === 0) return;
      await this.db.transaction(async (tx) => {
         const now = this.now();
         for (const write of writes) await writeTarget(tx, write, now);
      });
   }

   /** See ResourceRepository.listOwingMaterializationTargets. */
   async listOwing(query: {
      environmentId: string;
      physicalTableName: string;
   }): Promise<MaterializationTarget[]> {
      const rows = await this.db.all<Row>(
         `SELECT ${COLUMNS} FROM materialization_targets
           WHERE environment_id = ? AND physical_name = ? AND owes IS NOT NULL`,
         [query.environmentId, query.physicalTableName],
      );
      return rows.map(mapRow).filter((t) => (t.owes?.length ?? 0) > 0);
   }

   /** See ResourceRepository.findSwappedMaterializationTarget. */
   async findSwapped(query: {
      environmentId: string;
      address: string;
      generation: number;
      physicalTableName: string;
      excludeRunId: string;
   }): Promise<MaterializationTarget | null> {
      const rows = await this.db.all<Row>(
         // A host-instructed run's build only: a standalone run's
         // generations are its own store's, and can meet a host's numbers.
         `SELECT ${COLUMNS.split(", ")
            .map((c) => `t.${c}`)
            .join(", ")} FROM materialization_targets t
           JOIN materializations m ON m.id = t.materialization_id
           WHERE t.environment_id = ? AND t.address = ? AND t.generation = ?
             AND t.physical_name = ? AND t.phase = 'swapped' AND t.entry IS NOT NULL
             AND t.materialization_id <> ? AND m.mode = 'orchestrated'
           ORDER BY t.updated_at DESC LIMIT 1`,
         [
            query.environmentId,
            query.address,
            query.generation,
            query.physicalTableName,
            query.excludeRunId,
         ],
      );
      return rows.length > 0 ? mapRow(rows[0]) : null;
   }

   /** See ResourceRepository.writeMaterializationTargetHandles. */
   async writeHandles(
      key: {
         materializationId: string;
         sourceEntityId: string;
         physicalTableName: string;
      },
      handles: StatementHandles,
   ): Promise<void> {
      await this.db.run(
         `UPDATE materialization_targets SET statement_handles = ?, updated_at = ?
           WHERE materialization_id = ? AND source_entity_id = ? AND physical_name = ?`,
         [
            JSON.stringify(handles),
            new Date(this.now()).toISOString(),
            key.materializationId,
            key.sourceEntityId,
            key.physicalTableName,
         ],
      );
   }

   /** A run's targets, ordered by source entity and table. */
   async listByRun(
      materializationId: string,
   ): Promise<MaterializationTarget[]> {
      const rows = await this.db.all<Row>(
         `SELECT ${COLUMNS} FROM materialization_targets WHERE materialization_id = ? ORDER BY source_entity_id, physical_name`,
         [materializationId],
      );
      return rows.map(mapRow);
   }
}

/**
 * {@link MaterializationTargetRepository.write}, on `db` or a transaction, at
 * `nowMs`. A write of `building` sets `started_at` when the row has none.
 */
async function writeTarget(
   db: CatalogQueries,
   write: MaterializationTargetWrite,
   nowMs: number,
): Promise<void> {
   const now = new Date(nowMs).toISOString();
   const startedAt = write.phase === "building" ? now : null;
   const json = (value: object | null | undefined) =>
      value === undefined || value === null ? null : JSON.stringify(value);
   const nullable = [
      write.generation ?? null,
      write.stagingTableName ?? null,
      json(write.statementHandles),
      json(write.entry),
      json(write.deltaRange),
      // An empty list is written, as a debt settled.
      write.owes === undefined ? null : JSON.stringify(write.owes),
   ];
   if (write.kind !== undefined && write.address !== undefined) {
      await db.run(
         `INSERT INTO materialization_targets (${COLUMNS})
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT (materialization_id, source_entity_id, physical_name) DO UPDATE SET
             kind = excluded.kind,
             address = excluded.address,
             phase = excluded.phase,
             generation = coalesce(excluded.generation, materialization_targets.generation),
             staging_name = coalesce(excluded.staging_name, materialization_targets.staging_name),
             statement_handles = coalesce(materialization_targets.statement_handles, excluded.statement_handles),
             entry = coalesce(excluded.entry, materialization_targets.entry),
             delta_range = coalesce(excluded.delta_range, materialization_targets.delta_range),
             owes = coalesce(excluded.owes, materialization_targets.owes),
             updated_at = excluded.updated_at,
             started_at = coalesce(materialization_targets.started_at, excluded.started_at)`,
         [
            write.materializationId,
            write.sourceEntityId,
            write.environmentId,
            write.kind,
            write.address,
            nullable[0],
            write.physicalTableName,
            nullable[1],
            write.phase,
            nullable[2],
            nullable[3],
            nullable[4],
            nullable[5],
            now,
            startedAt,
         ],
      );
      return;
   }
   const updated = await db.all<Row>(
      `UPDATE materialization_targets SET
          phase = ?,
          generation = coalesce(?, generation),
          staging_name = coalesce(?, staging_name),
          statement_handles = coalesce(?, statement_handles),
          entry = coalesce(?, entry),
          delta_range = coalesce(?, delta_range),
          owes = coalesce(?, owes),
          updated_at = ?,
          started_at = coalesce(started_at, ?)
        WHERE materialization_id = ? AND source_entity_id = ? AND physical_name = ?
        RETURNING source_entity_id`,
      [
         write.phase,
         ...nullable,
         now,
         startedAt,
         write.materializationId,
         write.sourceEntityId,
         write.physicalTableName,
      ],
   );
   if (updated.length === 0) {
      throw new Error(
         `No target ${write.sourceEntityId} (${write.physicalTableName}) is recorded for run ${write.materializationId}, so its phase ${write.phase} was not written`,
      );
   }
}

/**
 * Delete the targets of the runs of environment `environmentId` that no run
 * record names any longer: called after each delete of run records, on its
 * transaction.
 */
export async function pruneOrphanTargets(
   tx: CatalogQueries,
   environmentId: string,
): Promise<void> {
   await tx.run(
      `DELETE FROM materialization_targets
        WHERE environment_id = ?
          AND materialization_id NOT IN (SELECT id FROM materializations WHERE environment_id = ?)`,
      [environmentId, environmentId],
   );
}

function mapRow(row: Row): MaterializationTarget {
   const id = row.materialization_id as string;
   return {
      materializationId: id,
      sourceEntityId: row.source_entity_id as string,
      environmentId: row.environment_id as string,
      kind: row.kind === "extract" ? "extract" : "stored",
      address: row.address as string,
      generation:
         row.generation === null || row.generation === undefined
            ? null
            : Number(row.generation),
      physicalTableName: row.physical_name as string,
      stagingTableName:
         row.staging_name != null ? (row.staging_name as string) : null,
      phase: row.phase as MaterializationTargetPhase,
      statementHandles: parsed<StatementHandles>(
         row.statement_handles,
         "statement_handles",
         id,
      ),
      entry: parsed<Record<string, unknown>>(row.entry, "entry", id),
      deltaRange: parsed<Record<string, unknown>>(
         row.delta_range,
         "delta_range",
         id,
      ),
      owes: parsed<string[]>(row.owes, "owes", id),
      updatedAt: new Date(row.updated_at as string),
      startedAt:
         row.started_at != null ? new Date(row.started_at as string) : null,
   };
}

/** A nullable JSON column; one that does not parse reads as null, logged. */
function parsed<T>(value: unknown, column: string, runId: string): T | null {
   if (value == null) return null;
   if (typeof value === "object") return value as T;
   try {
      return JSON.parse(value as string) as T;
   } catch {
      logger.warn(
         "A run target's JSON column did not parse; reading it as empty",
         {
            runId,
            column,
         },
      );
      return null;
   }
}
