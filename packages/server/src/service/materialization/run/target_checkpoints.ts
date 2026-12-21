// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's record of each table it builds, in the run store's
 * `materialization_targets` (docs/local-state.md, "What a run records as it
 * builds"): planned when the run knows its instructions, then each phase
 * written BEFORE the warehouse step it guards, so a boot after a crash knows,
 * per table, how far its build got and which names and statements it may
 * have left.
 *
 * A phase that cannot be written stops the build before its step: the write
 * throws, and the build fails with the served table as it was. A `failed`
 * write is the one exception: it follows a failure, so it is best-effort and
 * logged.
 */

import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import type {
   MaterializationTargetPhase,
   MaterializationTargetWrite,
   StatementHandles,
} from "../../../storage/DatabaseInterface";
import type { RunStore } from "../host";
import type { ExtractBuildOrder } from "../domain/extract_generation";
import { runBackupNameOf, scratchNameOf } from "./build_table_names";

/** One table a run means to build, as its row names it. */
export interface PlannedTarget {
   sourceEntityId: string;
   kind: "stored" | "extract";
   address: string;
   generation?: number;
   physicalTableName: string;
   connectionName: string;
   /** An extract's destination, where its generation's table is written. */
   storageDestinationName?: string;
}

/** An extract generation's target: the table its generation writes, or commits onto. */
export function extractTargetOf(order: ExtractBuildOrder): PlannedTarget {
   const { planned } = order;
   return {
      sourceEntityId: planned.sourceEntityId,
      kind: "extract",
      address: planned.address,
      generation: order.generation,
      physicalTableName: order.table,
      connectionName: planned.originConnection,
      ...(planned.destination
         ? { storageDestinationName: planned.destination.name }
         : {}),
   };
}

/** What a phase learned, written with it. */
export type PhaseFields = Partial<
   Pick<
      MaterializationTargetWrite,
      "generation" | "stagingTableName" | "statementHandles" | "deltaRange"
   >
> & { entry?: object };

/** One table's checkpoints, as a build writes them. */
export interface TargetCheckpoint {
   /** Write `phase` with what it learned; throws when the store does not take it. */
   phase(
      phase: Exclude<
         MaterializationTargetPhase,
         "planned" | "failed" | "parked"
      >,
      fields?: PhaseFields,
   ): Promise<void>;
   /** Write `failed`, best-effort: never throws. */
   failed(): Promise<void>;
   /**
    * Add to where its build's statements run (a Postgres session's backend
    * pid and start), its phase kept; throws when the store does not take it,
    * so the statement does not start unrecorded.
    */
   handles(extra: Record<string, unknown>): Promise<void>;
   /**
    * Record tables the build leaves in the warehouse for a later repair or
    * re-send to settle (`owes`), before its build begins. Best-effort.
    */
   owe(names: string[]): Promise<void>;
   /**
    * A re-send's settle of a cut-short swap (cut_swap.ts): record, before
    * its first rename, that it parks the table at the name under `parked`
    * and puts `backup` back (phase `parked`, both owed); `undefined` once
    * it is over, with what it still owes. Recording throws when the store
    * does not take it, so nothing is moved aside unrecorded.
    */
   settling(
      intent: { parked: string; backup: string } | undefined,
      owes?: string[],
   ): Promise<void>;
}

/** The store a run's checkpoints are written to. */
export type TargetStore = Pick<
   RunStore,
   "writeMaterializationTarget" | "writeMaterializationTargets"
> &
   Partial<
      Pick<
         RunStore,
         | "findSwappedMaterializationTarget"
         | "writeMaterializationTargetHandles"
         | "listOwingMaterializationTargets"
      >
   >;

/** The checkpoints of one run's targets. */
export class RunTargets {
   constructor(
      private readonly store: TargetStore,
      private readonly runId: string,
      private readonly environmentId: string,
   ) {}

   /** Record every target the run means to build, in one transaction. */
   async plan(targets: readonly PlannedTarget[]): Promise<void> {
      await this.store.writeMaterializationTargets(
         targets.map((t) => ({ ...this.rowOf(t), phase: "planned" })),
      );
   }

   /**
    * The checkpoints of `target`. Each write names the whole target, so a
    * target the run did not plan (an instruction the served plan did not
    * know) is recorded by its first phase.
    */
   of(target: PlannedTarget): TargetCheckpoint {
      const row = this.rowOf(target);
      const { sourceEntityId } = target;
      return {
         phase: async (phase, fields = {}) => {
            const { entry, ...rest } = fields;
            await this.store.writeMaterializationTarget({
               ...row,
               phase,
               ...rest,
               ...(entry !== undefined
                  ? { entry: entry as Record<string, unknown> }
                  : {}),
            });
         },
         handles: async (extra) => {
            await this.store.writeMaterializationTargetHandles?.(
               {
                  materializationId: this.runId,
                  sourceEntityId,
                  physicalTableName: target.physicalTableName,
               },
               { ...row.statementHandles!, ...extra },
            );
         },
         owe: async (names) => {
            try {
               await this.store.writeMaterializationTarget({
                  ...row,
                  phase: "planned",
                  owes: names,
               });
            } catch (err) {
               logger.warn("Could not record what a run target owes", {
                  runId: this.runId,
                  sourceEntityId,
                  code: errorCodeOf(err),
               });
            }
         },
         settling: async (intent, owes = []) => {
            await this.store.writeMaterializationTarget({
               ...row,
               // Before its build begins, as `owe` records.
               phase: intent ? "parked" : "planned",
               owes: intent ? [intent.parked, intent.backup] : owes,
            });
         },
         failed: async () => {
            try {
               await this.store.writeMaterializationTarget({
                  ...row,
                  phase: "failed",
               });
            } catch (err) {
               logger.warn("Could not record a run target's failed build", {
                  runId: this.runId,
                  sourceEntityId,
                  code: errorCodeOf(err),
               });
            }
         },
      };
   }

   /**
    * The entry another run of this environment recorded for `generation` of
    * the build at `address` into `physicalTableName`, once swapped: what
    * proves a re-sent instruction was already built. Undefined when none is.
    */
   async swappedEntry(
      address: string,
      generation: number,
      physicalTableName: string,
   ): Promise<Record<string, unknown> | undefined> {
      const found = await this.store.findSwappedMaterializationTarget?.({
         environmentId: this.environmentId,
         address,
         generation,
         physicalTableName,
         excludeRunId: this.runId,
      });
      return found?.entry ?? undefined;
   }

   /**
    * Drop the scratch copies earlier runs left at `physicalTableName` and
    * recorded as owed (a parked table whose put-back failed): each named
    * for its own run ({@link scratchNameOf}), finished now, so no one else
    * writes it. Each settled is struck from its target's `owes`. Never
    * throws.
    */
   async settleOwedScratches(
      physicalTableName: string,
      drop: (name: string) => Promise<unknown>,
   ): Promise<void> {
      try {
         const owing =
            (await this.store.listOwingMaterializationTargets?.({
               environmentId: this.environmentId,
               physicalTableName,
            })) ?? [];
         for (const t of owing) {
            if (t.materializationId === this.runId) continue;
            // A settle still recorded as under way: its run's own repair
            // finishes it (target_repair.ts).
            if (t.phase === "parked") continue;
            const scratch = scratchNameOf(
               physicalTableName,
               t.materializationId,
            );
            if (!t.owes?.includes(scratch)) continue;
            await drop(scratch);
            await this.store.writeMaterializationTarget({
               materializationId: t.materializationId,
               environmentId: t.environmentId,
               sourceEntityId: t.sourceEntityId,
               physicalTableName: t.physicalTableName,
               phase: t.phase,
               owes: t.owes.filter((name) => name !== scratch),
            });
         }
      } catch (err) {
         logger.warn("Could not settle the scratch copies earlier runs owe", {
            physicalTableName,
            code: errorCodeOf(err),
         });
      }
   }

   /**
    * The runs of earlier targets at `physicalTableName` that owe a backup of
    * their own run there ({@link runBackupNameOf}): swaps cut short, at any
    * generation, that a re-send settles. Empty when it cannot be read.
    */
   async owedBackupRuns(physicalTableName: string): Promise<string[]> {
      try {
         const owing =
            (await this.store.listOwingMaterializationTargets?.({
               environmentId: this.environmentId,
               physicalTableName,
            })) ?? [];
         return owing
            .filter(
               (t) =>
                  t.materializationId !== this.runId &&
                  t.owes?.includes(
                     runBackupNameOf(physicalTableName, t.materializationId),
                  ),
            )
            .map((t) => t.materializationId);
      } catch (err) {
         logger.warn("Could not read the backups earlier runs owe", {
            physicalTableName,
            code: errorCodeOf(err),
         });
         return [];
      }
   }

   /**
    * Strike `names`, settled now, from what earlier targets at
    * `physicalTableName` owe. Best-effort.
    */
   async strikeOwed(
      physicalTableName: string,
      names: readonly string[],
   ): Promise<void> {
      if (names.length === 0) return;
      try {
         const owing =
            (await this.store.listOwingMaterializationTargets?.({
               environmentId: this.environmentId,
               physicalTableName,
            })) ?? [];
         for (const t of owing) {
            // A settle still recorded as under way keeps both names: its
            // run's own repair reads them (target_repair.ts).
            if (t.phase === "parked") continue;
            const left = (t.owes ?? []).filter((n) => !names.includes(n));
            if (left.length === (t.owes ?? []).length) continue;
            await this.store.writeMaterializationTarget({
               materializationId: t.materializationId,
               environmentId: t.environmentId,
               sourceEntityId: t.sourceEntityId,
               physicalTableName: t.physicalTableName,
               phase: t.phase,
               owes: left,
            });
         }
      } catch (err) {
         logger.warn("Could not strike what earlier runs owe", {
            physicalTableName,
            code: errorCodeOf(err),
         });
      }
   }

   /** The identity every write of `target` names. */
   private rowOf(t: PlannedTarget): Omit<MaterializationTargetWrite, "phase"> {
      return {
         materializationId: this.runId,
         environmentId: this.environmentId,
         sourceEntityId: t.sourceEntityId,
         physicalTableName: t.physicalTableName,
         kind: t.kind,
         address: t.address,
         ...(t.generation !== undefined ? { generation: t.generation } : {}),
         statementHandles: {
            connectionName: t.connectionName,
            // The tag every build statement of the run carries (its BigQuery
            // label, Snowflake QUERY_TAG, Postgres application_name), which
            // finds a statement a dead process left running.
            publisherRun: this.runId,
            ...(t.storageDestinationName !== undefined
               ? { storageDestinationName: t.storageDestinationName }
               : {}),
         } satisfies StatementHandles,
      };
   }
}
