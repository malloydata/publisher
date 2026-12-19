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
      phase: Exclude<MaterializationTargetPhase, "planned" | "failed">,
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
