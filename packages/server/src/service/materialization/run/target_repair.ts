// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run interrupted part way left in its warehouse, repaired from its
 * record of each target (target_checkpoints.ts) the first time its package
 * loads or runs after the run was swept (Reclaimer.reclaimSweptRunTables),
 * before anything of the run is reclaimed. One actor changes a table
 * (docs/local-state.md, "One actor per table"):
 *
 * - **A host-instructed run**: its tables are its host's, and the host's
 *   re-send settles them (already_built.ts). The repair changes no table:
 *   it cancels the run's own statements still running (orphan_statements.ts)
 *   and records on each target what it found left (`owes`: its staging
 *   table, its backup, a shared pre-run backup).
 * - **A standalone run** (one replica, so no other runner writes its
 *   tables): a swap cut short is settled (cut_swap.ts), never rolled
 *   forward unless a committed manifest names the run's build; a statement
 *   still running is cancelled, and its staging table dropped only once the
 *   cancel is confirmed and its stamp names this run.
 *
 * A target recorded `parked` is a settle of a cut-short swap (cut_swap.ts)
 * that a crash stopped between its two renames, which may have left the
 * name empty. Either kind of run finishes it first (finishParkedSettle): the
 * settle was decided, by the one actor that may change the table, before
 * its first rename, and this only completes or undoes it.
 *
 * Each target so repaired is recorded `failed`. An extract's target needs no
 * repair: its generation's write is one transaction in its destination.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { isTableNotFound } from "../../../relation_errors";
import type {
   Materialization,
   MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import { TablePath } from "../../core/quoting";
import type { RunStore } from "../host";
import {
   backupNameOf,
   runBackupNameOf,
   scratchNameOf,
} from "./build_table_names";
import {
   finishParkedSettle,
   settleCutSwap,
   type CommittedBuild,
} from "./cut_swap";
import { cancelOrphanedStatements } from "./orphan_statements";
import { stampNames } from "./table_mark_sql";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";

/** Set on a swept run once every target it recorded is repaired. */
export const TARGETS_REPAIRED_KEY = "targetsRepaired";

/** Whether swept run `m` may still owe a repair of its targets. */
export function owesTargetRepair(m: Materialization): boolean {
   return m.metadata?.[TARGETS_REPAIRED_KEY] !== true;
}

/** The phases in which a target may have left something in its warehouse. */
const OPEN_PHASES: ReadonlySet<string> = new Set([
   "building",
   "built",
   "swapping",
   "parked",
]);

/** Whether `target` may have left something in its warehouse. */
export function isOpenTarget(
   target: Pick<MaterializationTarget, "phase">,
): boolean {
   return OPEN_PHASES.has(target.phase);
}

/**
 * Repair every target swept run `run` left open: `none` when it left none
 * open, `settled` when each it left is repaired, `owed` when one is not (its
 * connection is unreachable, a cancel is unconfirmed, a statement failed).
 * Never throws.
 */
export async function repairInterruptedRun(args: {
   run: Materialization;
   store: Pick<
      RunStore,
      "listMaterializationTargets" | "writeMaterializationTarget"
   >;
   connectionFor: (name: string) => Promise<MalloyConnection | undefined>;
   /**
    * Whether a committed manifest names `target`'s own build (its address
    * and generation, at its table): one a host committed after a re-send
    * adopted the table this run swapped in. `unknown` when that cannot be
    * read. Absent: unknown.
    */
   committed?: CommittedBuild;
   /** Tables a run of the package is writing now: never touched. */
   inFlight?: ReadonlySet<string>;
   sleep?: (ms: number) => Promise<void>;
   /**
    * Run a standalone repair's statements on the session that writes
    * `connectionName`'s tables: for a managed DuckLake connection, whose
    * serve attach is read-only, its read-write session
    * (onWritableConnection). Absent: the connection itself.
    */
   /**
    * Called when a settle put a table back under its served name (or
    * dropped a backup beside a committed build): what the package bound at
    * its load may be stale, whatever the run's overall result.
    */
   onSettledName?: () => void;
   onWritable?: <T>(
      table: { connectionName: string; physicalTableName: string },
      connection: MalloyConnection,
      fn: (connection: MalloyConnection) => Promise<T>,
   ) => Promise<T>;
}): Promise<"none" | "settled" | "owed"> {
   const { run, store } = args;
   let targets: MaterializationTarget[];
   try {
      targets = await store.listMaterializationTargets(run.id);
   } catch (err) {
      logger.warn("Could not read an interrupted run's targets to repair", {
         runId: run.id,
         code: errorCodeOf(err),
      });
      return "owed";
   }
   const open = targets.filter((t) => OPEN_PHASES.has(t.phase));
   if (open.length === 0) return "none";
   let settled = true;
   for (const target of open) {
      const key = {
         materializationId: target.materializationId,
         environmentId: target.environmentId,
         sourceEntityId: target.sourceEntityId,
         physicalTableName: target.physicalTableName,
      };
      // What this attempt leaves owed in the warehouse, reported on the
      // target (`owes`) while the repair is owed.
      const owes: string[] = [];
      // The phase the repair leaves it in: a parked settle it finished is a
      // swap again, never written back as parked.
      const ended = { phase: target.phase };
      try {
         const done =
            target.kind === "extract" ||
            (await repairStoredTarget(target, run, args, owes, ended));
         if (done) {
            await store.writeMaterializationTarget({
               ...key,
               phase: "failed",
               owes,
            });
            continue;
         }
         settled = false;
      } catch (err) {
         settled = false;
         logger.warn("Could not repair what an interrupted run left", {
            runId: run.id,
            sourceEntityId: target.sourceEntityId,
            physicalTableName: target.physicalTableName,
            code: errorCodeOf(err),
         });
      }
      if (owes.length > 0) {
         await store
            .writeMaterializationTarget({ ...key, phase: ended.phase, owes })
            .catch(() => undefined);
      }
   }
   return settled ? "settled" : "owed";
}

/** One stored target's repair: true once nothing of it is left to do. */
async function repairStoredTarget(
   target: MaterializationTarget,
   run: Materialization,
   args: Parameters<typeof repairInterruptedRun>[0],
   owes: string[],
   ended: { phase: MaterializationTarget["phase"] },
): Promise<boolean> {
   const handles = target.statementHandles;
   if (!handles) return false;
   // A live build writes the name: its swap, not this, settles it.
   if (args.inFlight?.has(target.physicalTableName)) return false;
   const connection = await args.connectionFor(handles.connectionName);
   if (!connection) return false;
   // Writes run on the session that writes the connection's tables.
   const onWritable =
      args.onWritable ??
      (<T>(
         _table: { connectionName: string; physicalTableName: string },
         c: MalloyConnection,
         fn: (c: MalloyConnection) => Promise<T>,
      ) => fn(c));
   const table = {
      connectionName: handles.connectionName,
      physicalTableName: target.physicalTableName,
   };
   let phase = target.phase;
   // A settle stopped between its two renames: finished (or undone) first,
   // whoever's run it was, so the name is not left empty.
   if (phase === "parked") {
      const parked = scratchNameOf(target.physicalTableName, run.id);
      const finished = await onWritable(table, connection, (connection) =>
         finishParkedSettle({
            connection,
            physicalTableName: target.physicalTableName,
            parked,
            backup: (target.owes ?? []).find((name) => name !== parked),
         }),
      );
      if (finished.restored) args.onSettledName?.();
      owes.push(...finished.owes);
      if (!finished.done) return false;
      // What is left is read again as the swap it settled.
      phase = "swapping";
      ended.phase = phase;
   }
   // Its own statements only (its run tag, its backend): no table changes.
   if (phase === "building") {
      const stopped = await cancelOrphanedStatements(
         connection,
         run,
         handles,
         args.sleep,
      );
      if (!stopped) return false;
   }
   if (run.mode === "orchestrated") {
      for (const name of await leftBehind(connection, target)) {
         if (!owes.includes(name)) owes.push(name);
      }
      if (owes.length > 0) {
         logger.info(
            "Recorded what an interrupted host-instructed run left; its host's re-send settles it",
            {
               runId: run.id,
               physicalTableName: target.physicalTableName,
               owes,
            },
         );
      }
      return true;
   }
   // Standalone: the repair writes, so on the session that writes the
   // connection's tables.
   const key = {
      materializationId: target.materializationId,
      environmentId: target.environmentId,
      sourceEntityId: target.sourceEntityId,
      physicalTableName: target.physicalTableName,
   };
   return onWritable(table, connection, async (connection) => {
      const dialect = connection.dialectName;
      const exec = async (sql: string) => {
         await connection.runSQL(sql);
      };
      // A swap cut short. Where the swap is one transaction there is no
      // backup to find, and the probes find none (a repair is rare: they are
      // not gated as a re-send's are).
      if (phase === "swapping" && target.generation !== null) {
         const settled = await settleCutSwap({
            connection,
            physicalTableName: target.physicalTableName,
            sourceEntityId: target.sourceEntityId,
            address: target.address,
            generation: target.generation,
            cutRun: run.id,
            settlingRun: run.id,
            ...(args.committed ? { committed: args.committed } : {}),
            // Its park recorded on this target first (cut_swap.ts).
            intent: {
               record: ({ parked, backup }) =>
                  args.store.writeMaterializationTarget({
                     ...key,
                     phase: "parked",
                     owes: [parked, backup],
                  }),
               clear: (owed) =>
                  args.store.writeMaterializationTarget({
                     ...key,
                     phase: "swapping",
                     owes: owed,
                  }),
            },
         });
         // What the settle owes now, and this run's scratch copy until
         // the drop below succeeds.
         const scratch = scratchNameOf(target.physicalTableName, run.id);
         const keepScratch = owes.includes(scratch);
         owes.splice(0, owes.length, ...settled.owes);
         if (keepScratch && !owes.includes(scratch)) owes.push(scratch);
         if ((settled.settled?.length ?? 0) > 0) args.onSettledName?.();
         if (settled.refuse !== undefined) return false;
      }
      // A scratch name only this run uses: a copy a settle of an earlier
      // attempt parked there and could not drop is this run's alone.
      await exec(
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(scratchNameOf(target.physicalTableName, run.id), dialect)}`,
      );
      const scratchAt = owes.indexOf(
         scratchNameOf(target.physicalTableName, run.id),
      );
      if (scratchAt >= 0) owes.splice(scratchAt, 1);
      const staging = await stagingOwner(connection, target);
      if (staging === "other") {
         owes.push(target.stagingTableName!);
         logger.info(
            "Left a staging table no stamp proves is the interrupted run's; its repair stays owed",
            {
               runId: run.id,
               stagingTableName: target.stagingTableName,
            },
         );
         return false;
      }
      if (staging === "own") {
         await exec(
            `DROP TABLE IF EXISTS ${TablePath.renderManifest(target.stagingTableName!, dialect)}`,
         );
      }
      return true;
   });
}

/**
 * The tables an interrupted run left at `target`'s names: its staging
 * table, its own backup, and one under the backup name every swap shared
 * before backups were named for their run. Read, never changed.
 */
async function leftBehind(
   connection: MalloyConnection,
   target: MaterializationTarget,
): Promise<string[]> {
   const names = [
      ...(target.stagingTableName !== null ? [target.stagingTableName] : []),
      runBackupNameOf(target.physicalTableName, target.materializationId),
      backupNameOf(target.physicalTableName, target.sourceEntityId),
   ];
   const left: string[] = [];
   for (const name of names) {
      try {
         await connection.runSQL(
            `SELECT 1 FROM ${TablePath.renderManifest(name, connection.dialectName)} WHERE 1 = 0`,
         );
         left.push(name);
      } catch (err) {
         if (!isTableNotFound(err)) throw err;
      }
   }
   return left;
}

/**
 * Whose the staging table at `target`'s staging name is: `absent` (none
 * there), `own` (its stamp names this target's build and its run), or
 * `other`: a build of another run, or one whose stamp does not say, which
 * another runner building the same generation under the same name may be
 * writing now.
 */
async function stagingOwner(
   connection: MalloyConnection,
   target: MaterializationTarget,
): Promise<"absent" | "own" | "other"> {
   const name = target.stagingTableName;
   if (name === null) return "absent";
   try {
      await connection.runSQL(
         `SELECT 1 FROM ${TablePath.renderManifest(name, connection.dialectName)} WHERE 1 = 0`,
      );
   } catch (err) {
      if (isTableNotFound(err)) return "absent";
      throw err;
   }
   const stamp = await readBuildStamp(databaseTableSite(connection), name);
   return typeof stamp === "object" &&
      target.generation !== null &&
      stampNames(stamp, target.address, target.generation) &&
      stamp.run === target.materializationId
      ? "own"
      : "other";
}
