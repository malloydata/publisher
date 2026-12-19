// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run interrupted part way left in its warehouse, repaired from its
 * record of each target (target_checkpoints.ts) the first time its package
 * loads or runs after the run was swept (Reclaimer.reclaimSweptRunTables),
 * before anything of the run is reclaimed:
 *
 * - **A swap cut short** (`swapping`) where the swap is two renames (every
 *   dialect but Postgres and DuckDB, whose swap is one transaction and
 *   leaves no backup to find): the previous table is put back under
 *   its name from its backup (`<name>_o…`), and a table this run renamed in
 *   is dropped first. Never rolled forward on its own: the run's table would
 *   serve rows no committed manifest describes, and the next build redoes
 *   the swap. Only when a committed manifest names the run's very build (a
 *   host re-sent it, and another runner adopted the table) is that table
 *   kept and the backup dropped instead.
 * - **A statement still running** (`building`): cancelled
 *   (orphan_statements.ts), and its staging table dropped only once the
 *   cancel is confirmed. Otherwise the staging name stays owed, and the next
 *   load or run tries again.
 * - **A staging table** of a target that was `building`, `built` or
 *   `swapping`: dropped.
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
import { TablePath } from "../../quoting";
import type { RunStore } from "../host";
import { backupNameOf, scratchNameOf } from "./build_table_names";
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
   committed?: (target: MaterializationTarget) => Promise<boolean | "unknown">;
   /** Tables a run of the package is writing now: never touched. */
   inFlight?: ReadonlySet<string>;
   sleep?: (ms: number) => Promise<void>;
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
      try {
         const done =
            target.kind === "extract" ||
            (await repairStoredTarget(target, run, args));
         if (!done) {
            settled = false;
            continue;
         }
         await store.writeMaterializationTarget({
            materializationId: target.materializationId,
            environmentId: target.environmentId,
            sourceEntityId: target.sourceEntityId,
            physicalTableName: target.physicalTableName,
            phase: "failed",
         });
      } catch (err) {
         settled = false;
         logger.warn("Could not repair what an interrupted run left", {
            runId: run.id,
            sourceEntityId: target.sourceEntityId,
            physicalTableName: target.physicalTableName,
            code: errorCodeOf(err),
         });
      }
   }
   return settled ? "settled" : "owed";
}

/** One stored target's repair: true once nothing of it is left to do. */
async function repairStoredTarget(
   target: MaterializationTarget,
   run: Materialization,
   args: Parameters<typeof repairInterruptedRun>[0],
): Promise<boolean> {
   const handles = target.statementHandles;
   if (!handles) return false;
   // A live build writes the name: its swap, not this, settles it.
   if (args.inFlight?.has(target.physicalTableName)) return false;
   const connection = await args.connectionFor(handles.connectionName);
   if (!connection) return false;
   const dialect = connection.dialectName;
   const exec = async (sql: string) => {
      await connection.runSQL(sql);
   };
   // A swap cut short. Where the swap is one transaction there is no
   // backup to find, and the probe finds none.
   if (
      target.phase === "swapping" &&
      !(await restoreBackup(connection, target, args.committed))
   ) {
      return false;
   }
   if (target.phase === "building") {
      const stopped = await cancelOrphanedStatements(
         connection,
         run.id,
         handles,
         args.sleep,
      );
      if (!stopped) return false;
   }
   // A scratch name only this run uses: a copy a restore of an earlier
   // attempt parked there and could not put back is this run's alone.
   await exec(
      `DROP TABLE IF EXISTS ${TablePath.renderManifest(scratchNameOf(target.physicalTableName, run.id), dialect)}`,
   );
   // Another runner builds the same generation under the same staging name:
   // a staging table is dropped only when its stamp names this run.
   const staging = await stagingOwner(connection, target);
   if (staging === "other") {
      logger.info(
         "Left a staging table an interrupted run may share with another runner's build; its repair stays owed",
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

/**
 * A two-rename swap cut short. Nothing when there is no backup: the swap
 * had not moved anything aside, or this was the name's first build. Else:
 *
 * - the served table was never moved (this run's own staging table is
 *   still there): the backup is an older copy, and is dropped;
 * - the run's table was renamed in, and a committed manifest names that
 *   very build (its stamp names the run's address and generation; a host
 *   committed it after a re-send adopted it): it stays, and the backup is
 *   dropped, so the repair converges on what is committed;
 * - otherwise the previous table, moved aside to its backup name, goes back
 *   under its own. A run's table that holds the name is first parked under
 *   a scratch name only this run uses ({@link scratchNameOf}, never a
 *   staging name another runner builds under, and dropped with it), and
 *   put back if the restore fails, so the name is never left empty.
 *
 * False when it cannot tell which (a committed manifest unread): nothing is
 * touched, and the repair stays owed.
 */
async function restoreBackup(
   connection: MalloyConnection,
   target: MaterializationTarget,
   committed: Parameters<typeof repairInterruptedRun>[0]["committed"],
): Promise<boolean> {
   const dialect = connection.dialectName;
   const physical = target.physicalTableName;
   const backup = backupNameOf(physical, target.sourceEntityId);
   const quoted = (name: string) => TablePath.renderManifest(name, dialect);
   // eslint-disable-next-line no-restricted-syntax
   const exec = (sql: string) => connection.runSQL(sql);
   const exists = async (name: string) => {
      try {
         await exec(`SELECT 1 FROM ${quoted(name)} WHERE 1 = 0`);
         return true;
      } catch (err) {
         if (isTableNotFound(err)) return false;
         throw err;
      }
   };
   if (!(await exists(backup))) return true;
   const served = await exists(physical);
   const staging = (await stagingOwner(connection, target)) === "own";
   if (served && staging) {
      // The served table was never moved: the backup is an older copy.
      await exec(`DROP TABLE IF EXISTS ${quoted(backup)}`);
      return true;
   }
   if (served && (await servesOwnBuild(connection, target))) {
      const decided = committed ? await committed(target) : "unknown";
      if (decided === "unknown") return false;
      if (decided) {
         await exec(`DROP TABLE IF EXISTS ${quoted(backup)}`);
         logger.info(
            "Kept the table an interrupted swap put in place: a committed manifest names its build",
            { runId: target.materializationId, physicalTableName: physical },
         );
         return true;
      }
   }
   const renameTo = (name: string) =>
      TablePath.renderRenameTarget(name, dialect);
   // The run's table, renamed in, is moved back under its staging name
   // first (dropped with it below), never dropped before the previous one
   // is back: a restore that fails puts it back, and the name is never left
   // empty.
   const parked = served
      ? scratchNameOf(physical, target.materializationId)
      : null;
   if (parked !== null) {
      await exec(
         `ALTER TABLE ${quoted(physical)} RENAME TO ${renameTo(parked)}`,
      );
   }
   try {
      await exec(
         `ALTER TABLE ${quoted(backup)} RENAME TO ${renameTo(physical)}`,
      );
   } catch (err) {
      if (parked !== null) {
         await exec(
            `ALTER TABLE ${quoted(parked)} RENAME TO ${renameTo(physical)}`,
         );
      }
      throw err;
   }
   logger.info(
      "Put back the table an interrupted swap had moved aside; it serves as before the run",
      {
         runId: target.materializationId,
         physicalTableName: physical,
         dropped: served,
      },
   );
   return true;
}

/** Whether the table at `target`'s name carries the stamp of `target`'s own build. */
async function servesOwnBuild(
   connection: MalloyConnection,
   target: MaterializationTarget,
): Promise<boolean> {
   if (target.generation === null) return false;
   const stamp = await readBuildStamp(
      databaseTableSite(connection),
      target.physicalTableName,
   );
   return (
      typeof stamp === "object" &&
      stampNames(stamp, target.address, target.generation)
   );
}
