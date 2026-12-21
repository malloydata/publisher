// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Settling a two-rename swap that was cut short at a table (a crash between
 * moving the served table aside and dropping its backup), by the one actor
 * that may change the table (docs/local-state.md, "One actor per table"):
 * the host's re-send of a host-instructed build (already_built.ts), or an
 * interrupted standalone run's own repair (target_repair.ts). A runner's
 * repair of a host-instructed run never calls this: it only records what it
 * finds.
 *
 * A swap moves the served table aside to its run's own backup name
 * ({@link runBackupNameOf}), so the backup a cut left is found through the
 * run that cut it: the one the table at the name was stamped by (the
 * staging table renamed in carries its run), or, when the name is empty,
 * the one the generation's staging table was stamped by. The name every
 * swap shared before ({@link backupNameOf}) is probed too.
 *
 * Only a table whose stamp names the cut build (its address, generation
 * and run) is ever moved; anything else at the name is left, and the
 * settle refused. The name is never left empty by this: an empty name with
 * a backup is filled from it first.
 *
 * Putting a backup back over the cut build takes two renames of its own
 * (park the cut build, rename the backup in), so the settle records that
 * intent on the settling run's target before the first ({@link
 * SettleIntent}), and a boot after a crash between them finishes it
 * ({@link finishParkedSettle}).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { isTableNotFound } from "../../../relation_errors";
import { TablePath } from "../../core/quoting";
import {
   backupNameOf,
   runBackupNameOf,
   scratchNameOf,
   stagingNameOf,
} from "./build_table_names";
import { stampNames } from "./table_mark_sql";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";

/** A build a committed manifest may name: its table, at its address and generation. */
export interface CommittedBuildQuery {
   physicalTableName: string;
   address: string;
   generation: number;
   /**
    * The run that wrote the table at the name, when it is the cut build: a
    * same-generation rebuild has the same table, address and generation as
    * the build a manifest committed, so only the run tells them apart.
    */
   run?: string;
}

/** Whether a committed manifest names a build; `unknown` when that cannot be read. */
export type CommittedBuild = (
   build: CommittedBuildQuery,
) => Promise<boolean | "unknown">;

/**
 * Where a settle records, before it parks the table at a name, that it
 * moves it to `parked` and renames `backup` back in (the settling run's
 * target, phase `parked`, both owed); then, once both renames are done or
 * undone, clears it with what is still owed. A `record` that throws stops
 * the settle before anything moves. Never cleared when neither rename can
 * be put right: the record is what a later boot finishes it from.
 */
export interface SettleIntent {
   record(intent: { parked: string; backup: string }): Promise<void>;
   /** Clear the record: the target back to the phase it had, owing `owes`. */
   clear(owes: string[]): Promise<void>;
}

/** What settling a cut-short swap decided. */
export interface CutSwapSettled {
   /** A cut was found (settled or not): a re-send never adopts the table. */
   found: boolean;
   /** Why it is not settled: the caller must not build, and retries later. */
   refuse?: string;
   /** Tables left in the warehouse for a later settle, reported on the target. */
   owes: string[];
   /** Backups this settle put back or dropped: struck from what earlier targets owe. */
   settled?: string[];
}

/**
 * Settle every swap cut short at `physicalTableName`, for a build of
 * `generation` at `address`. A cut's backup is found through the run that
 * cut it: `cutRun`; the run the table at the name is stamped by; when the
 * name is empty, the run the staging table of `generation`, or of the
 * generation before, is stamped by; and `priorRuns`, the runs whose targets
 * owe a backup here (a cut at an older generation). Then:
 *
 * - the name is empty: a backup is renamed back under it, so it is never
 *   left empty;
 * - the table at the name is a committed build of this source (the cut
 *   build, or one built since): a backup beside it, an older copy, is
 *   dropped;
 * - it is the cut build, and no committed manifest names it: it is parked
 *   under the settling run's scratch name ({@link scratchNameOf}), the
 *   backup renamed back, and the parked copy dropped; a restore that fails
 *   puts the parked copy back;
 * - whether it is committed cannot be read, or the table at the name is
 *   neither a committed build of this source nor the cut build: refused,
 *   the backup owed.
 *
 * Only the shared pre-run backup name found beside a served table is owed
 * without refusing: no swap writes that name any more. Never throws.
 */
export async function settleCutSwap(args: {
   connection: MalloyConnection;
   runOptions?: Record<string, unknown>;
   physicalTableName: string;
   sourceEntityId: string;
   address: string;
   generation: number;
   /** The run whose swap was cut, when the caller knows it (its own repair). */
   cutRun?: string;
   /** Runs whose targets owe a backup at this table: cuts at older generations. */
   priorRuns?: readonly string[];
   /** The run settling: what it parks goes under its own scratch name. */
   settlingRun: string | undefined;
   committed?: CommittedBuild;
   /** Where the park is recorded before it happens; absent: not recorded. */
   intent?: SettleIntent;
}): Promise<CutSwapSettled> {
   const { connection, physicalTableName: physical, address } = args;
   const ops = opsOf(connection, args.runOptions ?? {}, physical);
   const { exec, exists, stampOf, quoted, renameTo, refuse } = ops;

   let served: boolean;
   let servedStamp: Stamp | undefined;
   /** Each backup found, with the run whose swap moved it aside. */
   const backups: { name: string; run: string }[] = [];
   let shared: string | undefined;
   try {
      served = await exists(physical);
      servedStamp = served ? await stampOf(physical) : undefined;
      const runs = new Set<string>();
      if (args.cutRun !== undefined) runs.add(args.cutRun);
      if (typeof servedStamp === "object" && servedStamp.run !== undefined) {
         runs.add(servedStamp.run);
      }
      if (!served) {
         // A swap cut between its renames left its staging table.
         for (const g of [args.generation, args.generation - 1]) {
            if (g < 1) continue;
            const staging = stagingNameOf(physical, address, g);
            if (!(await exists(staging))) continue;
            const stamp = await stampOf(staging);
            if (typeof stamp === "object" && stamp.run !== undefined) {
               runs.add(stamp.run);
            }
         }
      }
      for (const run of args.priorRuns ?? []) runs.add(run);
      for (const run of runs) {
         const name = runBackupNameOf(physical, run);
         if (await exists(name)) backups.push({ name, run });
      }
      const legacy = backupNameOf(physical, args.sourceEntityId);
      if (await exists(legacy)) shared = legacy;
   } catch (err) {
      return refuse(
         `whether a backup is beside it could not be read (${errorCodeOf(err)})`,
         [],
      );
   }
   if (backups.length === 0 && shared === undefined) {
      return { found: false, owes: [] };
   }
   const settled: string[] = [];
   let owesBeside = shared !== undefined ? [shared] : [];

   if (!served) {
      // Never left empty: a backup goes back under the name.
      const backup = backups.shift()?.name ?? shared!;
      if (backup === shared) owesBeside = [];
      try {
         await exec(
            `ALTER TABLE ${quoted(backup)} RENAME TO ${renameTo(physical)}`,
         );
      } catch {
         return refuse(
            "its backup could not be put back under its empty name",
            [backup, ...backups.map((b) => b.name), ...owesBeside],
         );
      }
      settled.push(backup);
      logger.info(
         "Put back under its empty name the table a cut-short swap had moved aside",
         { physicalTableName: physical },
      );
      if (backups.length === 0) {
         return { found: true, owes: owesBeside, settled };
      }
      servedStamp = await stampOf(physical).catch(() => "unread" as const);
   } else if (backups.length === 0) {
      // A served table beside only the shared pre-run backup name: no swap
      // writes that name any more, so it is a leftover, reported and left.
      return { found: false, owes: owesBeside };
   }

   // Each backup beside the table at the name, in turn.
   for (const [i, backup] of backups.entries()) {
      const after = backups.slice(i + 1).map((b) => b.name);
      const one = await settleBesideServed(args, ops, servedStamp, backup);
      if (one.refuse !== undefined) {
         return {
            ...one,
            owes: [...one.owes, ...after, ...owesBeside],
            settled,
         };
      }
      // A backup kept, owed, is not settled: the target owing it keeps it.
      if (!one.owes.includes(backup.name)) settled.push(backup.name);
      if (one.owes.length > 0) owesBeside = [...one.owes, ...owesBeside];
      servedStamp = await stampOf(physical).catch(() => "unread" as const);
   }
   return { found: true, owes: owesBeside, settled };
}

/** A table's build stamp, as {@link readBuildStamp} reads it. */
type Stamp = Awaited<ReturnType<typeof readBuildStamp>>;

/** The warehouse statements a settle runs at `physical`'s names. */
function opsOf(
   connection: MalloyConnection,
   runOptions: Record<string, unknown>,
   physical: string,
) {
   const dialect = connection.dialectName;
   const quoted = (name: string) => TablePath.renderManifest(name, dialect);
   const renameTo = (name: string) =>
      TablePath.renderRenameTarget(name, dialect);
   // DDL, which reads no rows (a rowLimit would wrap it in a SELECT on
   // Trino and Presto).
   // eslint-disable-next-line no-restricted-syntax
   const exec = (sql: string) => connection.runSQL(sql, runOptions);
   const exists = async (name: string) => {
      try {
         await connection.runSQL(`SELECT 1 FROM ${quoted(name)} WHERE 1 = 0`, {
            ...runOptions,
            rowLimit: 1,
         });
         return true;
      } catch (err) {
         if (isTableNotFound(err)) return false;
         throw err;
      }
   };
   const stampOf = (name: string) =>
      readBuildStamp(databaseTableSite(connection, runOptions), name);
   const refuse = (why: string, owes: string[]): CutSwapSettled => {
      logger.warn("A swap cut short at a table is not settled", {
         physicalTableName: physical,
         why,
      });
      return { found: true, refuse: why, owes };
   };

   return { exec, exists, stampOf, quoted, renameTo, refuse };
}

/**
 * A served table beside `backup`, which `backup.run`'s swap moved aside:
 * the backup is dropped when the table there is a committed build of this
 * source; put back when the table there is that run's own cut build and no
 * committed manifest names it; else refused ({@link settleCutSwap}).
 */
async function settleBesideServed(
   args: Parameters<typeof settleCutSwap>[0],
   ops: ReturnType<typeof opsOf>,
   servedStamp: Stamp | undefined,
   backup: { name: string; run: string },
): Promise<CutSwapSettled> {
   const { physicalTableName: physical, address } = args;
   const { exec, exists, quoted, renameTo, refuse } = ops;
   const perRun = backup.name;
   const owesBeside: string[] = [];
   if (servedStamp === "unread") {
      return refuse("the stamp of the table at its name could not be read", [
         perRun,
      ]);
   }
   if (
      typeof servedStamp !== "object" ||
      !stampNames(servedStamp, address, servedStamp.generation)
   ) {
      return refuse("the table at its name is not a build of this source", [
         perRun,
      ]);
   }
   const cutBuild = servedStamp.run === backup.run;
   let committed: boolean | "unknown" = "unknown";
   try {
      if (args.committed) {
         committed = await args.committed({
            physicalTableName: physical,
            address,
            generation: servedStamp.generation,
            ...(cutBuild ? { run: backup.run } : {}),
         });
      }
   } catch {
      committed = "unknown";
   }
   if (committed === "unknown") {
      return refuse(
         "whether the table at its name is a committed build could not be read",
         [perRun, ...owesBeside],
      );
   }
   if (committed) {
      try {
         await exec(`DROP TABLE IF EXISTS ${quoted(perRun)}`);
      } catch {
         return refuse(
            "the older copy beside its committed build could not be dropped",
            [perRun, ...owesBeside],
         );
      }
      logger.info(
         "Dropped a cut-short swap's backup beside a committed build",
         { physicalTableName: physical },
      );
      return { found: true, owes: owesBeside };
   }
   if (!cutBuild) {
      return refuse(
         "the table at its name is neither a committed build nor the cut build",
         [perRun],
      );
   }
   if (args.settlingRun === undefined) {
      return refuse("no run is settling it to park its table under", [
         perRun,
         ...owesBeside,
      ]);
   }
   const parked = scratchNameOf(physical, args.settlingRun);
   // Recorded before the first rename: a crash between the two leaves the
   // name empty, and the record is what the next boot finishes it from.
   try {
      await args.intent?.record({ parked, backup: perRun });
   } catch (err) {
      logger.debug("A cut's settle could not be recorded before its swap", {
         physicalTableName: physical,
         code: errorCodeOf(err),
      });
      return refuse(
         "its settle could not be recorded before the table at its name was moved aside",
         [perRun, ...owesBeside],
      );
   }
   /** Clear the record, best-effort: a boot finishing it finds it settled. */
   const cleared = async (result: CutSwapSettled): Promise<CutSwapSettled> => {
      await args.intent?.clear(result.owes).catch(() => undefined);
      return result;
   };
   try {
      await exec(
         `ALTER TABLE ${quoted(physical)} RENAME TO ${renameTo(parked)}`,
      );
   } catch {
      const why = "the table at its name could not be moved aside";
      // A rename that errored may still have committed (a warehouse DDL
      // timed out): cleared only when the name still holds its table.
      if (await exists(physical).catch(() => false)) {
         return cleared(refuse(why, [perRun, ...owesBeside]));
      }
      return refuse(why, [parked, perRun, ...owesBeside]);
   }
   try {
      await exec(
         `ALTER TABLE ${quoted(perRun)} RENAME TO ${renameTo(physical)}`,
      );
   } catch {
      try {
         await exec(
            `ALTER TABLE ${quoted(parked)} RENAME TO ${renameTo(physical)}`,
         );
      } catch {
         logger.error(
            "A cut-short swap's settle could neither put back the backup nor the table it parked; the name is empty",
            { physicalTableName: physical, parked, backup: perRun },
         );
         // Not cleared: a later load finishes it while the record stands.
         return refuse(
            "neither its backup nor its parked table could be put back",
            [parked, perRun, ...owesBeside],
         );
      }
      return cleared(
         refuse("its backup could not be put back", [perRun, ...owesBeside]),
      );
   }
   logger.info(
      "Put back the table a cut-short swap had moved aside; the cut build, which no committed manifest names, is dropped",
      { physicalTableName: physical },
   );
   try {
      await exec(`DROP TABLE IF EXISTS ${quoted(parked)}`);
   } catch {
      return cleared({ found: true, owes: [parked, ...owesBeside] });
   }
   return cleared({ found: true, owes: owesBeside });
}

/** What finishing a recorded settle did ({@link finishParkedSettle}). */
export interface ParkedSettleFinished {
   /** Nothing of the settle is left to do: its record may be cleared. */
   done: boolean;
   /** A table was put back under the name. */
   restored: boolean;
   /** Tables left in the warehouse, owed on the target. */
   owes: string[];
}

/**
 * Finish a settle a crash cut short between its two renames, from its
 * record ({@link SettleIntent}): the table at `physicalTableName` was to be
 * parked under `parked` and `backup` renamed back under the name. Whatever
 * of it was done is read from what exists, so it is idempotent:
 *
 * - the name is empty and the backup is there: the backup is renamed back
 *   (the settle finished), then the parked table dropped;
 * - the name is empty, the backup gone and the parked table there: not
 *   done, both owed: whoever took the backup may be between its own two
 *   renames, so the uncommitted parked build is not put in over it. The
 *   next build of the table fills the name (a host's re-send, or the next
 *   standalone run), and the next load then drops the parked copy (the
 *   case below); with no backup recorded, the parked table goes back;
 * - the name holds a table and the parked table is there with no backup:
 *   the backup was put back, and the parked table is dropped;
 * - the name holds a table and the backup is still beside it: the park
 *   never happened (nothing to finish; the cut is still for a settle to
 *   decide), or something else has filled the name since (both left, owed);
 * - the name is empty with neither: nothing can fill it, which is logged.
 *
 * Never throws.
 */
export async function finishParkedSettle(args: {
   connection: MalloyConnection;
   runOptions?: Record<string, unknown>;
   physicalTableName: string;
   parked: string;
   /** The backup the settle was putting back; absent when not recorded. */
   backup: string | undefined;
}): Promise<ParkedSettleFinished> {
   const { connection, physicalTableName: physical, parked, backup } = args;
   const { exec, exists, quoted, renameTo } = opsOf(
      connection,
      args.runOptions ?? {},
      physical,
   );
   const recorded = [parked, ...(backup !== undefined ? [backup] : [])];
   let served: boolean;
   let hasBackup: boolean;
   let hasParked: boolean;
   try {
      served = await exists(physical);
      hasBackup = backup !== undefined && (await exists(backup));
      hasParked = await exists(parked);
   } catch (err) {
      logger.warn("Could not read what a cut-short settle left", {
         physicalTableName: physical,
         code: errorCodeOf(err),
      });
      return { done: false, restored: false, owes: recorded };
   }
   let restored = false;
   if (!served && !hasBackup && hasParked) {
      // The backup was taken by another actor, which may be between its
      // own two renames (a runner's swap): putting the uncommitted parked
      // build in now could serve it over that swap. Left for a later load.
      // A record that names no backup is read the same way: a settle
      // always records both, so the parked build is never put back on a
      // degraded record.
      logger.warn(
         "A cut-short settle's backup is gone and its table's name is empty; left for a later load",
         { physicalTableName: physical, parked, backup },
      );
      return { done: false, restored: false, owes: recorded };
   }
   if (!served) {
      const from = hasBackup ? backup! : hasParked ? parked : undefined;
      if (from === undefined) {
         logger.error(
            "A cut-short settle left its table's name empty, and neither its backup nor the table it parked is left to put back",
            { physicalTableName: physical, parked, backup },
         );
         return { done: true, restored: false, owes: [] };
      }
      try {
         await exec(
            `ALTER TABLE ${quoted(from)} RENAME TO ${renameTo(physical)}`,
         );
      } catch (err) {
         logger.warn("Could not finish a cut-short settle", {
            physicalTableName: physical,
            code: errorCodeOf(err),
         });
         return { done: false, restored: false, owes: recorded };
      }
      restored = true;
      logger.info(
         from === backup
            ? "Finished a settle a crash cut short: put back the table a cut-short swap had moved aside"
            : "Undid a settle a crash cut short: put back the table it had parked",
         { physicalTableName: physical },
      );
      if (from === parked) return { done: true, restored, owes: [] };
      hasBackup = false;
   }
   if (!hasParked) {
      return { done: true, restored, owes: hasBackup ? [backup!] : [] };
   }
   if (hasBackup) {
      // The name was filled by something else while the backup stood
      // beside it: not this settle's to decide.
      return { done: true, restored, owes: recorded };
   }
   try {
      await exec(`DROP TABLE IF EXISTS ${quoted(parked)}`);
   } catch {
      return { done: true, restored, owes: [parked] };
   }
   return { done: true, restored, owes: [] };
}
