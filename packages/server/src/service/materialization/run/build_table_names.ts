// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The names a build writes besides its table's: the staging name a table is
 * built under and the backup name a served table is moved aside to, both
 * derived from its content address, and the name an auto-run gives a table
 * from its source. Pure.
 */

import { createHash } from "node:crypto";
import type { PersistSource } from "@malloydata/malloy";
import { deriveAnnotationFields } from "./run_plan";

/**
 * Length of the sourceEntityId prefix used when synthesizing staging table
 * names. 12 hex chars is 48 bits of entropy, well inside every dialect's
 * identifier limit (Postgres is the tightest at 63).
 */
export const STAGING_ID_LEN = 12;

/** Staging suffix appended to a table name while it is being built. */
export function stagingSuffix(sourceEntityId: string): string {
   // Drop hyphens so a UUID-shaped id still yields a bare identifier fragment.
   return `_${sourceEntityId.replace(/-/g, "").substring(0, STAGING_ID_LEN)}`;
}

/**
 * Suffix of the name a served table is moved aside to while its rebuilt
 * replacement is renamed into place. The same length as {@link stagingSuffix},
 * so it fits wherever a staging name does, and never equal to it.
 */
export function backupSuffix(sourceEntityId: string): string {
   return `_o${sourceEntityId.replace(/-/g, "").substring(0, STAGING_ID_LEN - 1)}`;
}

/**
 * How many characters of the address a generation's staging suffix keeps:
 * with `_`, `g` and {@link GENERATION_DIGITS} it fills the same
 * {@link STAGING_ID_LEN} + 1 characters as the suffix without a generation,
 * so a name Publisher sized for its staging copy still fits.
 */
const GENERATION_ADDRESS_LEN = 8;

/** Base-36 digits of the generation in a staging suffix. */
const GENERATION_DIGITS = 3;

/**
 * The staging suffix of generation `generation`'s build at `sourceEntityId`:
 * `_<address, 8 chars>g<generation, base 36, 3 digits>`, 13 characters like
 * {@link stagingSuffix}. The generation is taken modulo 36^3, so two
 * consecutive generations always differ, and a name that fits its
 * identifier limit is never cut: an orphan of generation g never collides
 * with the build of g+1.
 */
export function generationStagingSuffix(
   sourceEntityId: string,
   generation: number,
): string {
   const address = sourceEntityId
      .replace(/-/g, "")
      .substring(0, GENERATION_ADDRESS_LEN);
   const digits = (generation % 36 ** GENERATION_DIGITS)
      .toString(36)
      .padStart(GENERATION_DIGITS, "0");
   return `_${address}g${digits}`;
}

/**
 * The name `tableName` is built under before it is swapped into place: its
 * generation's own ({@link generationStagingSuffix}) when the build names
 * one, else the address's alone ({@link stagingSuffix}), as builds before
 * generations named it.
 */
export function stagingNameOf(
   tableName: string,
   sourceEntityId: string,
   generation?: number,
): string {
   return suffixedTableName(
      tableName,
      generation === undefined
         ? stagingSuffix(sourceEntityId)
         : generationStagingSuffix(sourceEntityId, generation),
   );
}

/**
 * Every staging name a crash can have left beside `tableName`: the one a
 * build without a generation writes, and `generation`'s when known.
 */
export function stagingNamesOf(
   tableName: string,
   sourceEntityId: string,
   generation?: number,
): string[] {
   return [
      stagingNameOf(tableName, sourceEntityId),
      ...(generation === undefined
         ? []
         : [stagingNameOf(tableName, sourceEntityId, generation)]),
   ];
}

/**
 * The name a served `tableName` was moved aside to during a swap by a build
 * that names no run, and by every build before backups were named for their
 * run ({@link runBackupNameOf}): one name per address, which two runners'
 * swaps of the same table shared. Still probed and reported where found.
 */
export function backupNameOf(
   tableName: string,
   sourceEntityId: string,
): string {
   return suffixedTableName(tableName, backupSuffix(sourceEntityId));
}

/**
 * The name run `runId`'s swap moves a served `tableName` aside to: `_o` and
 * 11 hex characters of the run's id, 13 characters like a staging name. No
 * two runs' swaps share one, so one run's swap or repair never takes
 * another's backup for its own.
 */
export function runBackupNameOf(tableName: string, runId: string): string {
   return suffixedTableName(tableName, `_o${runDigest(runId)}`);
}

/** The backup name a swap uses: its run's when it names one, else the shared one. */
export function swapBackupNameOf(
   tableName: string,
   sourceEntityId: string,
   runId: string | undefined,
): string {
   return runId === undefined
      ? backupNameOf(tableName, sourceEntityId)
      : runBackupNameOf(tableName, runId);
}

/**
 * The scratch name run `runId` moves a served `tableName` aside to while it
 * puts a backup back (an interrupted run's repair, or a re-send settling a
 * swap another runner cut short): `_r` and 11 hex characters of the run's
 * id, 13 characters like a staging name, and never one: no other runner
 * builds under it, so no other runner's build drops it.
 */
export function scratchNameOf(tableName: string, runId: string): string {
   return suffixedTableName(tableName, `_r${runDigest(runId)}`);
}

/** 11 hex characters of a run's id, for the names only that run writes. */
function runDigest(runId: string): string {
   return createHash("sha256")
      .update(runId)
      .digest("hex")
      .substring(0, STAGING_ID_LEN - 1);
}

/**
 * `tableName` with `suffix` appended to its last part: inside that part's
 * quotes when the path is written as SQL (`"Sales"."orders"`), so the
 * result is still one table path that parses.
 */
function suffixedTableName(tableName: string, suffix: string): string {
   const last = tableName[tableName.length - 1];
   return last === '"' || last === "`"
      ? `${tableName.slice(0, -1)}${suffix}${last}`
      : `${tableName}${suffix}`;
}

/**
 * Physical table name the publisher self-assigns in auto-run mode: the
 * `#@ persist name=<table>` value if present, else the Malloy source name.
 * The author owns quoting the `name=` value for the dialect.
 */
export function selfAssignTableName(persistSource: PersistSource): string {
   return deriveAnnotationFields(persistSource).name || persistSource.name;
}
