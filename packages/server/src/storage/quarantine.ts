// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Moving aside a publisher.db the server cannot use (`store.onUnusable:
 * quarantine`), so a boot starts on an empty store instead of staying up and
 * not ready. For a deployment whose store is a projection an orchestrator
 * re-places (a worker pool); a standalone server keeps the default, `refuse`,
 * because its store is the state of record.
 */

import fs from "fs";
import path from "path";
import { PUBLISHER_DATA_DIR } from "../constants";
import { logger } from "../logger";
import { lazyCounter } from "../telemetry";

/** The folder under the server root that holds the one quarantined store. */
export const QUARANTINE_DIR = ".quarantine";

/** What the store holds, each moved as a whole: the file, its log, its trees. */
const STORE_ENTRIES = [
   "publisher.db",
   "publisher.db.wal",
   PUBLISHER_DATA_DIR,
] as const;

export type UnusableStoreReason =
   | "too_new"
   | "migration_changed"
   | "schema_mismatch"
   | "unreadable";

const REASONS: readonly UnusableStoreReason[] = [
   "too_new",
   "migration_changed",
   "schema_mismatch",
   "unreadable",
];

const REASON_BY_CODE: Record<string, UnusableStoreReason> = {
   PUBLISHER_STORE_TOO_NEW: "too_new",
   PUBLISHER_STORE_MIGRATION_CHANGED: "migration_changed",
   PUBLISHER_STORE_SCHEMA_MISMATCH: "schema_mismatch",
};

/**
 * DuckDB's own reasons for a file it cannot read: a file that is not a
 * database, one cut short, a block whose checksum fails, a log it cannot
 * replay. Matched on DuckDB's text because it carries no code.
 */
const UNREADABLE =
   /not a valid DuckDB database file|Could not read enough bytes|Corrupt database file|Corrupt WAL file|Failure while replaying WAL/;

/** Another process holds the store: never moved from under it. */
const LOCKED = /Could not set lock on file/;

/**
 * Why `error` means the store itself cannot be used, or undefined when it
 * does not. Only the migration runner's refusals and DuckDB's damaged-file
 * errors qualify. A lock, a permission or a full disk would fail a fresh
 * store the same way, so they still refuse.
 */
export function unusableStoreReason(
   error: unknown,
): UnusableStoreReason | undefined {
   if (!(error instanceof Error)) return undefined;
   const code = (error as { code?: unknown }).code;
   if (typeof code === "string" && code in REASON_BY_CODE) {
      return REASON_BY_CODE[code];
   }
   if (LOCKED.test(error.message)) return undefined;
   return UNREADABLE.test(error.message) ? "unreadable" : undefined;
}

/** The folder name for a quarantine made at `now`, safe on every filesystem. */
function stamp(now: Date): string {
   return now.toISOString().replace(/[:.]/g, "-");
}

async function move(from: string, to: string): Promise<void> {
   try {
      await fs.promises.rename(from, to);
   } catch (error) {
      // A root whose publisher_data is its own mount: copy, then remove.
      if ((error as NodeJS.ErrnoException).code !== "EXDEV") throw error;
      await fs.promises.cp(from, to, { recursive: true });
      await fs.promises.rm(from, { recursive: true, force: true });
   }
}

/**
 * Move the store under `root` into `<root>/.quarantine/<time>/`, removing any
 * earlier quarantine first, so the root never holds more than one damaged
 * store beside the live one. Moves only what exists.
 */
export async function quarantineStore(
   root: string,
   now: Date = new Date(),
): Promise<{ dir: string; moved: string[] }> {
   const quarantineRoot = path.join(root, QUARANTINE_DIR);
   await fs.promises.rm(quarantineRoot, { recursive: true, force: true });
   const dir = path.join(quarantineRoot, stamp(now));
   await fs.promises.mkdir(dir, { recursive: true });
   const moved: string[] = [];
   for (const entry of STORE_ENTRIES) {
      const from = path.join(root, entry);
      if (!fs.existsSync(from)) continue;
      await move(from, path.join(dir, entry));
      moved.push(entry);
   }
   return { dir, moved };
}

const quarantinesCounter = lazyCounter(
   "publisher_store_quarantines_total",
   "Boots that moved publisher.db aside and started on an empty store (store.onUnusable=quarantine), by reason: too_new, migration_changed, schema_mismatch, unreadable.",
);

/**
 * Count a boot's quarantine, or none: every reason is seeded at 0 on each
 * boot, so an increase() over the first quarantine reads 1.
 */
export function countQuarantine(reason?: UnusableStoreReason): void {
   const counter = quarantinesCounter();
   for (const label of REASONS) {
      counter.add(label === reason ? 1 : 0, { reason: label });
   }
}

/** Log and count a quarantine. The reason is a code, never DuckDB's text. */
export function recordQuarantine(
   reason: UnusableStoreReason,
   quarantine: { dir: string; moved: string[] },
): void {
   countQuarantine(reason);
   logger.warn(
      "publisher.db could not be used; moved it aside and started on an empty store",
      {
         code: "store_quarantined",
         reason,
         quarantine: quarantine.dir,
         moved: quarantine.moved,
      },
   );
}
