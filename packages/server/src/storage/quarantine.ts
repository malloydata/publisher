// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Moving aside a publisher.db the server cannot use (`store.onUnusable:
 * quarantine`), so a boot starts on an empty store instead of staying up and
 * not ready. For a deployment whose store is a projection an orchestrator
 * re-places (a worker pool); a standalone server keeps the default, `refuse`,
 * because its store is the state of record.
 *
 * A quarantine is one transition, recorded before anything moves: a journal
 * names the destination, every boot finishes a journalled move before it opens
 * a store, and older quarantines are removed only once the new one is whole.
 * It never moves a store another process holds or has put in place since the
 * failed open: it takes a root lock, checks the files are the ones that
 * failed, and holds DuckDB's lock on the file for the length of the move.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import fs from "fs";
import path from "path";
import { PUBLISHER_DATA_DIR } from "../constants";
import { logger } from "../logger";
import { lazyCounter } from "../telemetry";

/** The folder under the server root that holds the quarantined store. */
export const QUARANTINE_DIR = ".quarantine";

/** Written before the first move and removed after the last, under {@link QUARANTINE_DIR}. */
export const QUARANTINE_JOURNAL = "in-progress.json";

/** One quarantine at a time per root, across processes. */
export const QUARANTINE_LOCK = ".quarantine.lock";

const DB = "publisher.db";
const WAL = "publisher.db.wal";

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
 * database, one cut short, a block or a log entry that fails its check.
 * Matched on DuckDB's text because it carries no code. The generic "Failure
 * while replaying WAL" is not here: DuckDB also wraps resource failures
 * (memory) in it, and those leave a store that a retry can open.
 */
const UNREADABLE =
   /not a valid DuckDB database file|Could not read enough bytes|Corrupt database file|Corrupt WAL file/;

/** Another process holds the store: never moved from under it. */
const LOCKED = /Could not set lock on file/;

/**
 * Why `error` means the store itself cannot be used, or undefined when it
 * does not. Only the migration runner's refusals and DuckDB's damaged-file
 * errors qualify. A lock, a permission, a full disk or memory would fail a
 * fresh store the same way, or a retry would clear it, so they still refuse.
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

/** Why a quarantine did not happen. The boot then refuses with its original error. */
export type QuarantineRefusal =
   /** Another process is quarantining this root. */
   | "quarantine_busy"
   /** The files at the root are not the ones that failed to open. */
   | "store_changed"
   /** Another process has the store open. */
   | "store_held";

export class QuarantineRefusedError extends Error {
   constructor(readonly refusal: QuarantineRefusal) {
      super(`publisher.db was not moved aside: ${refusal}`);
      this.name = "QuarantineRefusedError";
   }
}

/**
 * Which files the store is right now (device, inode, size, modification time
 * of publisher.db and its log), to tell later whether they are still the ones
 * a boot failed to open.
 */
export function storeIdentity(root: string): string {
   return [DB, WAL]
      .map((name) => {
         try {
            const s = fs.statSync(path.join(root, name));
            return `${s.dev}:${s.ino}:${s.size}:${s.mtimeMs}`;
         } catch {
            return "absent";
         }
      })
      .join("|");
}

export interface Quarantine {
   reason: UnusableStoreReason;
   dir: string;
   /** What moved: `publisher.db`, `publisher.db.wal`, `publisher_data/<entry>`. */
   moved: string[];
   /** A move an earlier boot started and this one finished. */
   recovered?: true;
}

interface Journal {
   dir: string;
   reason: UnusableStoreReason;
}

function isAlive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch (error) {
      return (error as NodeJS.ErrnoException).code === "EPERM";
   }
}

/**
 * Run `fn` holding the root's quarantine lock: a file created exclusively,
 * naming this process. A lock whose holder is gone (a crash) is taken over
 * once; one a live process holds refuses.
 */
async function withRootLock<T>(root: string, fn: () => Promise<T>): Promise<T> {
   const lockPath = path.join(root, QUARANTINE_LOCK);
   const acquire = () =>
      fs.promises.writeFile(lockPath, String(process.pid), { flag: "wx" });
   try {
      await acquire();
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      const holder = Number(
         (await fs.promises.readFile(lockPath, "utf8").catch(() => "")).trim(),
      );
      if (Number.isInteger(holder) && holder > 0 && isAlive(holder)) {
         throw new QuarantineRefusedError("quarantine_busy");
      }
      await fs.promises.rm(lockPath, { force: true });
      try {
         await acquire();
      } catch {
         throw new QuarantineRefusedError("quarantine_busy");
      }
   }
   try {
      return await fn();
   } finally {
      await fs.promises.rm(lockPath, { force: true });
   }
}

/**
 * Hold DuckDB's lock on the store for the move: a read-only open, which
 * changes neither file and keeps any other process from opening it to write.
 * One already held by another process refuses. A file DuckDB cannot open at
 * all is one no other process can hold either.
 */
async function holdStore(root: string): Promise<() => void> {
   const db = path.join(root, DB);
   if (!fs.existsSync(db)) return () => undefined;
   let instance: DuckDBInstance;
   try {
      instance = await DuckDBInstance.create(db, { access_mode: "READ_ONLY" });
   } catch (error) {
      if (LOCKED.test(error instanceof Error ? error.message : String(error))) {
         throw new QuarantineRefusedError("store_held");
      }
      return () => undefined;
   }
   return () => instance.closeSync();
}

async function moveEntry(from: string, to: string): Promise<void> {
   try {
      await fs.promises.rename(from, to);
   } catch (error) {
      // From another filesystem (publisher_data on its own volume): copy, then remove.
      if ((error as NodeJS.ErrnoException).code !== "EXDEV") throw error;
      await fs.promises.cp(from, to, { recursive: true });
      await fs.promises.rm(from, { recursive: true, force: true });
   }
}

/**
 * Move what is left of the store under `root` into `dir`: publisher.db, its
 * log, and the entries of publisher_data. publisher_data itself stays, since
 * it can be a mount point, which can be neither renamed nor removed.
 */
async function moveStoreInto(root: string, dir: string): Promise<string[]> {
   const moved: string[] = [];
   for (const name of [DB, WAL]) {
      const from = path.join(root, name);
      if (!fs.existsSync(from)) continue;
      await moveEntry(from, path.join(dir, name));
      moved.push(name);
   }
   const data = path.join(root, PUBLISHER_DATA_DIR);
   if (fs.existsSync(data)) {
      const target = path.join(dir, PUBLISHER_DATA_DIR);
      await fs.promises.mkdir(target, { recursive: true });
      for (const entry of await fs.promises.readdir(data)) {
         await moveEntry(path.join(data, entry), path.join(target, entry));
         moved.push(`${PUBLISHER_DATA_DIR}/${entry}`);
      }
   }
   return moved;
}

async function writeJournal(root: string, journal: Journal): Promise<void> {
   const file = path.join(root, QUARANTINE_DIR, QUARANTINE_JOURNAL);
   const tmp = `${file}.tmp`;
   await fs.promises.writeFile(tmp, JSON.stringify(journal));
   // A rename, so a journal that exists is whole.
   await fs.promises.rename(tmp, file);
}

/**
 * Whether an earlier boot left a quarantine unfinished. A synchronous check,
 * so a boot with none starts opening its store at once.
 */
export function hasInterruptedQuarantine(root: string): boolean {
   return fs.existsSync(path.join(root, QUARANTINE_DIR, QUARANTINE_JOURNAL));
}

async function readJournal(root: string): Promise<Journal | undefined> {
   const file = path.join(root, QUARANTINE_DIR, QUARANTINE_JOURNAL);
   let text: string;
   try {
      text = await fs.promises.readFile(file, "utf8");
   } catch {
      return undefined;
   }
   let parsed: Partial<Journal> = {};
   try {
      parsed = JSON.parse(text) as Partial<Journal>;
   } catch {
      // Still a decided move: finish it into a new folder.
   }
   return {
      dir: typeof parsed.dir === "string" ? path.basename(parsed.dir) : "",
      reason: REASONS.includes(parsed.reason as UnusableStoreReason)
         ? (parsed.reason as UnusableStoreReason)
         : "unreadable",
   };
}

/** Close the transition: drop the journal, then every quarantine but `dir`. */
async function finish(root: string, dir: string): Promise<void> {
   const quarantineRoot = path.join(root, QUARANTINE_DIR);
   await fs.promises.rm(path.join(quarantineRoot, QUARANTINE_JOURNAL), {
      force: true,
   });
   for (const entry of await fs.promises.readdir(quarantineRoot)) {
      if (entry === path.basename(dir)) continue;
      await fs.promises.rm(path.join(quarantineRoot, entry), {
         recursive: true,
         force: true,
      });
   }
}

/** The folder name for a quarantine made at `now`, safe on every filesystem. */
function stamp(now: Date): string {
   return now.toISOString().replace(/[:.]/g, "-");
}

/**
 * Move the store under `root` into `<root>/.quarantine/<time>/`, keeping only
 * that quarantine once it is whole. `failed` is {@link storeIdentity} taken
 * when the open failed: files that differ now are someone else's, and are
 * left alone. Throws {@link QuarantineRefusedError} instead of moving a store
 * another process holds, has replaced, or is quarantining.
 */
export async function quarantineStore(
   root: string,
   reason: UnusableStoreReason,
   failed: string,
   now: Date = new Date(),
): Promise<Quarantine> {
   return withRootLock(root, async () => {
      const release = await holdStore(root);
      try {
         if (storeIdentity(root) !== failed) {
            throw new QuarantineRefusedError("store_changed");
         }
         // Windows renames no open file; elsewhere the hold lasts the move.
         if (process.platform === "win32") release();
         const dir = path.join(root, QUARANTINE_DIR, stamp(now));
         await fs.promises.mkdir(dir, { recursive: true });
         await writeJournal(root, { dir: path.basename(dir), reason });
         const moved = await moveStoreInto(root, dir);
         await finish(root, dir);
         return { reason, dir, moved };
      } finally {
         release();
      }
   });
}

/**
 * Finish a quarantine an earlier boot started and did not complete (it
 * stopped between the journal and the last move), before any store opens on
 * the root. Runs whatever `store.onUnusable` now says: the move was decided.
 * Undefined when there is none.
 */
export async function recoverInterruptedQuarantine(
   root: string,
   now: Date = new Date(),
): Promise<Quarantine | undefined> {
   if (!(await readJournal(root))) return undefined;
   return withRootLock(root, async () => {
      // Read again under the lock: another process may have finished it.
      const journal = await readJournal(root);
      if (!journal) return undefined;
      const dir = path.join(root, QUARANTINE_DIR, journal.dir || stamp(now));
      await fs.promises.mkdir(dir, { recursive: true });
      const moved = await moveStoreInto(root, dir);
      await finish(root, dir);
      return { reason: journal.reason, dir, moved, recovered: true };
   });
}

const quarantinesCounter = lazyCounter(
   "publisher_store_quarantines_total",
   "Boots that moved publisher.db aside (store.onUnusable=quarantine), by reason: too_new, migration_changed, schema_mismatch, unreadable. Whether the boot then served is the readiness line's to say.",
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

/**
 * Log and count a quarantine: what moved and where. Whether the boot then
 * reaches ready is said by the readiness line (`PUBLISHER_READY` or
 * `PUBLISHER_INIT_FAILED`), not here.
 */
export function recordQuarantine(quarantine: Quarantine): void {
   countQuarantine(quarantine.reason);
   logger.warn("publisher.db could not be used; moved it aside", {
      code: "store_quarantined",
      reason: quarantine.reason,
      quarantine: quarantine.dir,
      moved: quarantine.moved,
      ...(quarantine.recovered ? { recovered: true } : {}),
   });
}

/** Log a quarantine that did not happen; the boot refuses with its original error. */
export function recordQuarantineRefused(error: unknown): void {
   logger.warn("publisher.db could not be used, and was not moved aside", {
      code: "store_quarantine_refused",
      refusal:
         error instanceof QuarantineRefusedError
            ? error.refusal
            : error instanceof Error
              ? error.name
              : typeof error,
   });
}
