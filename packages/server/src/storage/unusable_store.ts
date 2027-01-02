// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Recreating a publisher.db the server cannot use (`store.onUnusable:
 * recreate`): the unusable store is set aside under `.unusable/` and the boot
 * opens an empty one, instead of refusing it. For a deployment whose store
 * is a projection an orchestrator re-places (a worker pool); a standalone
 * server keeps the default, `refuse`, which refuses the store with the
 * reason and the ways to recover, because its store is the state of record.
 *
 * Setting a store aside is one transition, recorded before anything moves: a
 * journal names the destination, every boot finishes a journalled move before
 * it opens a store, and older set-aside stores are removed only once the new
 * one is whole. It never moves a store another process holds or has put in
 * place since the failed open: it takes a root lock, checks the files are the
 * ones that failed, and holds DuckDB's lock on the file for the move.
 *
 * Each file is set aside on its own disk: the database under the store's
 * directory (`store.directory`, the server root unless set), the entries of
 * `publisher_data/` under `publisher_data/.unusable/`. So a move is a
 * rename, and nothing is copied from one disk to another.
 */

import { DuckDBConnection, DuckDBInstance } from "@duckdb/node-api";
import fs from "fs";
import path from "path";
import { DUCKDB_STORAGE_COMPATIBILITY_VERSION } from "../config";
import { PUBLISHER_DATA_DIR } from "../constants";
import { logger } from "../logger";
import { deleteDerivedFiles, derivedFileOf } from "./derived_file_names";
import { lazyCounter } from "../telemetry";
import { STORE_IN_DATA, type StorePlaces } from "./store_directory";

/**
 * The folder that holds what was set aside: under the store's directory for
 * the database, under `publisher_data/` for its entries.
 */
export const UNUSABLE_DIR = ".unusable";

/** Written before the first move and removed after the last, under {@link UNUSABLE_DIR}. */
export const SET_ASIDE_JOURNAL = "in-progress.json";

/** One set-aside at a time per root, across processes: a DuckDB file whose lock is the mutex. */
export const SET_ASIDE_LOCK = ".unusable.lock";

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

/** Whether DuckDB's `message` says the file itself is damaged. */
export function saysFileIsDamaged(message: string): boolean {
   return UNREADABLE.test(message);
}

/**
 * Another process holds the store: never moved from under it. DuckDB says so
 * in its own words off Windows, and passes on the operating system's sharing
 * violation on Windows, where the file cannot even be opened.
 */
const LOCKED = /Could not set lock on file|being used by another process/;

/**
 * Whether DuckDB's `message` says another process holds the file. A quoted
 * path is not read: a directory may be named in the very words.
 */
export function heldByAnotherProcess(message: string): boolean {
   return LOCKED.test(message.replace(/"[^"]*"/g, '""'));
}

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
   if (heldByAnotherProcess(error.message)) return undefined;
   return UNREADABLE.test(error.message) ? "unreadable" : undefined;
}

/** Why a store was not set aside. The boot then fails as under `refuse`. */
type SetAsideRefusal =
   /** Another process is setting this root's store aside. */
   | "set_aside_busy"
   /** The files at the root are not the ones that failed to open. */
   | "store_changed"
   /** Another process has the store open. */
   | "store_held";

export class SetAsideRefusedError extends Error {
   constructor(readonly refusal: SetAsideRefusal) {
      super(`publisher.db was not moved aside: ${refusal}`);
      this.name = "SetAsideRefusedError";
   }
}

/**
 * Which files the store is right now (device, inode, size, modification time
 * of publisher.db and its log), to tell later whether they are still the ones
 * a boot failed to open.
 */
export function storeIdentity(places: StorePlaces): string {
   return [DB, WAL]
      .map((name) => {
         try {
            const s = fs.statSync(path.join(places.directory, name));
            return `${s.dev}:${s.ino}:${s.size}:${s.mtimeMs}`;
         } catch {
            return "absent";
         }
      })
      .join("|");
}

interface SetAside {
   reason: UnusableStoreReason;
   /** Where the database is: `<store directory>/.unusable/<time>`. */
   dir: string;
   /** Where the entries of `publisher_data/` are: `<root>/publisher_data/.unusable/<time>`. */
   dataDir: string;
   /** What moved: `publisher.db`, `publisher.db.wal`, `publisher_data/<entry>`. */
   moved: string[];
   /** A move an earlier boot started and this one finished. */
   recovered?: true;
}

interface Journal {
   dir: string;
   reason: UnusableStoreReason;
   /**
    * {@link storeIdentity} of the files that failed, so that a later boot
    * moves only those; it is compared without its device numbers. Absent in
    * a journal an older release wrote.
    */
   store?: string;
}

/**
 * Run `fn` holding the root's set-aside lock: DuckDB's own file lock on
 * `.unusable.lock`, a small DuckDB file. DuckDB takes it exclusively with the
 * first write, refuses it to any other process while it is held, and the
 * operating system drops it when the holder exits, however it exits, so a
 * crashed holder never blocks the next boot and there is no takeover to
 * race. A process id would not do: a replacement container is often PID 1
 * again. A damaged lock file is replaced once.
 */
async function withRootLock<T>(root: string, fn: () => Promise<T>): Promise<T> {
   const lockPath = path.join(root, SET_ASIDE_LOCK);
   const acquire = async (): Promise<() => void> => {
      const instance = await DuckDBInstance.create(lockPath, {
         storage_compatibility_version: DUCKDB_STORAGE_COMPATIBILITY_VERSION,
      });
      let connection: DuckDBConnection | undefined;
      try {
         connection = await instance.connect();
         await connection.run(
            "CREATE OR REPLACE TABLE held AS SELECT true AS held",
         );
      } catch (error) {
         connection?.closeSync();
         instance.closeSync();
         throw error;
      }
      const held = connection;
      return () => {
         held.closeSync();
         instance.closeSync();
      };
   };
   let release: () => void;
   try {
      release = await acquire();
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (heldByAnotherProcess(message))
         throw new SetAsideRefusedError("set_aside_busy");
      if (!UNREADABLE.test(message)) throw error;
      await fs.promises.rm(`${lockPath}.wal`, { force: true });
      await fs.promises.rm(lockPath, { force: true });
      try {
         release = await acquire();
      } catch (retry) {
         const again = retry instanceof Error ? retry.message : String(retry);
         if (heldByAnotherProcess(again))
            throw new SetAsideRefusedError("set_aside_busy");
         throw retry;
      }
   }
   try {
      return await fn();
   } finally {
      release();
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
      if (
         heldByAnotherProcess(
            error instanceof Error ? error.message : String(error),
         )
      ) {
         throw new SetAsideRefusedError("store_held");
      }
      return () => undefined;
   }
   return () => instance.closeSync();
}

/**
 * Move one entry aside. A rename, since each file is set aside on its own
 * disk; a rename can still answer EXDEV inside one folder (on an overlay
 * disk, for a folder that came with the image), and is then a copy and a
 * removal.
 */
async function moveEntry(from: string, to: string): Promise<void> {
   try {
      await fs.promises.rename(from, to);
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EXDEV") throw error;
      // Links as written: a relative link keeps pointing inside the copy.
      await fs.promises.cp(from, to, {
         recursive: true,
         verbatimSymlinks: true,
      });
      await fs.promises.rm(from, { recursive: true, force: true });
   }
}

/** What a set-aside never moves out of `publisher_data/`: what was set aside before, and a store kept there. */
const KEPT_IN_DATA: ReadonlySet<string> = new Set([
   UNUSABLE_DIR,
   STORE_IN_DATA,
]);

/** The folder of `publisher_data/` that holds its entries set aside under `name`. */
function dataSetAside(places: StorePlaces, name: string): string {
   return path.join(places.root, PUBLISHER_DATA_DIR, UNUSABLE_DIR, name);
}

/**
 * Move what is left of the store into the set-aside named `name`:
 * publisher.db and its log within the store's directory, the entries of
 * publisher_data within publisher_data, each on its own disk.
 * publisher_data itself stays, since it can be a mount point, which can be
 * neither renamed nor removed; so do what it holds of earlier set-asides and
 * a store kept in it ({@link STORE_IN_DATA}).
 */
async function moveStoreInto(
   places: StorePlaces,
   name: string,
): Promise<string[]> {
   const moved: string[] = [];
   const dir = path.join(places.directory, UNUSABLE_DIR, name);
   // The search index's file is deleted, not kept: it holds values read from
   // databases, and every row of it can be made again.
   await deleteDerivedFiles(derivedFileOf(path.join(places.directory, DB)));
   for (const file of [DB, WAL]) {
      const from = path.join(places.directory, file);
      if (!fs.existsSync(from)) continue;
      await moveEntry(from, path.join(dir, file));
      moved.push(file);
   }
   const data = path.join(places.root, PUBLISHER_DATA_DIR);
   if (fs.existsSync(data)) {
      const entries = (await fs.promises.readdir(data)).filter(
         (entry) => !KEPT_IN_DATA.has(entry),
      );
      if (entries.length > 0) {
         const target = dataSetAside(places, name);
         await fs.promises.mkdir(target, { recursive: true });
         for (const entry of entries) {
            await moveEntry(path.join(data, entry), path.join(target, entry));
            moved.push(`${PUBLISHER_DATA_DIR}/${entry}`);
         }
      }
   }
   return moved;
}

async function writeJournal(
   places: StorePlaces,
   journal: Journal,
): Promise<void> {
   const file = path.join(places.directory, UNUSABLE_DIR, SET_ASIDE_JOURNAL);
   const tmp = `${file}.tmp`;
   await fs.promises.writeFile(tmp, JSON.stringify(journal));
   // A rename, so a journal that exists is whole.
   await fs.promises.rename(tmp, file);
}

/**
 * Whether an earlier boot left a set-aside unfinished. A synchronous check,
 * so a boot with none starts opening its store at once.
 */
export function hasInterruptedSetAside(places: StorePlaces): boolean {
   return fs.existsSync(
      path.join(places.directory, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
   );
}

/**
 * A journal that exists but cannot be used. An earlier boot started setting
 * the store aside and recorded where; without that record the move cannot be
 * finished safely, so the boot stops before any store opens and nothing moves.
 */
export class SetAsideJournalError extends Error {
   /**
    * `setAside` names where what already moved is: the two set-aside
    * folders when the journal names them, else the two folders that hold
    * every set-aside.
    */
   constructor(
      readonly journal: string,
      readonly problem: string,
      setAside: readonly string[],
   ) {
      super(
         `An earlier boot started setting publisher.db aside and its journal ${journal} ${problem}, so the move cannot be finished safely; this start moved nothing. What that boot had moved is in ${setAside.join(" (publisher.db and its .wal) and ")} (the entries of publisher_data); the rest is where it was. Put all of it back where it belongs, or discard it, and remove the journal.`,
      );
      this.name = "SetAsideJournalError";
   }
}

/** Where a set-aside named `name` is, or every set-aside when no name is known. */
function setAsideFolders(places: StorePlaces, name = ""): string[] {
   return [
      path.join(places.directory, UNUSABLE_DIR, name),
      path.join(places.root, PUBLISHER_DATA_DIR, UNUSABLE_DIR, name),
   ];
}

/**
 * The journal an earlier boot left, or undefined when there is none. Only a
 * missing file is "none": one that cannot be read, or that does not name an
 * existing destination, throws {@link SetAsideJournalError}.
 */
async function readJournal(places: StorePlaces): Promise<Journal | undefined> {
   const root = places.directory;
   const file = path.join(root, UNUSABLE_DIR, SET_ASIDE_JOURNAL);
   let text: string;
   try {
      text = await fs.promises.readFile(file, "utf8");
   } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code === "ENOENT") return undefined;
      throw new SetAsideJournalError(
         file,
         `cannot be read (${code ?? "error"})`,
         setAsideFolders(places),
      );
   }
   let parsed: Partial<Journal>;
   try {
      parsed = JSON.parse(text) as Partial<Journal>;
   } catch {
      throw new SetAsideJournalError(
         file,
         "is not valid JSON",
         setAsideFolders(places),
      );
   }
   const dir = typeof parsed.dir === "string" ? path.basename(parsed.dir) : "";
   if (!dir || !fs.existsSync(path.join(root, UNUSABLE_DIR, dir))) {
      throw new SetAsideJournalError(
         file,
         "does not name a set-aside folder that exists",
         setAsideFolders(places),
      );
   }
   return {
      dir,
      reason: REASONS.includes(parsed.reason as UnusableStoreReason)
         ? (parsed.reason as UnusableStoreReason)
         : "unreadable",
      ...(typeof parsed.store === "string" ? { store: parsed.store } : {}),
   };
}

/**
 * Close the transition: drop the journal (a failure here throws, since a
 * journal left behind would move the next boot's new store), then remove
 * every other set-aside store, best-effort: the move is complete either way,
 * and a store left behind is removed by the next set-aside.
 */
async function finish(places: StorePlaces, name: string): Promise<void> {
   const unusableRoot = path.join(places.directory, UNUSABLE_DIR);
   await fs.promises.rm(path.join(unusableRoot, SET_ASIDE_JOURNAL), {
      force: true,
   });
   for (const folder of [
      unusableRoot,
      path.dirname(dataSetAside(places, name)),
   ]) {
      const entries = await fs.promises.readdir(folder).catch(() => []);
      for (const entry of entries) {
         if (entry === name) continue;
         try {
            await fs.promises.rm(path.join(folder, entry), {
               recursive: true,
               force: true,
            });
         } catch (error) {
            logger.warn(
               "Could not remove an older publisher.db set aside; the next set-aside tries again",
               {
                  code: "store_set_aside_prune_failed",
                  entry,
                  cause: (error as NodeJS.ErrnoException).code ?? "error",
               },
            );
         }
      }
   }
}

/** The folder name for a set-aside made at `now`, safe on every filesystem. */
function stamp(now: Date): string {
   return now.toISOString().replace(/[:.]/g, "-");
}

/**
 * Set the store aside under the name of `now`: the database into
 * `<store directory>/.unusable/<time>/`, the entries of publisher_data into
 * `<root>/publisher_data/.unusable/<time>/`, keeping only that one once it is
 * whole. `failed` is {@link storeIdentity} taken when the open failed: files
 * that differ now are someone else's, and are left alone. Throws
 * {@link SetAsideRefusedError} instead of moving a store another process
 * holds, has replaced, or is setting aside.
 */
export async function setAsideStore(
   places: StorePlaces,
   reason: UnusableStoreReason,
   failed: string,
   now: Date = new Date(),
): Promise<SetAside> {
   return withRootLock(places.directory, async () => {
      const release = await holdStore(places.directory);
      try {
         if (storeIdentity(places) !== failed) {
            throw new SetAsideRefusedError("store_changed");
         }
         // Windows renames no open file; elsewhere the hold lasts the move.
         if (process.platform === "win32") release();
         const name = stamp(now);
         const dir = path.join(places.directory, UNUSABLE_DIR, name);
         await fs.promises.mkdir(dir, { recursive: true });
         await writeJournal(places, { dir: name, reason, store: failed });
         const moved = await moveStoreInto(places, name);
         await finish(places, name);
         return { reason, dir, dataDir: dataSetAside(places, name), moved };
      } finally {
         release();
      }
   });
}

/**
 * Stop a journalled move when a file at the store's place is not one the
 * journal names: someone put a store there since (a restored backup), and
 * finishing the move would set that store aside. A file that is gone was
 * moved before the stop. A journal that names no file, which an older
 * release wrote, is finished as that release would.
 */
function refuseReplacedStore(places: StorePlaces, journal: Journal): void {
   if (journal.store === undefined) return;
   // Without the device number: a disk can come back under another one
   // after a restart, and the same file must still be known as itself.
   const sameFile = (a: string, b: string | undefined) =>
      a.replace(/^[^:]*:/, "") === b?.replace(/^[^:]*:/, "");
   const failed = journal.store.split("|");
   const now = storeIdentity(places).split("|");
   const replaced = [DB, WAL].filter(
      (_, i) => now[i] !== "absent" && !sameFile(now[i], failed[i]),
   );
   if (replaced.length === 0) return;
   throw new SetAsideJournalError(
      path.join(places.directory, UNUSABLE_DIR, SET_ASIDE_JOURNAL),
      `names a ${replaced.join(" and a ")} that is not the one there now: the store was replaced after the move began (a restored backup, for one)`,
      setAsideFolders(places, journal.dir),
   );
}

/**
 * Finish a set-aside an earlier boot started and did not complete (it
 * stopped between the journal and the last move), before any store opens.
 * Runs whatever `store.onUnusable` now says: the move was decided.
 * Undefined when there is none. A journal that cannot be read, that names
 * no existing folder, or that names files other than the ones now at the
 * store's place, throws {@link SetAsideJournalError}, and nothing moves.
 */
export async function recoverInterruptedSetAside(
   places: StorePlaces,
): Promise<SetAside | undefined> {
   if (!(await readJournal(places))) return undefined;
   return withRootLock(places.directory, async () => {
      // Read again under the lock: another process may have finished it.
      const journal = await readJournal(places);
      if (!journal) return undefined;
      refuseReplacedStore(places, journal);
      const moved = await moveStoreInto(places, journal.dir);
      await finish(places, journal.dir);
      return {
         reason: journal.reason,
         dir: path.join(places.directory, UNUSABLE_DIR, journal.dir),
         dataDir: dataSetAside(places, journal.dir),
         moved,
         recovered: true,
      };
   });
}

const recreationsCounter = lazyCounter(
   "publisher_store_recreations_total",
   "Boots that set publisher.db aside to recreate it (store.onUnusable=recreate), by reason: too_new or unreadable. Whether the boot then served is the readiness line's to say.",
);

/**
 * Count a boot's recreation, or none, with every reason seeded at 0. A process
 * counts at most one, at boot and before its first scrape, so a recreation on a
 * new pod (a rollback replaces it) starts its series at 1 and increase() over
 * it reads 0. Read it as `publisher_store_recreations_total > 0`.
 */
export function countRecreation(reason?: UnusableStoreReason): void {
   const counter = recreationsCounter();
   for (const label of REASONS) {
      counter.add(label === reason ? 1 : 0, { reason: label });
   }
}

/** Why a store is unusable, in words, for the log line that names it. */
function explainUnusable(reason: UnusableStoreReason): string {
   switch (reason) {
      case "too_new":
         return "a newer release migrated it past what this release reads";
      case "migration_changed":
         return "a migration it applied has changed since it ran";
      case "schema_mismatch":
         return "its tables differ from what the migrations declare";
      case "unreadable":
         return "DuckDB cannot read it (not a database file, cut short, or a block or log entry that fails its check)";
   }
}

/**
 * Log and count a recreation: why the store was unusable (in words, and the
 * error it failed with, redacted), then where it was set aside and what
 * moved. Whether the boot then reaches ready is said by the readiness line.
 */
export function recordRecreation(setAside: SetAside, detail?: string): void {
   countRecreation(setAside.reason);
   const why = explainUnusable(setAside.reason);
   const dataMoved = setAside.moved.some((m) =>
      m.startsWith(PUBLISHER_DATA_DIR),
   );
   logger.warn(
      setAside.recovered
         ? `publisher.db could not be used: ${why}. Finishing the recreation an earlier boot started: set aside in ${setAside.dir}${dataMoved ? ` and ${setAside.dataDir}` : ""}, starting on an empty store.`
         : `publisher.db cannot be used: ${why}${detail ? ` (${detail})` : ""}. Recreating it: set aside in ${setAside.dir}${dataMoved ? ` and ${setAside.dataDir}` : ""}, starting on an empty store.`,
      {
         code: "store_recreated",
         reason: setAside.reason,
         setAside: setAside.dir,
         ...(dataMoved ? { dataSetAside: setAside.dataDir } : {}),
         moved: setAside.moved,
         ...(setAside.recovered ? { recovered: true } : {}),
      },
   );
}

/**
 * The reasons `recreate` acts on: a store a newer release migrated (a
 * rollback) and a file DuckDB cannot read. A changed migration or a schema
 * the migrations do not explain mean this release disagrees with the store,
 * so recreating would set aside every store a broken release opens; those
 * fail startup under either setting.
 */
export const RECREATABLE: ReadonlySet<UnusableStoreReason> = new Set([
   "too_new",
   "unreadable",
]);

/** The code a startup failure names, one per reason. */
function unusableStoreCode(reason: UnusableStoreReason): string {
   switch (reason) {
      case "too_new":
         return "PUBLISHER_STORE_TOO_NEW";
      case "migration_changed":
         return "PUBLISHER_STORE_MIGRATION_CHANGED";
      case "schema_mismatch":
         return "PUBLISHER_STORE_SCHEMA_MISMATCH";
      case "unreadable":
         return "PUBLISHER_STORE_UNREADABLE";
   }
}

const INIT_STORAGE =
   "start once with --initialize-storage, which rebuilds the store from the config and discards what was created through the API";
const RECREATE =
   "set store.onUnusable=recreate to set this store aside and start on an empty one";
const RECREATE_DOES_NOT_APPLY =
   "store.onUnusable=recreate does not act on this: it means this release's migrations disagree with the store, and recreating would hide a broken release";

/**
 * What an operator can do about a store this boot cannot use, for the line
 * that fails startup. `refusal` names why `recreate` could not set the store
 * aside, when it was set and tried.
 */
export function unusableStoreRemedy(
   reason: UnusableStoreReason,
   mode: "refuse" | "recreate",
   refusal?: string,
): string {
   const recreatable = RECREATABLE.has(reason);
   const options: string[] = [];
   switch (reason) {
      case "too_new":
         options.push(
            "run the release that migrated it, or a newer one (its release notes name the migration)",
         );
         if (mode === "refuse") options.push(RECREATE);
         options.push(INIT_STORAGE);
         break;
      case "unreadable":
         options.push(
            "restore the whole backup set, taken together at the same path (publisher.db, its .wal and publisher_data/)",
         );
         if (mode === "refuse") options.push(RECREATE);
         options.push(
            "move publisher.db and its .wal out of their directory (with store.directory set, the package folders out of publisher_data/ too) and start again on an empty store",
         );
         break;
      case "migration_changed":
         options.push(
            "run the release that migrated the store, or restore a backup of publisher.db with its .wal",
            "if the change was deliberate and the store matches, repair the checksum (docs/migrations.md)",
            INIT_STORAGE,
         );
         break;
      case "schema_mismatch":
         options.push(
            "restore a backup of publisher.db with its .wal",
            `${INIT_STORAGE} (docs/migrations.md)`,
         );
         break;
   }
   const parts = [`To recover: ${options.join("; or ")}.`];
   if (reason === "unreadable") {
      parts.push(
         "--initialize-storage cannot help: it must open the store to rebuild it.",
      );
   }
   if (!recreatable) parts.push(`${RECREATE_DOES_NOT_APPLY}.`);
   if (mode === "recreate" && recreatable) {
      parts.unshift(
         `store.onUnusable=recreate could not set it aside (${refusal ?? "unknown"}).`,
      );
   }
   return parts.join(" ");
}

/**
 * A store this boot cannot use and will not recreate. Startup fails: the
 * server prints PUBLISHER_INIT_FAILED with the reason and the remedy.
 */
export class StoreUnusableError extends Error {
   readonly code: string;
   constructor(
      readonly reason: UnusableStoreReason,
      /** The error the open failed with, redacted. */
      readonly detail: string,
      readonly remedy: string,
      /** The store that was refused: `publisher.db`, or the Postgres database. */
      store: "publisher.db" | "The Postgres store" = "publisher.db",
   ) {
      const code = unusableStoreCode(reason);
      // The migration runner calls every store publisher.db.
      const said =
         store === "publisher.db"
            ? detail
            : detail.replaceAll("publisher.db", "the Postgres store");
      super(
         `${store} cannot be used (${code}): ${explainUnusable(reason)} (${said}). ${remedy}`,
      );
      this.name = "StoreUnusableError";
      this.code = code;
   }
}

/**
 * The refusal of a store on Postgres that this boot cannot use: setting
 * publisher.db and the package copies aside would move healthy local files and
 * leave the catalog as it is, so it is never recreated.
 */
export function postgresStoreUnusable(
   reason: UnusableStoreReason,
   detail: string,
): StoreUnusableError {
   return new StoreUnusableError(
      reason,
      detail,
      "The refused store is the Postgres database at store.postgresUrl, which store.onUnusable=recreate never sets aside. To recover: run the release that migrated it, or a newer one; or restore the catalog from a backup; or reset it with --initialize-storage.",
      "The Postgres store",
   );
}

/** The refusal code of a set-aside that did not happen, for the log and the remedy. */
export function setAsideRefusalCode(error: unknown): string {
   return error instanceof SetAsideRefusedError
      ? error.refusal
      : error instanceof Error
        ? error.name
        : typeof error;
}

/** Log a recreation that did not happen; the boot then fails as under `refuse`. */
export function recordRecreateRefused(
   reason: UnusableStoreReason,
   refusal: string,
): void {
   logger.warn(
      `publisher.db cannot be used: ${explainUnusable(reason)}. It was not recreated: ${refusal}.`,
      { code: "store_recreate_refused", reason, refusal },
   );
}
