// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A pull's directories under `dlt.workDir`: the child's staging and the host's own, and the checks and moves that keep the child out of the host's files.

import crypto from "crypto";
import { constants, type BigIntStats, type Stats } from "fs";
import fs, { type FileHandle } from "fs/promises";
import path from "path";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { settings } from "../../settings";
import {
   copyBoundedFile,
   SourceChangedError,
   type MeasuredFile,
} from "../core/bounded_file_copy";
import { ownerAlive } from "../core/pid_owner";
import { Lock } from "../locks";

// Sticky, so a group member cannot rename or delete a run directory the host owns.
const STAGING_MODE = 0o3770;
const RUN_STAGING_MODE = 0o2770;
const HOST_MODE = 0o700;
const ROOT_MODE = 0o755;
const DIRECTORY_FLAGS =
   constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;

/** The directories of one run under `dlt.workDir`. */
export interface RunDirs {
   /** The child's: `RunInput.staging.dir`, holding `dlt/` (its own working files) and `out/` (what it stages), both made here. */
   staging: string;
   /** `<staging>/out`: the only place the host collects staged objects from. */
   out: string;
   /** The host's alone: staged objects are moved here before they are read. */
   host: string;
}

/** The work directory is not safe to run a child in; the build fails `ingest-child-unavailable`, or `ingest-staging-unreadable` (retryable) while what an earlier child left cannot be removed, which a later try can clear. */
export class WorkDirUnsafeError extends Error {
   constructor(
      message: string,
      readonly code:
         | "ingest-child-unavailable"
         | "ingest-staging-unreadable" = "ingest-child-unavailable",
   ) {
      super(message);
   }
}

/** A staged object cannot be taken, and its range fails: `ingest-path-outside-staging` when it is not a regular file of its own inside its run's staging directory, `ingest-staging-full` when the run holds more than it may or the object is past what it has left, `ingest-staging-unreadable` (a rerun stages it again) when it is missing or the file system refuses it. The message never holds the path, which is the child's text. */
export class StagedObjectError extends Error {
   constructor(
      message: string,
      readonly code:
         | "ingest-path-outside-staging"
         | "ingest-staging-full"
         | "ingest-staging-unreadable" = "ingest-path-outside-staging",
   ) {
      super(message);
   }
}

/** chmod through a handle opened without following a symlink, so a swapped path cannot redirect it. */
export async function chmodDirectory(dir: string, mode: number): Promise<void> {
   const handle = await fs.open(dir, DIRECTORY_FLAGS);
   try {
      await handle.chmod(mode);
   } finally {
      await handle.close();
   }
}

const writableByOthers = (m: number) => (m & 0o022) !== 0;

/** Opens a staged object without following a symlink or blocking on a FIFO, and refuses anything but a regular file. */
async function openRegularFile(file: string): Promise<FileHandle> {
   let handle: FileHandle;
   try {
      handle = await fs.open(
         file,
         constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
      );
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ELOOP") {
         throw new StagedObjectError("A staged object is a symbolic link");
      }
      throw error;
   }
   try {
      if (!(await handle.stat()).isFile()) {
         throw new StagedObjectError("A staged object is not a regular file");
      }
      return handle;
   } catch (error) {
      await handle.close();
      throw error;
   }
}

/** Where to read a directory held open: its descriptor on Linux, so a path swapped afterwards is not followed; elsewhere only dlt.command runs, as Publisher's own user, so the path is safe. */
function through<T extends string | Buffer>(
   handle: FileHandle,
   path_: T,
): T | string {
   return process.platform === "linux" ? `/proc/self/fd/${handle.fd}` : path_;
}

/** The names in `via`, in bytes: a child can give a file a name that is not UTF-8, which as a string names nothing. */
const namesIn = (via: string | Buffer): Promise<Buffer[]> =>
   fs.readdir(via, { encoding: "buffer" });

const entryOf = (via: string | Buffer, name: Buffer): Buffer =>
   Buffer.concat([Buffer.from(via), Buffer.from(path.sep), name]);

/** How many directory levels a walk holds open at once. */
const MAX_OPEN_DEPTH = 32;

/** The most entries one removal takes, over all its passes: a child that still writes could otherwise add them faster than they go. Twice {@link MAX_STAGING_ENTRIES}; a larger tree goes over several retries. */
const MAX_REMOVED_ENTRIES = 200_000;

/**
 * Empties `dir` without following a symlink at any level, removing what it can
 * and throwing the first failure. A directory below {@link MAX_OPEN_DEPTH} is
 * moved up into `dir` and removed on another pass. Stops at {@link MAX_REMOVED_ENTRIES}.
 * Returns false when `missingOk` and `dir` is gone.
 */
async function removeContents(
   dir: string | Buffer,
   { missingOk = false } = {},
): Promise<boolean> {
   let handle: FileHandle;
   try {
      handle = await fs.open(dir, DIRECTORY_FLAGS);
   } catch (error) {
      if (missingOk && (error as NodeJS.ErrnoException).code === "ENOENT") {
         return false;
      }
      throw error;
   }
   try {
      const top = through(handle, dir);
      const budget = { entries: MAX_REMOVED_ENTRIES };
      while (await removeLevel(top, top, 0, budget)) {
         // Until a pass moves nothing up.
      }
   } finally {
      await handle.close();
   }
   return true;
}

/** One pass of {@link removeContents} over the open directory `via`; whether it moved a directory up into `top`. */
async function removeLevel(
   via: string | Buffer,
   top: string | Buffer,
   depth: number,
   budget: { entries: number },
): Promise<boolean> {
   let failure: unknown;
   let moved = false;
   for (const name of await namesIn(via)) {
      // Outside the try, so every level above ends at its next entry too.
      if ((budget.entries -= 1) < 0) {
         throw new WorkDirUnsafeError(
            "A directory holds more entries than one removal takes",
            "ingest-staging-unreadable",
         );
      }
      const child = entryOf(via, name);
      try {
         if ((await fs.lstat(child)).isDirectory()) {
            if (depth >= MAX_OPEN_DEPTH) {
               await fs.rename(
                  child,
                  entryOf(
                     top,
                     Buffer.from(crypto.randomBytes(16).toString("hex")),
                  ),
               );
               moved = true;
               continue;
            }
            const handle = await fs.open(child, DIRECTORY_FLAGS);
            try {
               if (
                  await removeLevel(
                     through(handle, child),
                     top,
                     depth + 1,
                     budget,
                  )
               ) {
                  moved = true;
               }
            } finally {
               await handle.close();
            }
            await fs.rmdir(child);
         } else {
            await fs.unlink(child);
         }
      } catch (error) {
         // An entry that has vanished is removed.
         if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
            failure ??= error;
         }
      }
   }
   if (failure) throw failure;
   return moved;
}

/** Removes `dir` and everything in it; a `dir` that is already gone is not an error. */
async function removeTree(dir: string | Buffer): Promise<void> {
   if (await removeContents(dir, { missingOk: true })) await fs.rmdir(dir);
}

/** Removes `target`, whatever it is; one that is already gone is not an error. */
async function removeEntry(target: string | Buffer): Promise<void> {
   try {
      if ((await fs.lstat(target)).isDirectory()) await removeTree(target);
      else await fs.unlink(target);
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
   }
}

/** Throws, logging it, unless `stat` is a real directory `bad` accepts. */
function refuseUnsafe(
   dir: string,
   stat: Stats,
   bad: (mode: number) => boolean,
   why: string,
): void {
   const mode = stat.mode & 0o7777;
   const reason = !stat.isDirectory()
      ? "is not a real directory"
      : bad(mode)
        ? why
        : undefined;
   if (reason) {
      logger.warn(`A pull work directory ${reason}; pulls will not run`, {
         dir,
         mode: mode.toString(8),
      });
      throw new WorkDirUnsafeError(
         `The pull work directory ${dir} ${reason} (mode ${mode.toString(8)})`,
      );
   }
}

/** Makes the subtree `dir` unless it exists. It gets its name only once its mode is set: a crash in between would leave a mode that is refused from then on, where now it can leave an empty directory under the temporary name. */
async function makeSubtree(dir: string, mode: number): Promise<void> {
   if (await fs.lstat(dir).catch(() => undefined)) return;
   const unnamed = `${dir}-${crypto.randomBytes(8).toString("hex")}`;
   await fs.mkdir(unnamed, { mode });
   try {
      // mkdir's mode neither keeps setgid or sticky nor escapes the umask.
      await chmodDirectory(unnamed, mode);
      await fs.rename(unnamed, dir);
   } catch (error) {
      await fs.rmdir(unnamed).catch(() => undefined);
      // Another server made it first: the caller checks that one.
      if (!(await fs.lstat(dir).catch(() => undefined))) throw error;
   }
}

/** Checks the root, then creates the work directory's subtrees if missing and checks each of them, so an unsafe root is refused before anything is made in it. */
async function ensureWorkDirs(): Promise<{
   staging: string;
   host: string;
}> {
   const root = path.resolve(settings.get("dlt.workDir"));
   const roots = {
      staging: path.join(root, "staging"),
      host: path.join(root, "host"),
   };
   // A root made here gets a known mode, never a wider one first; one that was already there is the operator's.
   if (
      (await fs.mkdir(root, { recursive: true, mode: ROOT_MODE })) !== undefined
   ) {
      await chmodDirectory(root, ROOT_MODE);
   }
   // On a runner the root and staging are not owned by Publisher's UID, so only their modes are held to account.
   refuseUnsafe(
      root,
      await fs.stat(root),
      writableByOthers,
      "is writable by its group or others",
   );
   await makeSubtree(roots.staging, STAGING_MODE);
   await makeSubtree(roots.host, HOST_MODE);
   // lstat, so a subtree that is a symlink is not mistaken for the directory it points at.
   const [stagingStat, hostStat] = await Promise.all([
      fs.lstat(roots.staging),
      fs.lstat(roots.host),
   ]);
   const uid = process.getuid?.();
   refuseUnsafe(
      roots.staging,
      stagingStat,
      (m) => (m & 0o1020) !== 0o1020 || (m & 0o002) !== 0,
      "is not group-writable and sticky, or is writable by others",
   );
   refuseUnsafe(
      roots.host,
      hostStat,
      (m) => m !== HOST_MODE || (uid !== undefined && hostStat.uid !== uid),
      "is not mode 700 and owned by Publisher's user",
   );
   return roots;
}

/** A cleanup still to be done, and the error it last failed with. */
interface PendingCleanup {
   what: string;
   /** The run directory it is in, for the log: a name Publisher made, never one the child chose. */
   entry?: string;
   error: unknown;
   retry: () => Promise<unknown>;
   /** The code a run is refused with; without it retryable, as what a child left is whatever stopped its removal. */
   codeOf?: (error: unknown) => WorkDirUnsafeError["code"];
}

/** What failed cleanups left, which the next child could reach: while any of it remains, the work directory is closed and no child runs. Closed until {@link prepareWorkDir} has run. */
class WorkDirClosure {
   #started = false;
   #failed: PendingCleanup[] = [];
   readonly #lock = new Lock("dltWorkDir");

   /** Runs `fn` alone: a retry and a run's own removal of one tree would each fail on what the other took. */
   alone<T>(fn: () => Promise<T>): Promise<T> {
      return this.#lock.run(fn);
   }

   close(failed: PendingCleanup): void {
      this.#failed.push(failed);
      logger.warn(`${failed.what}; no pull child runs until it can be`, {
         code: errorCodeOf(failed.error),
         ...(failed.entry !== undefined && { entry: failed.entry }),
      });
   }

   /** Closed from the start until `first` is done, whatever failed before. */
   startWith(first: PendingCleanup): void {
      this.#started = true;
      this.#failed = [first];
   }

   /** Tries each failed cleanup once more; throws while one still fails. */
   async reopen(): Promise<void> {
      if (!this.#started) {
         throw new WorkDirUnsafeError(
            "The pull work directory is not prepared",
            "ingest-staging-unreadable",
         );
      }
      for (const failed of this.#failed.splice(0)) {
         try {
            await failed.retry();
         } catch (error) {
            this.close({ ...failed, error });
         }
      }
      if (this.#failed.length > 0) {
         const [{ what, error, codeOf }] = this.#failed;
         throw new WorkDirUnsafeError(
            what,
            codeOf?.(error) ?? "ingest-staging-unreadable",
         );
      }
   }
}

const closure = new WorkDirClosure();

/** Retries, once each, the cleanups that failed, and throws while one still does. For a caller that holds every child off, since a retry empties what one could be writing. */
export async function reopenWorkDir(): Promise<void> {
   await closure.alone(() => closure.reopen());
}

/** Makes `dir` and fails on one that exists, a link included: never adopted. `made` lists it once it exists, for the caller's rollback. */
async function makeExclusive(
   dir: string,
   mode: number,
   made: string[] = [],
): Promise<void> {
   try {
      // Not recursive: an existing name is an error, never reused.
      await fs.mkdir(dir, { mode });
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "EEXIST") {
         throw new WorkDirUnsafeError(`${dir} already exists`);
      }
      throw error;
   }
   made.push(dir);
   await chmodDirectory(dir, mode);
}

/** The name `createRunDirs` gives a run's directory in each subtree: `<run>-0-<pid>-<16 hex>`; the pid says whose it is to a later sweep. */
const RUN_LEAF = /^[A-Za-z0-9_-]{0,64}-\d{1,6}-(\d{1,10})-[0-9a-f]{16}$/;

/** The two directories the child works in, made by Publisher so the child's names are never the ones that decide where it writes. */
async function makeStagingDirs(
   staging: string,
   made?: string[],
): Promise<void> {
   await makeExclusive(path.join(staging, "dlt"), RUN_STAGING_MODE, made);
   await makeExclusive(path.join(staging, "out"), RUN_STAGING_MODE, made);
}

/**
 * Creates a run's directories before its RunInput is sent. The child can create
 * entries beside them in the sticky `staging`, so a name is random and an
 * existing one fails the call.
 */
export async function createRunDirs(runId: string): Promise<RunDirs> {
   const roots = await ensureWorkDirs();
   const prefix = runId.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 64);
   // Unpredictable, so the child cannot pre-create the names of runs to come.
   const leaf = `${prefix}-0-${process.pid}-${crypto.randomBytes(8).toString("hex")}`;
   const dirs = {
      staging: path.join(roots.staging, leaf),
      out: path.join(roots.staging, leaf, "out"),
      host: path.join(roots.host, leaf),
   };
   const made: string[] = [];
   try {
      await makeExclusive(dirs.host, HOST_MODE, made);
      await makeExclusive(dirs.staging, RUN_STAGING_MODE, made);
      await makeStagingDirs(dirs.staging, made);
      return dirs;
   } catch (error) {
      // Only what this call made, innermost first: an entry it found is not its to remove, and a removal that fails must not hide `error`.
      for (const dir of made.reverse()) {
         await removeTree(dir).catch((rollback) =>
            closure.close({
               what: "A pull run directory could not be removed",
               entry: leaf,
               error: rollback,
               retry: () => removeTree(dir),
            }),
         );
      }
      throw error;
   }
}

/**
 * Empties a run's staging between two children, while neither runs, so the next
 * child (another pull's, the same uid) reaches nothing this one left.
 * `dlt/` and `out/` are made again; while a failure lasts, no later child runs.
 */
export async function emptyStaging(dirs: RunDirs): Promise<void> {
   try {
      // Opened without following a link, so a swapped path fails here.
      await removeContents(dirs.staging);
      await makeStagingDirs(dirs.staging);
   } catch (error) {
      closure.close({
         what: "A pull's staging directory could not be emptied",
         entry: path.basename(dirs.staging),
         error,
         retry: async () => {
            // Gone once the run's directories were removed.
            if (await removeContents(dirs.staging, { missingOk: true })) {
               await makeStagingDirs(dirs.staging);
            }
         },
      });
      throw new WorkDirUnsafeError(
         "A pull's staging could not be emptied",
         "ingest-staging-unreadable",
      );
   }
}

/** Removes the run's directories; while one cannot be removed no later child runs, and this call does not throw. */
export async function removeRunDirs(dirs: RunDirs): Promise<void> {
   await closure.alone(() =>
      Promise.all(
         [dirs.staging, dirs.host].map((dir) =>
            removeTree(dir).catch((error) =>
               closure.close({
                  what: "A pull run directory could not be removed",
                  entry: path.basename(dir),
                  error,
                  retry: () => removeTree(dir),
               }),
            ),
         ),
      ),
   );
}

/** A directory that is a symlink is not one the child staged in; any other error of the file system, whose message quotes the path, is an object that cannot be taken, a full disk included. */
function refuseUnreachable(error: unknown): never {
   const code = (error as NodeJS.ErrnoException).code;
   if (code === "ELOOP" || code === "ENOTDIR") {
      throw new StagedObjectError("A staged object cannot be reached");
   }
   if (code === undefined) throw error;
   logger.warn("A staged object cannot be taken", { code });
   throw new StagedObjectError(
      "A staged object cannot be taken",
      "ingest-staging-unreadable",
   );
}

const CHANGED = "A staged object changed while it was claimed";

const overLimit = () =>
   new StagedObjectError(
      "A staged object is over the run's staging limit",
      "ingest-staging-full",
   );

/** Removes what a refused claim left in the host's directory. What stays there could lead a later claim out of it, so a failure closes the work directory and ends the run. */
async function discardClaim(destination: string, dirs: RunDirs): Promise<void> {
   try {
      await removeEntry(destination);
   } catch (error) {
      const what = "A refused staged object could not be removed";
      closure.close({
         what,
         entry: path.basename(dirs.host),
         error,
         retry: () => removeEntry(destination),
      });
      throw new WorkDirUnsafeError(what, "ingest-staging-unreadable");
   }
}

/**
 * Takes a staged object into the host's directory and checks it there. A child that runs as another user (the file is not the host's own) may keep a writable descriptor on what it staged, so the host copies the bytes and removes the original; a child that runs as Publisher's user is moved by rename and not claimed to be held back. An object over `maxBytes`, what the run has left, is refused before a byte is copied, and a copy never passes the size measured here. `hostUid` is the host's own uid. Returns the new path, and the bytes the object occupies.
 */
export async function claimStagedObject(
   objectPath: string,
   dirs: RunDirs,
   {
      maxBytes,
      hostUid = process.getuid?.(),
   }: { maxBytes: number; hostUid?: number },
): Promise<{ path: string; bytes: number }> {
   const relative = path.relative(dirs.out, path.resolve(objectPath));
   if (
      relative === "" ||
      relative === ".." ||
      relative.startsWith(`..${path.sep}`) ||
      path.isAbsolute(relative)
   ) {
      throw new StagedObjectError(
         "A staged object lies outside its out directory",
      );
   }
   // DuckDB would read each file such a path matches, not the one checked here.
   if (/[*?[\]{}]/.test(relative)) {
      throw new StagedObjectError("A staged object's name is a pattern");
   }
   const segments = relative.split(path.sep);
   const name = segments.pop()!;
   const destination = path.join(dirs.host, relative);
   // From the run's own directory, not `out/`: `O_NOFOLLOW` covers only a path's last name.
   let directory = await fs
      .open(dirs.staging, DIRECTORY_FLAGS)
      .catch(refuseUnreachable);
   let measured: BigIntStats;
   let copied = false;
   try {
      // One descriptor at a time, so a directory swapped for a symlink mid-walk is not followed.
      let at = dirs.staging;
      for (const segment of [path.basename(dirs.out), ...segments]) {
         const next = await fs.open(
            path.join(through(directory, at), segment),
            DIRECTORY_FLAGS,
         );
         at = path.join(at, segment);
         await directory.close();
         directory = next;
      }
      const source = path.join(through(directory, at), name);
      measured = await fs.lstat(source, { bigint: true });
      if (!measured.isFile()) {
         throw new StagedObjectError("A staged object is not a regular file");
      }
      // A second name can be a file of the host's own, whose owner would pick the move below.
      if (measured.nlink !== 1n) {
         throw new StagedObjectError("A staged object has other links");
      }
      if (occupied(measured) > maxBytes) {
         throw overLimit();
      }
      await fs.mkdir(path.dirname(destination), {
         recursive: true,
         mode: HOST_MODE,
      });
      if (await fs.lstat(destination).catch(() => undefined)) {
         throw new StagedObjectError("A staged object was already claimed");
      }
      if (hostUid !== undefined && Number(measured.uid) !== hostUid) {
         await copyStagedObject(source, destination, {
            dev: measured.dev,
            ino: measured.ino,
            size: Number(measured.size),
         });
         copied = true;
         await fs.unlink(source);
         return { path: destination, bytes: occupied(measured) };
      }
      await fs.rename(source, destination);
   } catch (error) {
      if (copied) await discardClaim(destination, dirs);
      if (error instanceof StagedObjectError) throw error;
      const code = (error as NodeJS.ErrnoException).code;
      if (code === "EEXIST") {
         throw new StagedObjectError("A staged object was already claimed");
      }
      if (code === "EXDEV") {
         logger.warn("A staged object cannot be claimed", {
            cause: "EXDEV: staging and host are on different filesystems",
         });
         throw new WorkDirUnsafeError(
            "The staging and host directories are on different filesystems",
         );
      }
      refuseUnreachable(error);
   } finally {
      await directory.close();
   }
   // The move carries whatever had the name by then: a link, a directory, another file, or more bytes than were measured; and a hardlink is a second name the child keeps for the contents.
   try {
      const handle = await openRegularFile(destination);
      try {
         const moved = await handle.stat({ bigint: true });
         if (moved.nlink !== 1n) {
            throw new StagedObjectError("A staged object has other links");
         }
         if (occupied(moved) > maxBytes) throw overLimit();
         // Not its blocks: a file system may settle those after the last write.
         if (
            moved.dev !== measured.dev ||
            moved.ino !== measured.ino ||
            moved.size !== measured.size
         ) {
            throw new StagedObjectError(CHANGED);
         }
         return { path: destination, bytes: occupied(moved) };
      } finally {
         await handle.close();
      }
   } catch (error) {
      await discardClaim(destination, dirs);
      if (error instanceof StagedObjectError) throw error;
      refuseUnreachable(error);
   }
}

/** A byte copy through the handle it opened, bounded by the size the caller measured, so a path swapped afterwards is not followed and a file the child keeps writing cannot fill the host's disk; `wx` refuses a name already there. */
async function copyStagedObject(
   source: string,
   destination: string,
   measured: MeasuredFile,
): Promise<void> {
   const original = await openRegularFile(source);
   try {
      await copyBoundedFile(original, destination, measured, {
         flags: "wx",
         mode: 0o600,
      });
   } catch (error) {
      if (error instanceof SourceChangedError) {
         throw new StagedObjectError(CHANGED);
      }
      throw error;
   } finally {
      await original.close();
   }
}

/** Whether another running server is using the run directory `child`: Publisher's own, named for a process {@link ownerAlive} says still holds it. */
async function inUseByLiveProcess(
   name: string,
   child: string | Buffer,
   startedAtMs: number,
): Promise<boolean> {
   const owner = RUN_LEAF.exec(name)?.[1];
   if (owner === undefined) return false;
   const stat = await fs.lstat(child).catch(() => undefined);
   if (!stat?.isDirectory() || stat.uid !== process.getuid?.()) return false;
   return ownerAlive(Number(owner), () => stat.mtimeMs, startedAtMs);
}

/** Whether `child` in the sticky staging root belongs to another user, whose removal Publisher cannot do: the supervisor wipes what the child made there before the next one runs. */
async function leftToSupervisor(
   error: unknown,
   child: string | Buffer,
): Promise<boolean> {
   const code = (error as NodeJS.ErrnoException).code;
   if (code !== "EPERM" && code !== "EACCES") return false;
   const uid = process.getuid?.();
   const stat = await fs.lstat(child).catch(() => undefined);
   return uid !== undefined && stat !== undefined && stat.uid !== uid;
}

/** Removes what an earlier process left in the two subtrees, except the run directories of a live process: all of staging, and in host only the names a run makes (anything else is left and logged). Throws, retryable, when one of them could not be removed. */
async function sweepWorkDir(): Promise<void> {
   const root = path.resolve(settings.get("dlt.workDir"));
   const startedAtMs = Date.now() - process.uptime() * 1000;
   let clean = true;
   let removed = 0;
   const failed = (error: unknown, subtree: string, name?: string) => {
      clean = false;
      logger.warn("Failed to remove a stale pull work directory", {
         code: errorCodeOf(error),
         subtree,
         // Any other name in staging is the child's text.
         ...(name !== undefined && RUN_LEAF.test(name) && { entry: name }),
      });
   };
   for (const subtree of ["staging", "host"]) {
      try {
         // Entry by entry through removeTree, so one that fails does not keep the others.
         const handle = await fs.open(
            path.join(root, subtree),
            DIRECTORY_FLAGS,
         );
         try {
            const via = through(handle, path.join(root, subtree));
            for (const bytes of await namesIn(via)) {
               const child = entryOf(via, bytes);
               const name = bytes.toString();
               // The child can write into staging, so nothing in it is the operator's.
               if (subtree !== "staging" && !RUN_LEAF.test(name)) {
                  logger.warn(
                     "A pull work directory holds an entry that is not a run directory; it is left in place",
                     { subtree, entry: name },
                  );
                  continue;
               }
               try {
                  if (await inUseByLiveProcess(name, child, startedAtMs)) {
                     logger.info(
                        "A pull run directory belongs to a running process; it is left in place",
                        { subtree },
                     );
                     continue;
                  }
                  await removeEntry(child);
                  removed += 1;
               } catch (error) {
                  if (
                     subtree === "staging" &&
                     (await leftToSupervisor(error, child))
                  ) {
                     logger.info(
                        "An entry the child made in the staging root is left to the supervisor",
                        { code: errorCodeOf(error) },
                     );
                     continue;
                  }
                  failed(error, subtree, name);
               }
            }
         } finally {
            await handle.close();
         }
      } catch (error) {
         failed(error, subtree);
      }
   }
   if (removed > 0) {
      logger.info("Removed stale pull work directory entries", { removed });
   }
   if (!clean) {
      throw new WorkDirUnsafeError(
         "The pull work directory could not be swept",
         "ingest-staging-unreadable",
      );
   }
}

/** At startup: holds every child until `storeHeld` says that this server holds its store, so that a server waiting to take over removes nothing of the one still running; then creates and checks the work directory and sweeps the run directories an earlier process left. A failed check or sweep is logged and holds every child until a retry succeeds, never the boot; without the store nothing is touched and no child runs. With no `dlt.command` set nothing is made, but the rows a crashed run staged are still removed. */
export async function prepareWorkDir(
   storeHeld: Promise<boolean>,
): Promise<void> {
   let held = false;
   closure.startWith({
      what: "The pull work directory could not be prepared",
      error: undefined,
      retry: async () => {
         if (!held) {
            throw new WorkDirUnsafeError(
               "This server does not hold its store",
               "ingest-staging-unreadable",
            );
         }
         if ((settings.get("dlt.command") ?? []).length === 0) {
            const root = path.resolve(settings.get("dlt.workDir"));
            if (!(await fs.lstat(root).catch(() => undefined))) return;
         }
         await ensureWorkDirs();
         await sweepWorkDir();
      },
      codeOf: (failure) =>
         failure instanceof WorkDirUnsafeError
            ? failure.code
            : "ingest-child-unavailable",
   });
   held = await storeHeld;
   // Logged where it failed; the next run tries again.
   if (held) await reopenWorkDir().catch(() => undefined);
}

/** A regular file's weight: its blocks of 512 or its apparent size if larger, so a sparse file counts as its copy will; anything else (a directory, a link) weighs its blocks. */
const occupied = (stats: Stats | BigIntStats) => {
   const blocks = Number(stats.blocks) * 512;
   return stats.isFile() ? Math.max(blocks, Number(stats.size)) : blocks;
};

/** A staging tree too deep, with too many entries, or with a name that is not UTF-8, to sum; its caller fails closed, as for a byte overflow. */
export class StagingTreeTooLargeError extends Error {}

/** The most entries a staging walk accepts: empty files weigh no blocks but each takes an inode. It bounds what a run may keep, not the walk's memory: a directory's names are read whole before the first is counted. */
const MAX_STAGING_ENTRIES = 100_000;

/** What everything under `dir` occupies (as `occupied` counts a file), directories' own blocks and the files the child never listed included; no symlink is followed at any level. */
export async function directoryBytes(
   dir: string,
   maxEntries: number = MAX_STAGING_ENTRIES,
): Promise<number> {
   const seen = { entries: 0 };
   const walk = async (at: string, depth: number): Promise<number> => {
      const handle = await fs.open(at, DIRECTORY_FLAGS);
      try {
         let total = occupied(await handle.stat());
         const via = through(handle, at);
         for await (const entry of await fs.opendir(via)) {
            if (++seen.entries > maxEntries)
               throw new StagingTreeTooLargeError();
            // The decoder's stand-in for bytes that are not UTF-8: the entry cannot be reached by this name.
            if (entry.name.includes("\ufffd"))
               throw new StagingTreeTooLargeError();
            const child = path.join(via, entry.name);
            try {
               if (entry.isDirectory()) {
                  if (depth >= MAX_OPEN_DEPTH) {
                     throw new StagingTreeTooLargeError();
                  }
                  total += await walk(child, depth + 1);
               } else {
                  total += occupied(await fs.lstat(child));
               }
            } catch (error) {
               // An entry the child removed meanwhile is not there to count.
               if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                  throw error;
               }
            }
         }
         return total;
      } finally {
         await handle.close();
      }
   };
   return walk(dir, 0);
}

/** Takes what one completed range staged ({@link claimStagedObject}), unless the run now holds more than `maxBytes` in its two directories: a child that ignored its own bound. Returns the new paths, in order. */
export async function claimStagedObjects(
   objects: readonly string[],
   dirs: RunDirs,
   maxBytes: number,
): Promise<string[]> {
   let inHost: number;
   let held: number;
   try {
      inHost = await directoryBytes(dirs.host);
      held = inHost + (await directoryBytes(dirs.staging));
   } catch (error) {
      if (!(error instanceof StagingTreeTooLargeError)) {
         return refuseUnreachable(error);
      }
      inHost = held = Infinity;
   }
   if (held > maxBytes) {
      throw new StagedObjectError(
         "The run holds more than it may stage",
         "ingest-staging-full",
      );
   }
   const claimed: string[] = [];
   // Each claim takes from what the host may still hold, so a file the child grows after the walk is not copied past the bound.
   let left = maxBytes - inHost;
   for (const object of objects) {
      const taken = await claimStagedObject(object, dirs, { maxBytes: left });
      left -= taken.bytes;
      claimed.push(taken.path);
   }
   return claimed;
}
