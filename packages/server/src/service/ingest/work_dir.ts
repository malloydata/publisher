// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A sync run's directories under `dlt.workDir`: the child's staging and the host's own, and the checks and moves that keep the child out of the host's files.

import crypto from "crypto";
import { constants, type Stats } from "fs";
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
import { SYNC_NAME } from "../syncs/sync_names";

// Sticky, so a group member cannot rename or delete a run directory the host owns.
const STAGING_MODE = 0o3770;
const RUN_STAGING_MODE = 0o2770;
const HOST_MODE = 0o700;
const ROOT_MODE = 0o755;
const DIRECTORY_FLAGS =
   constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;

/** The directories of one (run, sync), under `dlt.workDir`. */
export interface RunDirs {
   /** The child's: `RunInput.staging.dir`, holding `dlt/` (its own working files) and `out/` (what it stages), both made here. */
   staging: string;
   /** `<staging>/out`: the only place the host collects staged objects from. */
   out: string;
   /** The host's alone: staged objects are moved here before they are read. */
   host: string;
}

/** The work directory is not safe to run a child in; the build fails `ingest-child-unavailable`. */
export class WorkDirUnsafeError extends Error {
   readonly code = "ingest-child-unavailable";
}

/** A staged object cannot be taken, and its range fails: `ingest-path-outside-staging` when it is not a regular file of its own inside its run's staging directory, `ingest-staging-unreadable` (a rerun stages it again) when it is missing or the file system refuses it. The message never holds the path, which is the child's text. */
export class StagedObjectError extends Error {
   constructor(
      message: string,
      readonly code:
         | "ingest-path-outside-staging"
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
   if (!(await handle.stat()).isFile()) {
      await handle.close();
      throw new StagedObjectError("A staged object is not a regular file");
   }
   return handle;
}

/** Where to read a directory held open: its descriptor on Linux, so a path swapped afterwards is not followed; elsewhere only dlt.command runs (assertSyncConfig), as Publisher's own user, so the path is safe. */
function through(handle: FileHandle, path_: string): string {
   return process.platform === "linux" ? `/proc/self/fd/${handle.fd}` : path_;
}

/** How many directory levels a removal holds open at once; anything deeper is left and reported. */
const MAX_REMOVE_DEPTH = 32;

/**
 * Empties `dir` without following a symlink at any level, removing what it can
 * and throwing the first failure. Returns false when `missingOk` and `dir` is
 * gone; an entry that vanishes below it is a failure.
 */
async function removeContents(
   dir: string,
   { depth = 0, missingOk = false } = {},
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
   let failure: unknown;
   try {
      const via = through(handle, dir);
      for (const entry of await fs.readdir(via, { withFileTypes: true })) {
         const child = path.join(via, entry.name);
         try {
            if (entry.isDirectory()) {
               if (depth >= MAX_REMOVE_DEPTH) {
                  throw Object.assign(
                     new Error("A sync work tree is deeper than it is removed"),
                     { code: "ETOODEEP" },
                  );
               }
               await removeContents(child, { depth: depth + 1 });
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
   } finally {
      await handle.close();
   }
   if (failure) throw failure;
   return true;
}

/** Removes `dir` and everything in it; a `dir` that is already gone is not an error. */
async function removeTree(dir: string): Promise<void> {
   if (await removeContents(dir, { missingOk: true })) await fs.rmdir(dir);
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
      logger.warn(`A sync work directory ${reason}; syncs will not run`, {
         dir,
         mode: mode.toString(8),
      });
      throw new WorkDirUnsafeError(
         `The sync work directory ${dir} ${reason} (mode ${mode.toString(8)})`,
      );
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
   // A root made here gets a known mode; one that was already there is the operator's.
   if ((await fs.mkdir(root, { recursive: true })) !== undefined) {
      await chmodDirectory(root, ROOT_MODE);
   }
   // On a runner the root and staging are not owned by Publisher's UID, so only their modes are held to account.
   refuseUnsafe(
      root,
      await fs.stat(root),
      writableByOthers,
      "is writable by its group or others",
   );
   for (const [name, mode] of [
      ["staging", STAGING_MODE],
      ["host", HOST_MODE],
   ] as const) {
      try {
         await fs.mkdir(roots[name], { mode });
         // mkdir's mode neither keeps setgid or sticky nor escapes the umask.
         await chmodDirectory(roots[name], mode);
      } catch (error) {
         if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      }
   }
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

/** Whether a failed cleanup has closed the work directory: a run's directories could not be removed, so the next child could reach what is left. Reopened only by a startup that sweeps clean. */
class WorkDirClosure {
   #reason: string | undefined;

   close(what: string, error: unknown): void {
      this.#reason = `${what}; no sync child runs in this process until it restarts`;
      logger.warn(this.#reason, { code: errorCodeOf(error) });
   }

   reopen(): void {
      this.#reason = undefined;
   }

   assertOpen(): void {
      if (this.#reason) throw new WorkDirUnsafeError(this.#reason);
   }
}

const closure = new WorkDirClosure();

const failClosed = (what: string, error: unknown) => closure.close(what, error);

/** Throws while a failed cleanup has closed the work directory for this process. */
export function assertWorkDirOpen(): void {
   closure.assertOpen();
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

/** The name `createRunDirs` gives a run's directory in each subtree: `<run>-<sync>-<pid>-<16 hex>`; the pid says whose it is to a later sweep. */
const RUN_LEAF = new RegExp(
   `^[A-Za-z0-9_-]{0,64}-(?:${SYNC_NAME.source.slice(1, -1)})-(\\d{1,10})-[0-9a-f]{16}$`,
);

/** The two directories the child works in, made by Publisher so the child's names are never the ones that decide where it writes. */
async function makeStagingDirs(
   staging: string,
   made?: string[],
): Promise<void> {
   await makeExclusive(path.join(staging, "dlt"), RUN_STAGING_MODE, made);
   await makeExclusive(path.join(staging, "out"), RUN_STAGING_MODE, made);
}

/**
 * Creates every (run, sync) directory of a run before its first RunInput is
 * sent. The child can create entries beside them in the sticky `staging`, so a
 * name is random and an existing one fails the call.
 */
export async function createRunDirs(
   runId: string,
   syncNames: readonly string[],
): Promise<RunDirs[]> {
   for (const name of syncNames) {
      if (!SYNC_NAME.test(name)) {
         throw new Error("A sync name must match the sync name rule");
      }
   }
   assertWorkDirOpen();
   const roots = await ensureWorkDirs();
   const prefix = runId.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 64);
   const made: string[] = [];
   try {
      const runs: RunDirs[] = [];
      for (const name of syncNames) {
         // Unpredictable, so the child cannot pre-create the names of runs to come.
         const leaf = `${prefix}-${name}-${process.pid}-${crypto.randomBytes(8).toString("hex")}`;
         const dirs = {
            staging: path.join(roots.staging, leaf),
            out: path.join(roots.staging, leaf, "out"),
            host: path.join(roots.host, leaf),
         };
         await makeExclusive(dirs.host, HOST_MODE, made);
         await makeExclusive(dirs.staging, RUN_STAGING_MODE, made);
         await makeStagingDirs(dirs.staging, made);
         runs.push(dirs);
      }
      return runs;
   } catch (error) {
      // Only what this call made, innermost first: an entry it found is not its to remove, and a removal that fails must not hide `error`.
      for (const dir of made.reverse()) {
         await removeTree(dir).catch((rollback) =>
            failClosed("A sync run directory could not be removed", rollback),
         );
      }
      throw error;
   }
}

/**
 * Empties a run's staging between two children, inside the transport's gate, so
 * the next child (another sync's, the same uid) reaches nothing this one left.
 * `dlt/` and `out/` are made again; a failure stops every later child.
 */
export async function emptyStaging(dirs: RunDirs): Promise<void> {
   try {
      // Opened without following a link, so a swapped path fails here.
      await removeContents(dirs.staging);
      await makeStagingDirs(dirs.staging);
   } catch (error) {
      failClosed("A sync's staging directory could not be emptied", error);
      throw new WorkDirUnsafeError("A sync's staging could not be emptied");
   }
}

/** Removes the run's directories; one that cannot be removed stops every later child, not this call. */
export async function removeRunDirs(dirs: RunDirs): Promise<void> {
   const results = await Promise.allSettled([
      removeTree(dirs.staging),
      removeTree(dirs.host),
   ]);
   const failed = results.find((result) => result.status === "rejected");
   if (failed)
      failClosed("A sync run directory could not be removed", failed.reason);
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

/**
 * Takes a staged object into the host's directory and checks it there. A child that runs as another user (the file is not the host's own) may keep a writable descriptor on what it staged, so the host copies the bytes and removes the original; a child that runs as Publisher's user is moved by rename and not claimed to be held back. It sets no limit on bytes: the caller adds each claimed object to the run's own sum. `hostUid` is the host's own uid. Returns the new path.
 */
export async function claimStagedObject(
   objectPath: string,
   dirs: RunDirs,
   { hostUid = process.getuid?.() }: { hostUid?: number } = {},
): Promise<string> {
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
   const segments = relative.split(path.sep);
   const name = segments.pop()!;
   const destination = path.join(dirs.host, relative);
   // From the run's own directory, not `out/`: `O_NOFOLLOW` covers only a path's last name.
   let directory = await fs
      .open(dirs.staging, DIRECTORY_FLAGS)
      .catch(refuseUnreachable);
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
      const stat = await fs.lstat(source);
      if (!stat.isFile()) {
         throw new StagedObjectError("A staged object is not a regular file");
      }
      await fs.mkdir(path.dirname(destination), {
         recursive: true,
         mode: HOST_MODE,
      });
      if (await fs.lstat(destination).catch(() => undefined)) {
         throw new StagedObjectError("A staged object was already claimed");
      }
      if (hostUid !== undefined && stat.uid !== hostUid) {
         await copyStagedObject(source, destination, stat);
         copied = true;
         await fs.unlink(source);
         return destination;
      }
      await fs.rename(source, destination);
   } catch (error) {
      if (copied) await fs.unlink(destination).catch(() => undefined);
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
   // The move can carry a symlink swapped in after the check, and a hardlink is a second name the child keeps for the contents.
   try {
      const handle = await openRegularFile(destination);
      try {
         if ((await handle.stat()).nlink !== 1) {
            throw new StagedObjectError("A staged object has other links");
         }
      } finally {
         await handle.close();
      }
   } catch (error) {
      await fs.unlink(destination).catch(() => undefined);
      if (error instanceof StagedObjectError) throw error;
      refuseUnreachable(error);
   }
   return destination;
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
         throw new StagedObjectError(
            "A staged object changed while it was claimed",
         );
      }
      throw error;
   } finally {
      await original.close();
   }
}

/** Whether another running server is using the run directory `child`: Publisher's own, named for a process {@link ownerAlive} says still holds it. */
async function inUseByLiveProcess(
   name: string,
   child: string,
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
   child: string,
): Promise<boolean> {
   const code = (error as NodeJS.ErrnoException).code;
   if (code !== "EPERM" && code !== "EACCES") return false;
   const uid = process.getuid?.();
   const stat = await fs.lstat(child).catch(() => undefined);
   return uid !== undefined && stat !== undefined && stat.uid !== uid;
}

/** Removes what an earlier process left in the two subtrees, except the run directories of a live process: all of staging, and in host only the names a run makes (anything else is left and logged). Whether the subtrees are clean. */
async function sweepWorkDir(): Promise<boolean> {
   const root = path.resolve(settings.get("dlt.workDir"));
   const startedAtMs = Date.now() - process.uptime() * 1000;
   let clean = true;
   let removed = 0;
   const failed = (error: unknown) => {
      clean = false;
      logger.warn("Failed to remove a stale sync work directory", {
         code: errorCodeOf(error),
      });
   };
   for (const subtree of ["staging", "host"]) {
      try {
         // Entry by entry through removeTree, so a crashed run's tree has the depth budget run cleanup has.
         const handle = await fs.open(
            path.join(root, subtree),
            DIRECTORY_FLAGS,
         );
         try {
            const via = through(handle, path.join(root, subtree));
            for (const entry of await fs.readdir(via, {
               withFileTypes: true,
            })) {
               // The child can write into staging, so nothing in it is the operator's.
               if (subtree !== "staging" && !RUN_LEAF.test(entry.name)) {
                  clean = false;
                  logger.warn(
                     "A sync work directory holds an entry that is not a run directory; it is left in place",
                     { subtree, entry: entry.name },
                  );
                  continue;
               }
               const child = path.join(via, entry.name);
               try {
                  if (
                     await inUseByLiveProcess(entry.name, child, startedAtMs)
                  ) {
                     logger.info(
                        "A sync run directory belongs to a running process; it is left in place",
                        { subtree },
                     );
                     continue;
                  }
                  if (entry.isDirectory()) await removeTree(child);
                  else await fs.unlink(child);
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
                  failed(error);
               }
            }
         } finally {
            await handle.close();
         }
      } catch (error) {
         failed(error);
      }
   }
   if (removed > 0) {
      logger.info("Removed stale sync work directory entries", { removed });
   }
   return clean;
}

/** At startup with a transport set: creates and checks the work directory, then sweeps the run directories an earlier process left (a failed check or sweep is logged and stops every child, never the boot). */
export async function prepareWorkDir(): Promise<void> {
   if ((settings.get("dlt.command") ?? []).length === 0) return;
   closure.reopen();
   try {
      await ensureWorkDirs();
   } catch (error) {
      if (!(error instanceof WorkDirUnsafeError)) {
         logger.warn("The sync work directory could not be prepared", {
            code: errorCodeOf(error),
         });
      }
      failClosed("The sync work directory could not be prepared", error);
      return;
   }
   if (!(await sweepWorkDir())) {
      failClosed("The sync work directory could not be swept", undefined);
   }
}

/** A regular file's weight: its blocks of 512 or its apparent size if larger, so a sparse file counts as its copy will; anything else (a directory, a link) weighs its blocks. */
const occupied = (stats: Stats) =>
   stats.isFile()
      ? Math.max(stats.blocks * 512, stats.size)
      : stats.blocks * 512;

/** What the files occupy: the larger of their blocks and their apparent size, so a sparse file counts what its copy will write; a file that is not a regular file throws. */
export async function stagedBytes(files: readonly string[]): Promise<number> {
   const sizes = await Promise.all(
      files.map(async (file) => {
         const handle = await openRegularFile(file);
         try {
            return occupied(await handle.stat());
         } finally {
            await handle.close();
         }
      }),
   );
   return sizes.reduce((total, size) => total + size, 0);
}

/** A staging tree too deep or with too many entries to sum; its caller fails closed, as for a byte overflow. */
export class StagingTreeTooLargeError extends Error {}

/** The most entries a staging walk accepts: empty files weigh no blocks but each takes an inode, and a walk must not be made to list millions. */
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
            const child = path.join(via, entry.name);
            try {
               if (entry.isDirectory()) {
                  if (depth >= MAX_REMOVE_DEPTH) {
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
