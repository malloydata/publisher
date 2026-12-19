// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A sync run's directories under `sync.workDir`: the sources copy, the child's staging, and the host's own, and the checks and moves that keep the child out of the host's files.

import crypto from "crypto";
import { constants } from "fs";
import fs, { type FileHandle } from "fs/promises";
import path from "path";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { stepsOutside } from "../../path_safety";
import { settings } from "../../settings";
import { SYNC_NAME, SYNC_SOURCE_FILE } from "../sync_names";
import { SOURCE_UNAVAILABLE_MESSAGES } from "./child_protocol";

const SOURCES_MODE = 0o2750;
// Sticky, so a group member cannot rename or delete a run directory the host owns.
const STAGING_MODE = 0o3770;
const RUN_STAGING_MODE = 0o2770;
const HOST_MODE = 0o700;
const ROOT_MODE = 0o755;
const DIRECTORY_FLAGS =
   constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;

/** The directories of one (run, sync), under `sync.workDir`. */
export interface RunDirs {
   /** Written by the host, read-only to the child: `RunInput.sources.dir`. */
   sources: string;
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

/** `sync.sourcesDir` holds or lies in the server root or `sync.workDir`: what the startup sweep empties may be the operator's. */
class SourcesOverlapError extends WorkDirUnsafeError {}

/** A staged object is not a regular file inside its run's staging directory; the range fails `ingest-path-outside-staging`. */
export class StagedObjectError extends Error {
   readonly code = "ingest-path-outside-staging";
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

/** Why an entry of the sources tree, or a directory above it, may not hold code Publisher runs: its group or others can write it, or Publisher's own user owns it. A link's own mode is meaningless, so only its owner counts. */
function untrusted(stat: {
   mode: number;
   uid: number;
   isSymbolicLink(): boolean;
}): string | undefined {
   const uid = process.getuid?.();
   return !stat.isSymbolicLink() && writableByOthers(stat.mode)
      ? "is writable by its group or others"
      : uid !== undefined && stat.uid === uid
        ? "is owned by Publisher's user"
        : undefined;
}

/**
 * Opens an entry without following a symlink and without blocking on a FIFO,
 * and refuses anything but a regular file (or, with `directory`, a directory).
 * With `trusted` the descriptor itself is checked (`untrusted`), so a swap
 * after a listing cannot pass. `refuse` makes the error for a refusal; a
 * staged object's by default.
 */
async function openRegularFile(
   file: string,
   options: {
      directory?: boolean;
      trusted?: boolean;
      refuse?: (why: string) => Error;
   } = {},
): Promise<FileHandle> {
   const refuse =
      options.refuse ??
      ((why: string) => new StagedObjectError(`A staged object ${why}`));
   let handle: FileHandle;
   try {
      handle = await fs.open(
         file,
         constants.O_RDONLY |
            constants.O_NOFOLLOW |
            (options.directory ? constants.O_DIRECTORY : constants.O_NONBLOCK),
      );
   } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ELOOP") {
         throw refuse("is a symbolic link");
      }
      if (options.trusted) throw refuse("cannot be opened");
      throw error;
   }
   const stat = await handle.stat();
   const reason = !(options.directory ? stat.isDirectory() : stat.isFile())
      ? `is not a regular ${options.directory ? "directory" : "file"}`
      : options.trusted
        ? untrusted(stat)
        : undefined;
   if (reason) {
      await handle.close();
      throw refuse(reason);
   }
   return handle;
}

/** Where to read a directory held open: its descriptor on Linux, so a path swapped afterwards is not followed; elsewhere only sync.command runs (assertSyncConfig), as Publisher's own user, so the path is safe. */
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

/** Creates the work directory's subtrees if missing, then checks the root and each of them, created or not. */
async function ensureWorkDirs(): Promise<{
   sources: string;
   staging: string;
   host: string;
}> {
   const root = path.resolve(settings.get("sync.workDir"));
   const roots = {
      sources: path.join(root, "sources"),
      staging: path.join(root, "staging"),
      host: path.join(root, "host"),
   };
   // A root made here gets a known mode; one that was already there is the operator's.
   if ((await fs.mkdir(root, { recursive: true })) !== undefined) {
      await chmodDirectory(root, ROOT_MODE);
   }
   for (const [name, mode] of [
      ["sources", SOURCES_MODE],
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
   const [rootStat, sourcesStat, stagingStat, hostStat] = await Promise.all([
      fs.stat(root),
      fs.lstat(roots.sources),
      fs.lstat(roots.staging),
      fs.lstat(roots.host),
   ]);
   const uid = process.getuid?.();
   // On a runner the owner of the first three is not Publisher's UID, so only their modes are held to account.
   const checks = [
      [root, rootStat, writableByOthers, "is writable by its group or others"],
      [
         roots.sources,
         sourcesStat,
         writableByOthers,
         "is writable by its group or others",
      ],
      [
         roots.staging,
         stagingStat,
         (m: number) => (m & 0o1020) !== 0o1020 || (m & 0o002) !== 0,
         "is not group-writable and sticky, or is writable by others",
      ],
      [
         roots.host,
         hostStat,
         (m: number) =>
            m !== HOST_MODE || (uid !== undefined && hostStat.uid !== uid),
         "is not mode 700 and owned by Publisher's user",
      ],
   ] as const;
   for (const [dir, stat, bad, why] of checks) {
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

/** The name `createRunDirs` gives a run's directory in each subtree: `<run>-<sync>-<16 hex>`. */
const RUN_LEAF = /^[A-Za-z0-9_-]{0,64}-[a-z][a-z0-9_]{0,62}-[0-9a-f]{16}$/;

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
         const leaf = `${prefix}-${name}-${crypto.randomBytes(8).toString("hex")}`;
         const dirs = {
            sources: path.join(roots.sources, leaf),
            staging: path.join(roots.staging, leaf),
            out: path.join(roots.staging, leaf, "out"),
            host: path.join(roots.host, leaf),
         };
         await makeExclusive(dirs.sources, SOURCES_MODE, made);
         await makeExclusive(dirs.host, HOST_MODE, made);
         await makeExclusive(dirs.staging, RUN_STAGING_MODE, made);
         await makeStagingDirs(dirs.staging, made);
         runs.push(dirs);
      }
      return runs;
   } catch (error) {
      // Only what this call made: an entry it found is not its to remove.
      await Promise.all(made.map((dir) => removeTree(dir)));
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
      removeTree(dirs.sources),
      removeTree(dirs.staging),
      removeTree(dirs.host),
   ]);
   const failed = results.find((result) => result.status === "rejected");
   if (failed)
      failClosed("A sync run directory could not be removed", failed.reason);
}

const COPY_CHUNK_BYTES = 1024 * 1024;

/**
 * Takes a staged object into the host's directory and checks it there. A child that runs as another user (the file is not the host's own) may keep a writable descriptor on what it staged, so the host copies the bytes and removes the original; a child that runs as Publisher's user is moved by rename and not claimed to be held back. `hostUid` is the host's own uid. Returns the new path.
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
   let directory = await fs.open(dirs.out, DIRECTORY_FLAGS);
   let copied = false;
   try {
      // One descriptor at a time, so a directory swapped for a symlink mid-walk is not followed.
      let at = dirs.out;
      for (const segment of segments) {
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
         await copyStagedObject(source, destination);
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
      // A directory that is a symlink, or an object that is gone: not a file the child staged.
      if (code === "ELOOP" || code === "ENOTDIR" || code === "ENOENT") {
         throw new StagedObjectError("A staged object cannot be reached");
      }
      throw error;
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
      throw new StagedObjectError("A staged object is not a regular file");
   }
   return destination;
}

/** A byte copy through the handle it opened, so a path swapped afterwards is not followed; `wx` refuses a name already there. */
async function copyStagedObject(
   source: string,
   destination: string,
): Promise<void> {
   const original = await openRegularFile(source);
   try {
      const copy = await fs.open(destination, "wx", 0o600);
      try {
         const buffer = Buffer.allocUnsafe(COPY_CHUNK_BYTES);
         for (;;) {
            const { bytesRead } = await original.read(
               buffer,
               0,
               buffer.length,
               null,
            );
            if (bytesRead === 0) break;
            // A write may take less than it is given.
            for (let written = 0; written < bytesRead; ) {
               const { bytesWritten } = await copy.write(
                  buffer,
                  written,
                  bytesRead - written,
               );
               written += bytesWritten;
            }
         }
      } catch (error) {
         await fs.unlink(destination).catch(() => undefined);
         throw error;
      } finally {
         await copy.close();
      }
   } finally {
      await original.close();
   }
}

/** Removes what an earlier process left in the three subtrees: all of staging, and in sources and host only the names a run makes (anything else is left and logged). Whether the subtrees are clean. */
async function sweepWorkDir(): Promise<boolean> {
   const root = path.resolve(settings.get("sync.workDir"));
   let clean = true;
   let removed = 0;
   const failed = (error: unknown) => {
      clean = false;
      logger.warn("Failed to remove a stale sync work directory", {
         code: errorCodeOf(error),
      });
   };
   for (const subtree of ["sources", "staging", "host"]) {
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
                  if (entry.isDirectory()) await removeTree(child);
                  else await fs.unlink(child);
                  removed += 1;
               } catch (error) {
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

/** A stored file source cannot be read: `sync.sourcesDir` is unset, or holds no such file; the run fails `ingest-source-unavailable`, never the boot or a load. */
export class SourceUnavailableError extends Error {
   readonly code = "ingest-source-unavailable";
}

/** The real path of `dir`, or its resolved one while it does not exist. */
async function realOrResolved(dir: string): Promise<string> {
   return fs.realpath(dir).catch(() => path.resolve(dir));
}

/** A sources entry the run refuses, named by its path relative to `sync.sourcesDir` and never by its contents; logged here, since the run's failure carries fixed text. */
function refusedEntry(relative: string, why: string): WorkDirUnsafeError {
   logger.warn(`A sync source entry ${why}; the sync's run fails`, {
      entry: relative === "" ? "." : relative,
   });
   return new WorkDirUnsafeError(
      `The sync source ${relative === "" ? "." : relative} ${why}`,
   );
}

/** `openRegularFile` for an entry of the sources tree: trusted, and refused as `refusedEntry(relative)`. */
const sourceEntry = (relative: string, directory = false) => ({
   trusted: true,
   directory,
   refuse: (why: string) => refusedEntry(relative, why),
});

/**
 * Why `start`, or a parent of it up to `/`, may not be trusted: as ssh's
 * StrictModes, a parent others can write could rename or swap the directory
 * itself, a sticky one such as /tmp included.
 */
async function untrustedChain(start: string): Promise<string | undefined> {
   for (let at = start; ; at = path.dirname(at)) {
      const why = untrusted(await fs.lstat(at));
      if (why) return at === start ? why : `has a parent ${at} that ${why}`;
      if (path.dirname(at) === at) return undefined;
   }
}

/** `sync.sourcesDir`, real, held to its rule: operator-owned, read-only to Publisher's user, with no parent up to `/` that its group or others can write or Publisher's user owns, and outside the server root and `sync.workDir`, or whoever can write there can run code. */
async function checkedSourcesDir(): Promise<string> {
   const configured = settings.get("sync.sourcesDir");
   if (!configured) {
      throw new SourceUnavailableError(SOURCE_UNAVAILABLE_MESSAGES.unset);
   }
   const named = path.resolve(configured);
   const dir = await fs.realpath(named).catch(() => {
      throw new SourceUnavailableError("sync.sourcesDir does not exist");
   });
   const stat = await fs.stat(dir);
   if (!stat.isDirectory()) {
      throw new SourceUnavailableError("sync.sourcesDir is not a directory");
   }
   const mode = stat.mode & 0o7777;
   const where = [
      ["the server root", path.resolve(process.cwd(), settings.get("root"))],
      ["sync.workDir", path.resolve(settings.get("sync.workDir"))],
   ] as const;
   // The path as configured (its own links and parents), then the real one.
   let reason =
      (await untrustedChain(named)) ??
      (dir === named ? undefined : await untrustedChain(dir));
   let overlapped = false;
   for (const [name, other] of where) {
      const real = await realOrResolved(other);
      if (
         !stepsOutside(path.relative(real, dir)) ||
         !stepsOutside(path.relative(dir, real))
      ) {
         overlapped = true;
         reason ??= `overlaps ${name}`;
      }
   }
   if (reason) {
      const message = `The sync sources directory ${dir} ${reason} (mode ${mode.toString(8)})`;
      throw overlapped
         ? new SourcesOverlapError(message)
         : new WorkDirUnsafeError(message);
   }
   return dir;
}

/** The path of the file a stored `<name>.py:<fn>` source names, inside the checked `sync.sourcesDir`: opened without following a link, so a link in the directory is refused as `copySources` refuses it. */
export async function resolveSourceFile(source: string): Promise<string> {
   if (!SYNC_SOURCE_FILE.test(source)) {
      throw new SourceUnavailableError("the source is not a file source");
   }
   const dir = await checkedSourcesDir().catch((error: unknown) => {
      if (error instanceof WorkDirUnsafeError) {
         logger.warn(`A sync's source directory is refused: ${error.message}`);
      }
      throw error;
   });
   const name = source.slice(0, source.indexOf(":"));
   const file = path.join(dir, name);
   await fs.lstat(file).catch(() => {
      throw new SourceUnavailableError(SOURCE_UNAVAILABLE_MESSAGES.missing);
   });
   await (await openRegularFile(file, sourceEntry(name))).close();
   return file;
}

/** At startup with a transport set: creates and checks the work directory, then sweeps the run directories an earlier process left (a failed check or sweep is logged and stops every child, never the boot, and an overlapping `sync.sourcesDir` skips the sweep); a set `sync.sourcesDir` is checked the same way. */
export async function prepareWorkDir(): Promise<void> {
   if ((settings.get("sync.command") ?? []).length === 0) return;
   closure.reopen();
   let overlapped = false;
   if (settings.get("sync.sourcesDir")) {
      await checkedSourcesDir().catch((error: unknown) => {
         overlapped = error instanceof SourcesOverlapError;
         logger.warn(
            `The sync sources directory cannot be used; syncs of a source file will not run: ${error instanceof Error ? error.message : ""}`,
            { code: errorCodeOf(error) },
         );
      });
   }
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
   if (overlapped) {
      // Its files may be the operator's, which the sweep would delete; what an earlier process left stays, so no child may run beside it.
      failClosed(
         "The sync work directory was not swept: sync.sourcesDir overlaps it or the server root",
         undefined,
      );
      return;
   }
   if (!(await sweepWorkDir())) {
      failClosed("The sync work directory could not be swept", undefined);
   }
}

/** What the files occupy on disk, a sparse file by its blocks; a file that is not a regular file throws. */
export async function stagedBytes(files: readonly string[]): Promise<number> {
   const sizes = await Promise.all(
      files.map(async (file) => {
         const handle = await openRegularFile(file);
         try {
            return (await handle.stat()).blocks * 512;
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

/** What everything under `dir` occupies on disk (blocks of 512, as the child counts), directories' own blocks and the files the child never listed included; no symlink is followed at any level. */
export async function directoryBytes(
   dir: string,
   maxEntries: number = MAX_STAGING_ENTRIES,
): Promise<number> {
   const seen = { entries: 0 };
   const walk = async (at: string, depth: number): Promise<number> => {
      const handle = await fs.open(at, DIRECTORY_FLAGS);
      try {
         let total = (await handle.stat()).blocks * 512;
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
                  total += (await fs.lstat(child)).blocks * 512;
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

/** The most a sync's source tree may weigh: it is copied for every run. */
export const MAX_SOURCES_BYTES = 50 * 1024 * 1024;

/** A sync's source tree is over the bound; the build fails `ingest-sources-too-large`. */
export class SourcesTooLargeError extends Error {
   readonly code = "ingest-sources-too-large";
   constructor(readonly maxBytes: number) {
      super(`The sync's source files are over ${maxBytes} bytes`);
   }
}

const EXCLUDED_DIRECTORIES = new Set([
   ".git",
   ".venv",
   "__pycache__",
   "node_modules",
]);

/** Credentials travel only in RunInput: `secrets.toml` in any `.dlt` directory and any `.env` or `.env.*`, whatever the case. */
function isCredential(name: string, parent: string): boolean {
   const lower = name.toLowerCase();
   return (
      lower === ".env" ||
      lower.startsWith(".env.") ||
      (lower === "secrets.toml" && parent.toLowerCase() === ".dlt")
   );
}

/** Copies the directory holding `sourceFile` into `into`, minus credential files and EXCLUDED_DIRECTORIES, and refuses a tree over `maxBytes`, a symbolic link, and any entry its group or others can write or Publisher's user owns, checked on the descriptor each is read from (`WorkDirUnsafeError`). Returns the sha256 of what it copied: each file's path and content, in path order. */
export async function copySources(
   sourceFile: string,
   into: string,
   maxBytes: number = MAX_SOURCES_BYTES,
): Promise<string> {
   const from = path.dirname(sourceFile);
   let total = 0;
   const copied: [string, string][] = [];
   /** Each directory is held open while it is listed and its entries are opened through it, so a path swapped meanwhile is not followed. */
   const walk = async (relative: string, location: string): Promise<void> => {
      const handle = await openRegularFile(
         location,
         sourceEntry(relative, true),
      );
      try {
         const via = through(handle, location);
         await fs.mkdir(path.join(into, relative), { recursive: true });
         // A child in the host's group reads through these, whatever the umask.
         if (relative !== "") await fs.chmod(path.join(into, relative), 0o750);
         for (const entry of await fs.readdir(via, { withFileTypes: true })) {
            const entryPath = path.join(relative, entry.name);
            const at = path.join(via, entry.name);
            if (entry.isSymbolicLink()) {
               throw refusedEntry(entryPath, "is a symbolic link");
            }
            if (entry.isDirectory()) {
               const name = entry.name.toLowerCase();
               if (!EXCLUDED_DIRECTORIES.has(name) && !isCredential(name, "")) {
                  await walk(entryPath, at);
               }
            } else if (!entry.isFile()) {
               throw refusedEntry(entryPath, "is not a regular file");
            } else if (!isCredential(entry.name, path.basename(relative))) {
               const file = await openRegularFile(at, sourceEntry(entryPath));
               try {
                  const { size, mode } = await file.stat();
                  if (total + size > maxBytes) {
                     throw new SourcesTooLargeError(maxBytes);
                  }
                  const content = await file.readFile();
                  // A file that grew since the stat is counted as read.
                  total += content.length;
                  if (total > maxBytes)
                     throw new SourcesTooLargeError(maxBytes);
                  copied.push([
                     entryPath,
                     crypto.createHash("sha256").update(content).digest("hex"),
                  ]);
                  const copy = path.join(into, entryPath);
                  await fs.writeFile(copy, content);
                  await fs.chmod(copy, (mode & 0o777) | 0o040);
               } finally {
                  await file.close();
               }
            }
         }
      } finally {
         await handle.close();
      }
   };
   await walk("", from);
   const hash = crypto.createHash("sha256");
   for (const [file, digest] of copied.sort((a, b) =>
      a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0,
   )) {
      hash.update(`${file}\0${digest}\n`);
   }
   return hash.digest("hex");
}
