// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Writes that must be on disk before the row transaction they guard: the
 * small records whose presence a later boot reads as proof of how far a write
 * got (#2345), and the files of a version being published.
 *
 * On macOS a flush reaches the disk's own cache under Bun and the platter
 * under Node, which asks for F_FULLFSYNC.
 */

import crypto from "crypto";
import fs from "fs";
import path from "path";

/**
 * What a file system that flushes files but not folders answers for a folder.
 * Every other failure (EIO, ENOSPC, EDQUOT, EACCES) means the entries may not
 * be on disk.
 */
const NO_FOLDER_FLUSH = new Set([
   "EINVAL",
   "EBADF",
   "EISDIR",
   "ENOTSUP",
   "EOPNOTSUPP",
   "ENOSYS",
]);

const WINDOWS = process.platform === "win32";

/**
 * How many files one {@link flushTree} flushes at once: one fewer than the
 * four threads Node does all file work on, since a flush of a large file on a
 * slow disk holds its thread, and the rest of the server reads files
 * meanwhile. Per call: two publishes at once can hold all four, and other file
 * work then waits its turn between flushes.
 */
const FLUSHES_AT_ONCE = 3;

async function openAndSync(target: string, flags: string): Promise<void> {
   const handle = await fs.promises.open(target, flags);
   try {
      await handle.sync();
   } finally {
      await handle.close();
   }
}

async function syncFile(file: string): Promise<void> {
   // Elsewhere a file open for reading is flushed whole, whoever wrote it.
   if (!WINDOWS) return openAndSync(file, "r");
   // Windows flushes only a file open for writing, which a read-only one
   // refuses: it is made writable for the flush.
   const { mode } = await fs.promises.stat(file);
   const readOnly = (mode & 0o200) === 0;
   if (readOnly) await fs.promises.chmod(file, mode | 0o200);
   try {
      await openAndSync(file, "r+");
   } finally {
      if (readOnly) await fs.promises.chmod(file, mode);
   }
}

/**
 * Flush a folder's entries (a file made in it, a rename into it) to disk, and
 * fail when the disk does. Where a folder has no flush it does nothing: on
 * Windows, which cannot open one, and on a file system that says so.
 */
export async function flushDirectory(dir: string): Promise<void> {
   if (WINDOWS) return;
   try {
      await openAndSync(dir, "r");
   } catch (error) {
      const code = (error as NodeJS.ErrnoException)?.code;
      if (code === undefined || !NO_FOLDER_FLUSH.has(code)) throw error;
   }
}

/**
 * Make `dir`, in a folder that is there, and flush both. Does nothing when
 * `dir` is there: a folder already made is taken as flushed. So when a flush
 * fails, the folder this call made is removed again, only while it is empty,
 * and the next call makes and flushes it.
 */
export async function makeDirectoryDurably(dir: string): Promise<void> {
   try {
      await fs.promises.mkdir(dir);
   } catch (error) {
      // There already, whichever code says so (a read-only parent has its own).
      const found = await fs.promises.stat(dir).catch(() => undefined);
      if (found?.isDirectory()) return;
      throw error;
   }
   for (const folder of [dir, path.dirname(dir)]) {
      try {
         await flushDirectory(folder);
      } catch (error) {
         // rmdir, which refuses a folder that holds anything.
         const left = await fs.promises.rmdir(dir).then(
            () => "",
            () =>
               ` ${dir} could not be removed again, so the next start will not flush it.`,
         );
         throw new Error(
            `Could not flush the folder ${folder} to disk after making ${dir}: ${(error as Error).message}.${left}`,
            { cause: error },
         );
      }
   }
}

/** {@link flushDirectory}, best-effort: a failure is ignored. */
export async function syncDirectory(dir: string): Promise<void> {
   await flushDirectory(dir).catch(() => {});
}

/**
 * Flush every regular file under `root`, then every folder, `root` included:
 * once it returns, a rename of `root` moves a tree that is whole on disk. A
 * link is not followed, and a folder named in `skip` is left out. `check`
 * runs before each flush, and stops the rest by throwing. Fails with the
 * first failure, once no flush is still running.
 */
export async function flushTree(
   root: string,
   options: { skip?: ReadonlySet<string>; check?: () => void } = {},
): Promise<void> {
   const files: string[] = [];
   const folders = [root];
   // Grows as it is read: each folder adds the ones in it.
   for (const folder of folders) {
      for (const entry of await fs.promises.readdir(folder, {
         withFileTypes: true,
      })) {
         const target = path.join(folder, entry.name);
         if (entry.isFile()) files.push(target);
         else if (entry.isDirectory() && !options.skip?.has(entry.name)) {
            folders.push(target);
         }
      }
   }

   let failure: { error: unknown } | undefined;
   const flushAll = async (
      targets: string[],
      flush: (target: string) => Promise<void>,
   ): Promise<void> => {
      let next = 0;
      const worker = async (): Promise<void> => {
         while (!failure && next < targets.length) {
            const target = targets[next++];
            try {
               options.check?.();
               await flush(target);
            } catch (error) {
               failure ??= { error };
            }
         }
      };
      await Promise.all(Array.from({ length: FLUSHES_AT_ONCE }, worker));
      if (failure) throw failure.error;
   };
   await flushAll(files, syncFile);
   await flushAll(folders, flushDirectory);
}

/**
 * Write `target` whole or not at all, and durably: into a dot-named file
 * beside it, flushed, renamed over it, and its directory flushed. Readers of
 * the directory skip dot-named entries.
 */
export async function writeFileDurably(
   target: string,
   /** Text is written as UTF-8. */
   content: string | Uint8Array,
): Promise<void> {
   const dir = path.dirname(target);
   const temporary = path.join(
      dir,
      `.${path.basename(target)}.${crypto.randomUUID()}.tmp`,
   );
   try {
      const handle = await fs.promises.open(temporary, "w");
      try {
         await handle.writeFile(content);
         await handle.sync();
      } finally {
         await handle.close();
      }
      await fs.promises.rename(temporary, target);
   } catch (error) {
      await fs.promises.rm(temporary, { force: true }).catch(() => {});
      throw error;
   }
   await syncDirectory(dir);
}
