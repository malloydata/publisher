// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Small records whose presence a later boot reads as proof of how far a
 * write got (#2345): each must be on disk, whole, before the row
 * transaction it guards.
 */

import crypto from "crypto";
import fs from "fs";
import path from "path";

/**
 * Flush a directory's entries (a rename into it) to disk. Best-effort: a
 * platform that cannot open a directory (Windows) skips it.
 */
export async function syncDirectory(dir: string): Promise<void> {
   let handle: fs.promises.FileHandle | undefined;
   try {
      handle = await fs.promises.open(dir, "r");
      await handle.sync();
   } catch {
      // Not supported here; the rename itself is still atomic.
   } finally {
      await handle?.close().catch(() => {});
   }
}

/**
 * Write `target` whole or not at all, and durably: into a dot-named file
 * beside it, flushed, renamed over it, and its directory flushed. Readers of
 * the directory skip dot-named entries.
 */
export async function writeFileDurably(
   target: string,
   content: string,
): Promise<void> {
   const dir = path.dirname(target);
   const temporary = path.join(
      dir,
      `.${path.basename(target)}.${crypto.randomUUID()}.tmp`,
   );
   try {
      const handle = await fs.promises.open(temporary, "w");
      try {
         await handle.writeFile(content, "utf-8");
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
