// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Temporary folders that a helper makes for an environment that no spec closes.
 * Removed at the end: a script's at its "exit", which `bun test` does not emit, so
 * folders_removed_at_end.ts removes those of specs.
 */

import * as fs from "fs";
import * as os from "os";
import * as path from "path";

const folders: string[] = [];

/** A new folder in the system's temporary folder, removed at the end of the run. */
export function folderForRun(prefix: string): string {
   const folder = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
   folders.push(folder);
   return folder;
}

export function removeFoldersOfRun(): void {
   for (const folder of folders.splice(0)) {
      try {
         fs.rmSync(folder, { recursive: true, force: true });
      } catch {
         // Windows keeps a folder whose file is still open; no spec fails for it.
      }
   }
}

process.once("exit", removeFoldersOfRun);
