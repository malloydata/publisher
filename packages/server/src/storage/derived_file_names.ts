// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the search index's file is called and which files go with it. A leaf,
 * so clearing an unusable store (unusable_store.ts) can delete them without
 * importing the code that opens them.
 */

import * as fs from "fs";

/**
 * `publisher.db.derived` for `publisher.db`, a name that the `publisher.db*`
 * line of a workspace's `.gitignore` covers: the file holds values read from
 * databases. In memory for a store in memory.
 */
export function derivedFileOf(recordsPath: string): string {
   return recordsPath === ":memory:" ? recordsPath : `${recordsPath}.derived`;
}

/** Beside the file once a statement found it damaged: the next start deletes both. */
export function damagedMarkOf(file: string): string {
   return `${file}.damaged`;
}

/**
 * Delete the file, its log and its mark; the caller holds no handle on them.
 * The mark goes last, so a delete cut short is finished by the next start.
 */
export async function deleteDerivedFiles(file: string): Promise<void> {
   for (const f of [file, `${file}.wal`, damagedMarkOf(file)]) {
      await fs.promises.rm(f, { force: true });
   }
}
