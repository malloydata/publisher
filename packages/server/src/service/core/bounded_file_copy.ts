// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";

/** A regular file as it was when it was measured. */
export interface MeasuredFile {
   /**
    * Its identity, as BigInt: a Windows file id is 64 bits wide, and as a
    * Number the ids of two files next to each other often read as equal.
    */
   dev: bigint;
   ino: bigint;
   /** Its size then: a copy of more or fewer bytes fails. Unbounded when absent. */
   size?: number;
}

/** The file being copied is no longer the one measured: another file, or one of another size. */
export class SourceChangedError extends Error {
   constructor(readonly detail?: string) {
      super(detail ?? "The file changed while it was copied");
   }
}

/**
 * Copies the open `source` to a new file at `target` (opened with `flags` and
 * `mode`), only while `source` is the file `measured` names, and never past
 * its size, so a file another process keeps writing cannot make the copy
 * unbounded; one that ends short of it fails too. A copy that fails after
 * `target` was created removes it; one that could not create it (`wx` on a
 * name that exists) leaves what was there.
 */
export async function copyBoundedFile(
   source: fs.promises.FileHandle,
   target: string,
   measured: MeasuredFile,
   { flags, mode }: { flags: string; mode?: number },
): Promise<void> {
   const stats = await source.stat({ bigint: true });
   if (
      !stats.isFile() ||
      stats.dev !== measured.dev ||
      stats.ino !== measured.ino
   ) {
      throw new SourceChangedError();
   }
   const out = await fs.promises.open(target, flags, mode);
   try {
      const buffer = Buffer.alloc(1 << 20);
      let position = 0;
      for (;;) {
         const { bytesRead } = await source.read(
            buffer,
            0,
            buffer.length,
            position,
         );
         if (bytesRead === 0) break;
         position += bytesRead;
         if (measured.size !== undefined && position > measured.size) {
            throw new SourceChangedError("grew while it was copied");
         }
         // A write may take less than it is given.
         for (let written = 0; written < bytesRead; ) {
            const { bytesWritten } = await out.write(
               buffer,
               written,
               bytesRead - written,
            );
            written += bytesWritten;
         }
      }
      if (measured.size !== undefined && position < measured.size) {
         throw new SourceChangedError("shrank while it was copied");
      }
      await out.close();
   } catch (error) {
      // Closed first: on Windows an open handle can hold the unlink back.
      await out.close().catch(() => undefined);
      await fs.promises.unlink(target).catch(() => undefined);
      throw error;
   }
}
