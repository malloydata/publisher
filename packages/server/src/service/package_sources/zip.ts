// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import extract from "extract-zip";
import * as fs from "fs";
import * as path from "path";
import {
   BadRequestError,
   PackageArchiveInvalidError,
   PayloadTooLargeError,
} from "../../errors";
import { formatDuration, logger } from "../../logger";
import { assertSafeEnvironmentPath } from "../../path_safety";

/**
 * What an extract may write, whatever the scheme: a small archive can declare
 * far more than it weighs (a zip bomb), so the compressed-size cap on a
 * download does not bound the disk the extract fills.
 */
export interface ExtractLimits {
   maxBytes: number;
   maxEntries: number;
}

export const EXTRACT_LIMITS: ExtractLimits = {
   // Four times the 2 GiB archive cap: room for a well-compressed package, not for a bomb.
   maxBytes: 8 * 1024 ** 3,
   maxEntries: 100_000,
};

/**
 * Run `download`, which writes the archive at `archivePath`, then extract it
 * as unzipEnvironment does, and remove the archive whether either succeeded
 * or failed: the extracted folder is all a publish uses, and an archive left
 * in `.staging/` would stay until the next restart sweeps it.
 */
export async function downloadAndUnzip(
   archivePath: string,
   download: () => Promise<void>,
   /** What a refusal names the archive as: its redacted location, never this server's path. */
   label?: string,
): Promise<string> {
   try {
      await download();
      return await unzipEnvironment(archivePath, label);
   } finally {
      await fs.promises.rm(archivePath, { force: true }).catch((error) =>
         logger.warn("Could not remove a downloaded package archive", {
            archivePath,
            error,
         }),
      );
   }
}

/**
 * Write an object's body to `filePath` chunk by chunk, each write awaited,
 * so memory stays at one chunk and nothing waits on a stream's `drain`
 * (which Bun's `fs.WriteStream` can fail to emit). An error mid-transfer
 * (the network, the disk) cancels the body, closes the file and rejects the
 * download, rather than surfacing as an unhandled rejection.
 */
export async function writeBody(
   body: { transformToWebStream(): ReadableStream<Uint8Array> },
   filePath: string,
): Promise<void> {
   const reader = body.transformToWebStream().getReader();
   const out = await fs.promises.open(filePath, "w").catch(async (error) => {
      await reader.cancel(error).catch(() => undefined);
      throw error;
   });
   try {
      for (
         let chunk = await reader.read();
         !chunk.done;
         chunk = await reader.read()
      ) {
         await out.writeFile(chunk.value);
      }
   } catch (error) {
      await reader.cancel(error).catch(() => undefined);
      await out.close().catch(() => undefined);
      throw error;
   }
   await out.close();
}

/**
 * Extract a downloaded archive into a sibling directory named for it
 * (`<dir>/pkg.zip` -> `<dir>/pkg`), replacing whatever is there, and return
 * that directory. Only for an archive the server downloaded itself.
 */
export async function unzipEnvironment(
   absoluteEnvironmentPath: string,
   label?: string,
) {
   assertSafeEnvironmentPath(absoluteEnvironmentPath);
   // Extracts to a sibling directory named for the archive. The check is in
   // the one shape CodeQL's js/path-injection accepts as a barrier (an
   // unconditional startsWith on the resolved value it later sinks).
   const archiveDir = path.resolve(path.dirname(absoluteEnvironmentPath));
   const unzippedEnvironmentPath = path.resolve(
      archiveDir,
      path.basename(absoluteEnvironmentPath, ".zip"),
   );
   if (!unzippedEnvironmentPath.startsWith(archiveDir + path.sep)) {
      throw new BadRequestError(
         `Refusing to unzip "${absoluteEnvironmentPath}": target escapes its directory`,
      );
   }
   await extractZipInto(absoluteEnvironmentPath, unzippedEnvironmentPath, {
      label,
   });
   return unzippedEnvironmentPath;
}

/**
 * Extract `archivePath` into `targetDir`, replacing whatever is there.
 *
 * `targetDir` is removed first, so it must be a directory the server owns.
 * Never pass a path derived from an operator-supplied location: a sibling of
 * an operator's zip is the operator's directory, not ours.
 */
export async function extractZipInto(
   archivePath: string,
   targetDir: string,
   {
      limits = EXTRACT_LIMITS,
      label = path.basename(archivePath),
   }: { limits?: ExtractLimits; label?: string } = {},
) {
   const startedAt = Date.now();
   logger.info(`Detected zip file at "${archivePath}". Unzipping...`);
   await fs.promises.rm(targetDir, {
      recursive: true,
      force: true,
   });
   await fs.promises.mkdir(targetDir, { recursive: true });

   // Stream-extract off the main thread (yauzl via extract-zip): a
   // synchronous inflate of a large archive blocks the event loop long
   // enough to fail Kubernetes liveness probes.
   let entryCount = 0;
   let totalUncompressedBytes = 0;
   try {
      await extract(archivePath, {
         dir: path.resolve(targetDir),
         onEntry: (entry) => {
            // extract-zip 2.0.1 never validates a symlink entry's target, so a
            // crafted archive can write outside `dir` (CVE-2026-19693,
            // CVE-2026-56876, no upstream fix). Throwing here cancels the extract.
            if (
               ((entry.externalFileAttributes >>> 16) & 0o170000) ===
               0o120000
            ) {
               throw new PackageArchiveInvalidError(
                  `Refusing to unzip ${label}: entry "${entry.fileName}" is a symbolic link`,
               );
            }
            entryCount += 1;
            totalUncompressedBytes += entry.uncompressedSize ?? 0;
            // yauzl holds each entry to its declared size, so the sum bounds what the extract writes.
            if (entryCount > limits.maxEntries) {
               throw new PayloadTooLargeError(
                  `Refusing to unzip ${label}: it holds more than ${limits.maxEntries} entries, which is fixed.`,
               );
            }
            if (totalUncompressedBytes > limits.maxBytes) {
               throw new PayloadTooLargeError(
                  `Refusing to unzip ${label}: it expands past ${limits.maxBytes} bytes, which is fixed.`,
               );
            }
         },
      });
   } catch (error) {
      // Leave no partial extract behind for a later load to pick up.
      await fs.promises.rm(targetDir, {
         recursive: true,
         force: true,
      });
      // Not a zip, or a corrupt one: yauzl's own errors, which carry no code
      // and no syscall. This disk's failures and the refusals above pass as raised.
      if (
         error instanceof Error &&
         !(error instanceof BadRequestError) &&
         !(error instanceof PayloadTooLargeError) &&
         (error as NodeJS.ErrnoException).syscall === undefined
      ) {
         // The library's text and this server's path stay in the log and the cause.
         logger.warn(`Refused to unzip ${label}: not a readable zip archive`, {
            archivePath,
            error: error.message,
         });
         throw new PackageArchiveInvalidError(
            `Refusing to unzip ${label}: it is not a readable zip archive`,
            { cause: error },
         );
      }
      throw error;
   }

   const mib = (totalUncompressedBytes / (1024 * 1024)).toFixed(1);
   logger.info(
      `Unzipped "${archivePath}" -> "${targetDir}" ` +
         `(${entryCount} entries, ${mib} MiB uncompressed) in ` +
         `${formatDuration(Date.now() - startedAt)}`,
   );
}
