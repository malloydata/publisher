// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { File, Storage } from "@google-cloud/storage";
import * as fs from "fs";
import * as path from "path";
import { Readable } from "stream";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { assertGoogleCredentialsIsNotADirectory } from "../connections/google_credentials";
import {
   asFetchFailure,
   folderKeyPrefix,
   nothingAt,
   pathInFolder,
   settledOrThrow,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { unlessAborted } from "../core/unless_aborted";
import { assertDistinctLocalNames } from "./local_names";
import { capped, downloadAndUnzip, MAX_ARCHIVE_BYTES, writeBody } from "./zip";

/** A `gs://bucket/prefix` location (a `.zip` key is one archive). */
export function isGCSURL(location: string): boolean {
   return location.slice(0, 5).toLowerCase() === "gs://";
}

/** Every object under a GCS prefix, or one archive extracted. */
export class GcsPackageSource implements PackageSource {
   /** `client` builds the GCS client on first use, so construction does no I/O. */
   constructor(
      private readonly client: () => Storage,
      private readonly maxArchiveBytes = MAX_ARCHIVE_BYTES,
   ) {}

   async fetch(
      gcsPath: string,
      absoluteDirPath: string,
      { signal }: PackageFetchOptions,
   ): Promise<void> {
      signal?.throwIfAborted();
      const isCompressedFile = gcsPath.endsWith(".zip");
      assertSafeEnvironmentPath(absoluteDirPath);
      assertGoogleCredentialsIsNotADirectory();
      const trimmedPath = gcsPath.slice(5);
      const [bucketName, ...prefixParts] = trimmedPath.split("/");
      const prefix = prefixParts.join("/");
      // An archive is the one object its key names; a folder is every object
      // under its path's whole segments.
      const folder = folderKeyPrefix(prefix);
      // The client takes no signal: a cancelled fetch stops waiting on it.
      const failed = asFetchFailure(gcsPath, signal);
      const [listed] = await unlessAborted(
         this.client()
            .bucket(bucketName)
            .getFiles({ prefix: isCompressedFile ? prefix : folder }),
         signal,
      ).catch(failed);
      const files = listed.filter((file) =>
         isCompressedFile
            ? file.name === prefix
            : pathInFolder(file.name, folder) !== undefined,
      );
      if (files.length === 0) throw nothingAt(gcsPath);
      if (isCompressedFile) {
         // One archive, extracted beside itself into the target, then removed.
         const archivePath = `${absoluteDirPath}.zip`;
         await downloadAndUnzip(
            archivePath,
            async () => {
               await fs.promises.mkdir(path.dirname(archivePath), {
                  recursive: true,
               });
               await settledOrThrow(files, signal, async (file, group) => {
                  // Not started once cancelled.
                  group.throwIfAborted();
                  const named = redactLocation(gcsPath);
                  await writeBody(
                     {
                        transformToWebStream: () =>
                           capped(
                              objectStream(file, group),
                              named,
                              this.maxArchiveBytes,
                           ),
                     },
                     archivePath,
                  ).catch(asFetchFailure(gcsPath, group));
               });
            },
            redactLocation(gcsPath),
            // Stops the extract too, as it stops the download.
            signal,
         );
         logger.info(
            `Downloaded GCS zip file ${redactLocation(gcsPath)} to ${absoluteDirPath}`,
         );
         return;
      }
      await fs.promises.rm(absoluteDirPath, {
         recursive: true,
         force: true,
      });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });
      const entries = files
         .filter((file) => !file.name.endsWith("/"))
         .map((file) => {
            const relativePath = pathInFolder(file.name, folder)!;
            return {
               file,
               name: file.name,
               relativePath,
               absolutePath: safeJoinUnderRoot(absoluteDirPath, relativePath),
            };
         });
      await assertDistinctLocalNames(absoluteDirPath, entries, gcsPath);
      // Every started file's transfer settles before a failure is answered,
      // and the first failure stops the others' (see settledOrThrow).
      await settledOrThrow(entries, signal, async (entry, group) => {
         await fs.promises.mkdir(path.dirname(entry.absolutePath), {
            recursive: true,
         });
         // Not started once cancelled.
         group.throwIfAborted();
         await writeBody(
            { transformToWebStream: () => objectStream(entry.file, group) },
            entry.absolutePath,
         ).catch(asFetchFailure(gcsPath, group));
      });
      logger.info(
         `Downloaded GCS directory ${redactLocation(gcsPath)} to ${absoluteDirPath}`,
      );
   }
}

/**
 * `file`'s content as it streams, so memory holds a chunk rather than the
 * object. The client takes no signal, so `signal` destroys the stream, which
 * fails the write reading it.
 */
function objectStream(
   file: File,
   signal: AbortSignal,
): ReadableStream<Uint8Array> {
   const stream = file.createReadStream();
   const stop = () => stream.destroy(signal.reason);
   if (signal.aborted) stop();
   else {
      signal.addEventListener("abort", stop, { once: true });
      stream.once("close", () => signal.removeEventListener("abort", stop));
   }
   return Readable.toWeb(stream) as unknown as ReadableStream<Uint8Array>;
}
