// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { GetObjectCommand, type _Object, type S3 } from "@aws-sdk/client-s3";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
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

/** An `s3://bucket/prefix` location (a `.zip` key is one archive). */
export function isS3URL(location: string): boolean {
   return location.slice(0, 5).toLowerCase() === "s3://";
}

/** Every object under an S3 prefix, or one archive extracted. */
export class S3PackageSource implements PackageSource {
   /** `client` builds the S3 client on first use, so construction does no I/O. */
   constructor(
      private readonly client: () => S3,
      private readonly maxArchiveBytes = MAX_ARCHIVE_BYTES,
   ) {}

   async fetch(
      s3Path: string,
      absoluteDirPath: string,
      { signal }: PackageFetchOptions,
   ): Promise<void> {
      signal?.throwIfAborted();
      // Each request is aborted with the load, and the load does not wait
      // on one that does not stop (resolving credentials ignores the
      // abortSignal).
      const abort = signal ? { abortSignal: signal } : {};
      const isCompressedFile = s3Path.endsWith(".zip");
      assertSafeEnvironmentPath(absoluteDirPath);
      const trimmedPath = s3Path.slice(5);
      const [bucketName, ...prefixParts] = trimmedPath.split("/");
      const prefix = prefixParts.join("/");
      const s3Client = this.client();
      const failed = asFetchFailure(s3Path, signal);

      if (isCompressedFile) {
         // One archive, extracted beside itself into the target, then removed.
         const zipFilePath = `${absoluteDirPath}.zip`;
         await downloadAndUnzip(
            zipFilePath,
            async () => {
               await fs.promises.mkdir(path.dirname(zipFilePath), {
                  recursive: true,
               });
               const command = new GetObjectCommand({
                  Bucket: bucketName,
                  Key: prefix,
               });
               // Before the request: a cancel during the mkdir above starts no
               // credential lookup or request.
               signal?.throwIfAborted();
               const item = await unlessAborted(
                  s3Client.send(command, abort),
                  signal,
               ).catch(failed);
               const body = item.Body;
               if (!body) throw nothingAt(s3Path);
               await writeBody(
                  {
                     transformToWebStream: () =>
                        capped(
                           body.transformToWebStream(),
                           redactLocation(s3Path),
                           this.maxArchiveBytes,
                        ),
                  },
                  zipFilePath,
               ).catch(failed);
            },
            redactLocation(s3Path),
            // Stops the extract too, as it stops the download.
            signal,
         );
         logger.info(
            `Downloaded S3 zip file ${redactLocation(s3Path)} to ${absoluteDirPath}`,
         );
         return;
      }

      // Every object under the path's whole segments, page by page: a
      // listing answers at most 1,000 keys.
      const folder = folderKeyPrefix(prefix);
      const contents: _Object[] = [];
      let continuationToken: string | undefined;
      do {
         const page = await unlessAborted(
            s3Client.listObjectsV2(
               {
                  Bucket: bucketName,
                  Prefix: folder,
                  ...(continuationToken
                     ? { ContinuationToken: continuationToken }
                     : {}),
               },
               abort,
            ),
            signal,
         ).catch(failed);
         contents.push(...(page.Contents ?? []));
         continuationToken = page.IsTruncated
            ? page.NextContinuationToken
            : undefined;
      } while (continuationToken);

      const objects = contents.filter(
         (object) =>
            object.Key !== undefined &&
            pathInFolder(object.Key, folder) !== undefined,
      );
      // Checked before the target is cleared, so an empty or mistyped
      // prefix leaves what the target already holds.
      if (objects.length === 0) throw nothingAt(s3Path);
      await fs.promises.rm(absoluteDirPath, { recursive: true, force: true });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });
      const entries = objects.flatMap((object) => {
         const key = object.Key!;
         const relativePath = pathInFolder(key, folder)!;
         if (!relativePath || relativePath.endsWith("/")) return [];
         return [
            {
               name: key,
               relativePath,
               absolutePath: safeJoinUnderRoot(absoluteDirPath, relativePath),
            },
         ];
      });
      await assertDistinctLocalNames(absoluteDirPath, entries, s3Path);
      // Every started file's directory work settles before a failure is
      // answered, and the first failure aborts the others' requests (see
      // settledOrThrow).
      await settledOrThrow(entries, signal, async (entry, group) => {
         // Against the group: a sibling the first failure cut rethrows that failure, logging none of its own.
         const failedIn = asFetchFailure(s3Path, group);
         await fs.promises.mkdir(path.dirname(entry.absolutePath), {
            recursive: true,
         });
         const command = new GetObjectCommand({
            Bucket: bucketName,
            Key: entry.name,
         });
         // Before the request: a cancel during the mkdir above starts no
         // credential lookup or request.
         group.throwIfAborted();
         const item = await unlessAborted(
            s3Client.send(command, { abortSignal: group }),
            group,
         ).catch(failedIn);
         if (!item.Body) {
            return;
         }
         await writeBody(item.Body, entry.absolutePath).catch(failedIn);
      });
      logger.info(
         `Downloaded S3 directory ${redactLocation(s3Path)} to ${absoluteDirPath}`,
      );
   }
}
