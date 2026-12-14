// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { GetObjectCommand, type S3 } from "@aws-sdk/client-s3";
import * as fs from "fs";
import * as path from "path";
import { EnvironmentNotFoundError } from "../../errors";
import { logger } from "../../logger";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import {
   settledOrThrow,
   unlessAborted,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { downloadAndUnzip, writeBody } from "./zip";

/** An `s3://bucket/prefix` location (a `.zip` key is one archive). */
export function isS3URL(location: string): boolean {
   return location.startsWith("s3://");
}

/** Every object under an S3 prefix, or one archive extracted. */
export class S3PackageSource implements PackageSource {
   /** `client` builds the S3 client on first use, so construction does no I/O. */
   constructor(private readonly client: () => S3) {}

   async fetch(
      s3Path: string,
      absoluteDirPath: string,
      { environmentName, signal }: PackageFetchOptions,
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

      if (isCompressedFile) {
         // One archive, extracted beside itself into the target, then removed.
         const zipFilePath = `${absoluteDirPath}.zip`;
         await downloadAndUnzip(zipFilePath, async () => {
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
            );
            if (!item.Body) {
               throw new EnvironmentNotFoundError(
                  `Environment ${environmentName} not found in ${s3Path}`,
               );
            }
            await writeBody(item.Body, zipFilePath);
         });
         logger.info(`Downloaded S3 zip file ${s3Path} to ${absoluteDirPath}`);
         return;
      }

      const objects = await unlessAborted(
         s3Client.listObjectsV2(
            {
               Bucket: bucketName,
               Prefix: prefix,
            },
            abort,
         ),
         signal,
      );
      await fs.promises.rm(absoluteDirPath, { recursive: true, force: true });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });

      if (!objects.Contents || objects.Contents.length === 0) {
         throw new EnvironmentNotFoundError(
            `Environment ${environmentName} not found in ${s3Path}`,
         );
      }
      // Every file's task settles before a failure is answered (see
      // settledOrThrow).
      await settledOrThrow(
         objects.Contents.map(async (object) => {
            const key = object.Key;
            if (!key) {
               return;
            }
            // Strip a leading `/`, as for GCS.
            const relativeFilePath = key
               .replace(prefix, "")
               .replace(/^\/+/, "");
            if (!relativeFilePath || relativeFilePath.endsWith("/")) {
               return;
            }
            const absoluteFilePath = safeJoinUnderRoot(
               absoluteDirPath,
               relativeFilePath,
            );
            await fs.promises.mkdir(path.dirname(absoluteFilePath), {
               recursive: true,
            });
            const command = new GetObjectCommand({
               Bucket: bucketName,
               Key: key,
            });
            // Before the request: a cancel during the mkdir above starts no
            // credential lookup or request.
            signal?.throwIfAborted();
            const item = await unlessAborted(
               s3Client.send(command, abort),
               signal,
            );
            if (!item.Body) {
               return;
            }
            await writeBody(item.Body, absoluteFilePath);
         }),
      );
      logger.info(`Downloaded S3 directory ${s3Path} to ${absoluteDirPath}`);
   }
}
