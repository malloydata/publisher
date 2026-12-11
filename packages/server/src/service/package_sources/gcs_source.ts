// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Storage } from "@google-cloud/storage";
import * as fs from "fs";
import * as path from "path";
import { EnvironmentNotFoundError } from "../../errors";
import { logger } from "../../logger";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { assertGoogleCredentialsIsNotADirectory } from "../google_credentials";
import {
   unlessAborted,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { downloadAndUnzip } from "./zip";

/** A `gs://bucket/prefix` location (a `.zip` key is one archive). */
export function isGCSURL(location: string): boolean {
   return location.startsWith("gs://");
}

/** Every object under a GCS prefix, or one archive extracted. */
/** Waits for every one of `tasks` to settle, then throws the first failure, if any. */
async function settledOrThrow(tasks: Promise<unknown>[]): Promise<void> {
   const settled = await Promise.allSettled(tasks);
   const failed = settled.find((s) => s.status === "rejected");
   if (failed) throw (failed as PromiseRejectedResult).reason;
}

export class GcsPackageSource implements PackageSource {
   /** `client` builds the GCS client on first use, so construction does no I/O. */
   constructor(private readonly client: () => Storage) {}

   async fetch(
      gcsPath: string,
      absoluteDirPath: string,
      { environmentName, signal }: PackageFetchOptions,
   ): Promise<void> {
      signal?.throwIfAborted();
      const isCompressedFile = gcsPath.endsWith(".zip");
      assertSafeEnvironmentPath(absoluteDirPath);
      assertGoogleCredentialsIsNotADirectory();
      const trimmedPath = gcsPath.slice(5);
      const [bucketName, ...prefixParts] = trimmedPath.split("/");
      const prefix = prefixParts.join("/");
      // The client takes no signal: a cancelled fetch stops waiting on it.
      const [files] = await unlessAborted(
         this.client().bucket(bucketName).getFiles({ prefix }),
         signal,
      );
      if (files.length === 0) {
         throw new EnvironmentNotFoundError(
            `Environment ${environmentName} not found in ${gcsPath}`,
         );
      }
      if (isCompressedFile) {
         // One archive, extracted beside itself into the target, then removed.
         const archivePath = `${absoluteDirPath}.zip`;
         await downloadAndUnzip(archivePath, async () => {
            await fs.promises.mkdir(path.dirname(archivePath), {
               recursive: true,
            });
            await settledOrThrow(
               files
                  .filter((file) => !file.name.endsWith("/"))
                  .map(async (file) => {
                     // Not started once cancelled: only a download already
                     // running is left to finish unwaited.
                     signal?.throwIfAborted();
                     return fs.promises.writeFile(
                        archivePath,
                        await unlessAborted(file.download(), signal),
                     );
                  }),
            );
         });
         logger.info(
            `Downloaded GCS zip file ${gcsPath} to ${absoluteDirPath}`,
         );
         return;
      }
      await fs.promises.rm(absoluteDirPath, {
         recursive: true,
         force: true,
      });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });
      // Every file's task settles before a failure is answered: a cancel
      // rejects one at once, and its caller removes the staging tree, which a
      // directory another task was still making would otherwise outlive.
      await settledOrThrow(
         files.map(async (file) => {
            // Strip a leading `/` (prefix without trailing slash), which
            // `safeJoinUnderRoot` would reject as absolute.
            const relativeFilePath = file.name
               .replace(prefix, "")
               .replace(/^\/+/, "");
            const absoluteFilePath = safeJoinUnderRoot(
               absoluteDirPath,
               relativeFilePath,
            );
            if (file.name.endsWith("/")) {
               return;
            }
            await fs.promises.mkdir(path.dirname(absoluteFilePath), {
               recursive: true,
            });
            // Not started once cancelled: only a download already running is
            // left to finish unwaited.
            signal?.throwIfAborted();
            return fs.promises.writeFile(
               absoluteFilePath,
               await unlessAborted(file.download(), signal),
            );
         }),
      );
      logger.info(`Downloaded GCS directory ${gcsPath} to ${absoluteDirPath}`);
   }
}
