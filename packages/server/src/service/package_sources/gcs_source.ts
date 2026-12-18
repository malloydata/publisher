// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Storage } from "@google-cloud/storage";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import {
   assertSafeEnvironmentPath,
   safeJoinUnderRoot,
} from "../../path_safety";
import { assertGoogleCredentialsIsNotADirectory } from "../google_credentials";
import {
   asFetchFailure,
   loggedLocation,
   nothingAt,
   settledOrThrow,
   unlessAborted,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { downloadAndUnzip } from "./zip";

/** A `gs://bucket/prefix` location (a `.zip` key is one archive). */
export function isGCSURL(location: string): boolean {
   return location.slice(0, 5).toLowerCase() === "gs://";
}

/** Every object under a GCS prefix, or one archive extracted. */
export class GcsPackageSource implements PackageSource {
   /** `client` builds the GCS client on first use, so construction does no I/O. */
   constructor(private readonly client: () => Storage) {}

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
      // The client takes no signal: a cancelled fetch stops waiting on it.
      const failed = asFetchFailure(gcsPath, signal);
      const [listed] = await unlessAborted(
         this.client().bucket(bucketName).getFiles({ prefix }),
         signal,
      ).catch(failed);
      // An archive is the one object its key names, not every key it
      // prefixes (`sales.zip.bak`).
      const files = isCompressedFile
         ? listed.filter((file) => file.name === prefix)
         : listed;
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
                  // Not started once cancelled: only a download already
                  // running is left to finish unwaited.
                  group.throwIfAborted();
                  return fs.promises.writeFile(
                     archivePath,
                     await unlessAborted(file.download(), group).catch(failed),
                  );
               });
            },
            redactLocation(gcsPath),
            // Stops the extract too, as it stops the download.
            signal,
         );
         logger.info(
            `Downloaded GCS zip file ${loggedLocation(gcsPath)} to ${absoluteDirPath}`,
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
            // Strip a leading `/` (prefix without trailing slash), which
            // `safeJoinUnderRoot` would reject as absolute.
            const relativePath = file.name
               .replace(prefix, "")
               .replace(/^\/+/, "");
            return {
               file,
               name: file.name,
               relativePath,
               absolutePath: safeJoinUnderRoot(absoluteDirPath, relativePath),
            };
         });
      // Every started file's directory work settles before a failure is
      // answered, and the first failure stops the others' downloads being
      // waited on (see settledOrThrow).
      await settledOrThrow(entries, signal, async (entry, group) => {
         await fs.promises.mkdir(path.dirname(entry.absolutePath), {
            recursive: true,
         });
         // Not started once cancelled: only a download already running is
         // left to finish unwaited.
         group.throwIfAborted();
         return fs.promises.writeFile(
            entry.absolutePath,
            await unlessAborted(entry.file.download(), group).catch(failed),
         );
      });
      logger.info(
         `Downloaded GCS directory ${loggedLocation(gcsPath)} to ${absoluteDirPath}`,
      );
   }
}
