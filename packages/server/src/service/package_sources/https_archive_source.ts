// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import * as path from "path";
import { PackageArchiveInvalidError } from "../../errors";
import { logger } from "../../logger";
import { assertSafeEnvironmentPath } from "../../path_safety";
import { redactLocation } from "../../redaction";
import { isAzureIdentityURL } from "../azure_blob";
import { isGitHubURL } from "./git_source";
import { type HttpsFetch, httpsGet } from "./https_fetch";
import {
   asFetchFailure,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { capped, downloadAndUnzip, MAX_ARCHIVE_BYTES, writeBody } from "./zip";

/** A zip's first bytes: a local file header, or the end record of an empty one. */
const ZIP_MAGIC = [Buffer.from("PK\x03\x04"), Buffer.from("PK\x05\x06")];

/** A non-GitHub `https://` location, bar an Azure Blob URL read as the server's Azure identity (one with a SAS query is a signed archive), whose path, query ignored, ends in `.zip`; read from the text, so one the parser rejects still fails as a download. */
export function isHttpsArchiveURL(location: string): boolean {
   return (
      /^https:\/\//i.test(location) &&
      !isGitHubURL(location) &&
      !isAzureIdentityURL(location) &&
      /\.zip$/i.test(location.replace(/[\t\n\r]/g, "").split(/[?#]/)[0])
   );
}

/** One `.zip` fetched over https and extracted as a `gs://` or `s3://` one is; the URL's query never leaves {@link httpsGet}. */
export class HttpsArchivePackageSource implements PackageSource {
   constructor(
      private readonly fetchImpl: HttpsFetch,
      private readonly maxBytes = MAX_ARCHIVE_BYTES,
   ) {}

   async fetch(
      location: string,
      absoluteDirPath: string,
      opts?: Pick<PackageFetchOptions, "signal">,
   ): Promise<void> {
      assertSafeEnvironmentPath(absoluteDirPath);
      const named = redactLocation(location);
      const archivePath = `${absoluteDirPath}.zip`;
      const signal = opts?.signal;
      signal?.throwIfAborted();
      await downloadAndUnzip(
         archivePath,
         async () => {
            await fs.promises.mkdir(path.dirname(archivePath), {
               recursive: true,
            });
            const unanswered = asFetchFailure(location, signal);
            const { body } = await httpsGet(
               location,
               "the package",
               this.fetchImpl,
               signal,
            ).catch(unanswered);
            if (!body) throw notAZip(named);
            await writeBody(
               {
                  transformToWebStream: () =>
                     capped(body, named, this.maxBytes),
               },
               archivePath,
            ).catch(unanswered);
            await assertZip(named, archivePath);
         },
         named,
         signal,
      );
      logger.info(`Downloaded package archive ${named} to ${absoluteDirPath}`);
   }
}

function notAZip(named: string): PackageArchiveInvalidError {
   return new PackageArchiveInvalidError(
      `${named} did not answer with a zip archive`,
   );
}

async function assertZip(named: string, archivePath: string): Promise<void> {
   const file = await fs.promises.open(archivePath, "r");
   try {
      const head = Buffer.alloc(4);
      await file.read(head, 0, 4, 0);
      if (!ZIP_MAGIC.some((magic) => magic.equals(head))) {
         throw notAZip(named);
      }
   } finally {
      await file.close();
   }
}
