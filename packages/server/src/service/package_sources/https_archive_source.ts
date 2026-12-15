// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import * as path from "path";
import {
   fetchFailureWords,
   PackageArchiveInvalidError,
   PackageFetchFailedError,
   PackageVersionError,
   PayloadTooLargeError,
} from "../../errors";
import { logger } from "../../logger";
import { assertSafeEnvironmentPath } from "../../path_safety";
import { redactLocation } from "../../redaction";
import { isGitHubURL } from "./git_source";
import {
   classifyFetchFailure,
   HttpFetchError,
   type HttpsFetch,
   httpsGet,
   transportCode,
} from "./https_fetch";
import type { PackageFetchOptions, PackageSource } from "./types";
import { downloadAndUnzip, writeBody } from "./zip";

/** A zip's first bytes: a local file header, or the end record of an empty one. */
const ZIP_MAGIC = [Buffer.from("PK\x03\x04"), Buffer.from("PK\x05\x06")];

/** The most an archive download may write: past it the download stops and the install is refused. */
const MAX_ARCHIVE_BYTES = 2 * 1024 ** 3;

/** A non-GitHub `https://` location whose path, query ignored, ends in `.zip`; read from the text, so one the parser rejects still fails as a download. */
export function isHttpsArchiveURL(location: string): boolean {
   return (
      location.startsWith("https://") &&
      !isGitHubURL(location) &&
      location
         .replace(/[\t\n\r]/g, "")
         .split(/[?#]/)[0]
         .endsWith(".zip")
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
            // A location that fails is `PACKAGE_FETCH_FAILED`, 424 when it
            // answered no and 502 when it could not be reached
            // (classifyFetchFailure), the message naming the class and never the
            // upstream status or errno; the log keeps them. This disk's own
            // failure (ENOSPC) is a 5xx with no reason, and an abort is the
            // load's, passing as raised.
            const unanswered = (error: unknown): never => {
               if (signal?.aborted) throw signal.reason ?? error;
               if (error instanceof PayloadTooLargeError) throw error;
               if (
                  error instanceof HttpFetchError &&
                  error.code === "ERR_INVALID_URL"
               ) {
                  throw new PackageVersionError(
                     "INVALID_REQUEST",
                     `The package location ${named} is not a valid URL.`,
                  );
               }
               // This disk's own failure: the code, and no path of the server's.
               if (
                  !(error instanceof HttpFetchError) &&
                  isLocalWriteError(error)
               ) {
                  throw Object.assign(
                     new Error(
                        `Could not write the package archive from ${named}: ${transportCode(error)}`,
                     ),
                     { code: (error as { code?: unknown }).code },
                  );
               }
               const failure = classifyFetchFailure(error);
               logger.warn(`Failed to download the package archive ${named}`, {
                  failure,
                  ...(error instanceof HttpFetchError &&
                  error.status !== undefined
                     ? { status: error.status }
                     : {}),
                  code: transportCode(error),
               });
               // A transport error's own text can carry the URL: only a redacted one is kept as the cause.
               throw new PackageFetchFailedError(
                  `Could not download the package from ${named}: ${fetchFailureWords(failure)}.`,
                  failure,
                  error instanceof HttpFetchError
                     ? { cause: error }
                     : undefined,
               );
            };
            const { body } = await httpsGet(
               location,
               "the package",
               this.fetchImpl,
               signal,
            ).catch(unanswered);
            await writeBody(
               {
                  transformToWebStream: () =>
                     capped(body!, named, this.maxBytes),
               },
               archivePath,
            ).catch(unanswered);
            await assertZip(named, archivePath);
         },
         named,
      );
      logger.info(`Downloaded package archive ${named} to ${absoluteDirPath}`);
   }
}

/** A failure of this disk's own file calls (a full disk), not of the transfer. */
function isLocalWriteError(error: unknown): boolean {
   const syscall = (error as { syscall?: unknown } | null)?.syscall;
   return (
      typeof syscall === "string" &&
      ["open", "write", "close", "mkdir", "rename", "unlink"].includes(syscall)
   );
}

/** `body` as it streams, failing with a 413 once it passes `maxBytes`, so an endless response stops at the cap; what an extract may then write is bounded by `EXTRACT_LIMITS`. */
function capped(
   body: ReadableStream<Uint8Array>,
   named: string,
   maxBytes: number,
): ReadableStream<Uint8Array> {
   let total = 0;
   return body.pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
         transform(chunk, controller) {
            total += chunk.byteLength;
            if (total > maxBytes) {
               controller.error(
                  new PayloadTooLargeError(
                     `The package archive at ${named} is over the ${maxBytes}-byte limit, which is fixed.`,
                  ),
               );
               return;
            }
            controller.enqueue(chunk);
         },
      }),
   );
}

async function assertZip(named: string, archivePath: string): Promise<void> {
   const file = await fs.promises.open(archivePath, "r");
   try {
      const head = Buffer.alloc(4);
      await file.read(head, 0, 4, 0);
      if (!ZIP_MAGIC.some((magic) => magic.equals(head))) {
         throw new PackageArchiveInvalidError(
            `${named} did not answer with a zip archive`,
         );
      }
   } finally {
      await file.close();
   }
}
