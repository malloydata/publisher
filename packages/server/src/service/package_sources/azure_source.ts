// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ContainerClient } from "@azure/storage-blob";
import * as fs from "fs";
import * as path from "path";
import {
   type AzureBlobServiceFactory,
   isAzureNotFound,
   parseAzureBlobLocation,
} from "./azure_blob";
import { BadRequestError } from "../../errors";
import { logger } from "../../logger";
import { assertSafeEnvironmentPath } from "../../path_safety";
import { redactLocation } from "../../redaction";
import {
   asFetchFailure,
   nothingAt,
   type PackageFetchOptions,
   type PackageSource,
} from "./types";
import { unlessAborted } from "../core/unless_aborted";
import { downloadAndUnzip } from "./zip";

/**
 * Download one blob to `filePath`, chunk by chunk, each write awaited, as the
 * S3 source writes a body (nothing waits on a stream's `drain`). The request
 * is aborted with `signal`, which ends the body stream; an error mid-transfer
 * closes the file and rejects.
 */
async function downloadBlob(
   container: ContainerClient,
   name: string,
   filePath: string,
   signal: AbortSignal | undefined,
): Promise<void> {
   const response = await unlessAborted(
      container
         .getBlobClient(name)
         .download(0, undefined, signal ? { abortSignal: signal } : {}),
      signal,
   );
   const body = response.readableStreamBody;
   if (!body) {
      throw new Error(`Azure returned no content for blob "${name}"`);
   }
   // Held from the moment the body arrives: an error the body emits before the
   // loop below starts reading (the network, or the destroy after a failed
   // open) would otherwise be an unhandled stream error, which ends the
   // process. The loop still rejects with it: a stream that errored before
   // iteration rejects its iterator with that error.
   body.on("error", () => undefined);
   const out = await fs.promises.open(filePath, "w").catch((error: unknown) => {
      // Destroyed without the open's error: the fetch rejects with it below,
      // and the body has nothing to report.
      (body as { destroy?: () => void }).destroy?.();
      throw error;
   });
   try {
      // Leaving the loop by a throw destroys the stream.
      for await (const chunk of body as AsyncIterable<Buffer | string>) {
         signal?.throwIfAborted();
         await out.writeFile(chunk);
      }
   } finally {
      await out.close();
   }
}

/**
 * One package archive in Azure Blob Storage, downloaded and extracted. A
 * package in Azure is always a single `.zip` blob: a location naming a folder,
 * or anything else, is refused rather than read blob by blob.
 */
export class AzureBlobPackageSource implements PackageSource {
   /** `client` builds an account's client on use, so construction does no I/O. */
   constructor(private readonly client: AzureBlobServiceFactory) {}

   async fetch(
      location: string,
      absoluteDirPath: string,
      { signal }: PackageFetchOptions,
   ): Promise<void> {
      signal?.throwIfAborted();
      assertSafeEnvironmentPath(absoluteDirPath);
      const {
         accountUrl,
         container,
         path: blobPath,
      } = parseAzureBlobLocation(location);
      if (!/\.zip$/i.test(blobPath)) {
         throw new BadRequestError(
            "An Azure package location names one .zip archive: https://<account>.blob.core.windows.net/<container>/<path>.zip.",
         );
      }
      const containerClient =
         this.client(accountUrl).getContainerClient(container);
      const named = redactLocation(location);
      const failed = asFetchFailure(location, signal);

      // The archive, extracted beside itself into the target, then removed.
      const zipFilePath = `${absoluteDirPath}.zip`;
      await downloadAndUnzip(
         zipFilePath,
         async () => {
            await fs.promises.mkdir(path.dirname(zipFilePath), {
               recursive: true,
            });
            // Before the request: a cancel during the mkdir above starts no
            // credential lookup or request.
            signal?.throwIfAborted();
            await downloadBlob(
               containerClient,
               blobPath,
               zipFilePath,
               signal,
            ).catch((error: unknown) => {
               if (isAzureNotFound(error)) throw nothingAt(location);
               return failed(error);
            });
         },
         named,
         signal,
      );
      logger.info(`Downloaded Azure zip file ${named} to ${absoluteDirPath}`);
   }
}
