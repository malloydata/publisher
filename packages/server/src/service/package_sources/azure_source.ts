// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ContainerClient } from "@azure/storage-blob";
import * as fs from "fs";
import * as path from "path";
import {
   type AzureBlobServiceFactory,
   isAzureNotFound,
   parseAzureBlobLocation,
} from "../azure_blob";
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
import { downloadAndUnzip } from "./zip";

/**
 * The blobs under `prefix`, every page of them. An ADLS Gen2 (hierarchical
 * namespace) account lists each directory as an empty blob marked
 * `hdi_isfolder`; those are left out, as is any name ending in `/`.
 */
async function listBlobNames(
   container: ContainerClient,
   prefix: string,
   signal: AbortSignal | undefined,
): Promise<string[]> {
   const names: string[] = [];
   for await (const blob of container.listBlobsFlat({
      ...(prefix && { prefix }),
      includeMetadata: true,
      ...(signal && { abortSignal: signal }),
   })) {
      if (blob.name.endsWith("/") || blob.metadata?.hdi_isfolder === "true") {
         continue;
      }
      names.push(blob.name);
   }
   return names;
}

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

/** Every blob under an Azure folder, or one archive extracted. */
export class AzureBlobPackageSource implements PackageSource {
   /** `client` builds an account's client on use, so construction does no I/O. */
   constructor(private readonly client: AzureBlobServiceFactory) {}

   async fetch(
      location: string,
      absoluteDirPath: string,
      { environmentName, signal }: PackageFetchOptions,
   ): Promise<void> {
      signal?.throwIfAborted();
      assertSafeEnvironmentPath(absoluteDirPath);
      const {
         accountUrl,
         container,
         path: blobPath,
      } = parseAzureBlobLocation(location);
      const containerClient =
         this.client(accountUrl).getContainerClient(container);
      const notFound = (error: unknown) =>
         isAzureNotFound(error)
            ? new EnvironmentNotFoundError(
                 `Environment ${environmentName} not found in ${location}`,
              )
            : error;

      if (blobPath.endsWith(".zip")) {
         // One archive, extracted beside itself into the target, then removed.
         const zipFilePath = `${absoluteDirPath}.zip`;
         await downloadAndUnzip(zipFilePath, async () => {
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
               throw notFound(error);
            });
         });
         logger.info(
            `Downloaded Azure zip file ${location} to ${absoluteDirPath}`,
         );
         return;
      }

      // A folder matches by whole segments: `.../sales` never takes the
      // blobs of a sibling `.../sales-old/`. Trailing `/`s are trimmed by a
      // loop, not a regex, which backtracks on a long run of them.
      let folder = blobPath;
      while (folder.endsWith("/")) folder = folder.slice(0, -1);
      const prefix = folder ? `${folder}/` : "";
      const names = await unlessAborted(
         listBlobNames(containerClient, prefix, signal),
         signal,
      ).catch((error: unknown) => {
         throw notFound(error);
      });
      if (names.length === 0) {
         throw new EnvironmentNotFoundError(
            `Environment ${environmentName} not found in ${location}`,
         );
      }
      await fs.promises.rm(absoluteDirPath, { recursive: true, force: true });
      await fs.promises.mkdir(absoluteDirPath, { recursive: true });
      // Every file's directory work settles before a failure is answered,
      // and the first failure aborts the others' requests (see
      // settledOrThrow).
      await settledOrThrow(names, signal, async (name, group) => {
         const absoluteFilePath = safeJoinUnderRoot(
            absoluteDirPath,
            name.slice(prefix.length),
         );
         await fs.promises.mkdir(path.dirname(absoluteFilePath), {
            recursive: true,
         });
         // Not started once cancelled.
         group.throwIfAborted();
         // A blob removed after the listing is not found, as a missing
         // archive or an empty folder is.
         await downloadBlob(
            containerClient,
            name,
            absoluteFilePath,
            group,
         ).catch((error: unknown) => {
            throw notFound(error);
         });
      });
      logger.info(
         `Downloaded Azure directory ${location} to ${absoluteDirPath}`,
      );
   }
}
