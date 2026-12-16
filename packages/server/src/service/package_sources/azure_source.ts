// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DefaultAzureCredential, type TokenCredential } from "@azure/identity";
import {
   BlobServiceClient,
   RestError,
   type ContainerClient,
} from "@azure/storage-blob";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError, EnvironmentNotFoundError } from "../../errors";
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

/** Builds the Blob service client for one storage account's endpoint. */
export type AzureBlobServiceFactory = (accountUrl: string) => BlobServiceClient;

let credential: TokenCredential | undefined;

/**
 * The real client: the account's endpoint, signed in as the server's own
 * Azure identity (DefaultAzureCredential: workload identity on AKS, a managed
 * identity, a service principal in AZURE_* variables, or the Azure CLI's
 * sign-in), as the GCS and S3 sources use the host's own credentials. One
 * credential for the process, so its token is cached across fetches.
 */
export function defaultAzureBlobService(accountUrl: string): BlobServiceClient {
   credential ??= new DefaultAzureCredential();
   return new BlobServiceClient(accountUrl, credential);
}

/**
 * An Azure Blob Storage location (a `.zip` blob is one archive): either
 * `https://<account>.blob.core.windows.net/<container>[/<path>]` or
 * `abfss://<container>@<account>.dfs.core.windows.net[/<path>]`. Claimed by
 * its host, so a malformed one is refused by {@link parseAzureBlobLocation}
 * with a reason rather than treated as a Git URL.
 */
export function isAzureBlobURL(location: string): boolean {
   return (
      location.startsWith("abfss://") ||
      /^https:\/\/[^/?#]+\.blob\.core\.windows\.net(?:[/?#]|$)/i.test(location)
   );
}

/** Where an Azure location's blobs are: the account endpoint, container and path. */
export interface AzureBlobLocation {
   /** `https://<account>.blob.core.windows.net` */
   accountUrl: string;
   container: string;
   /** A blob name, or a folder of blobs; empty for the whole container. */
   path: string;
}

const ACCOUNT = "[a-z0-9]{3,24}";
const CONTAINER = "[a-z0-9][a-z0-9-]{1,61}[a-z0-9]";
const HTTPS_FORM = new RegExp(
   `^https://(${ACCOUNT})\\.blob\\.core\\.windows\\.net/(${CONTAINER})(?:/(.*))?$`,
);
const ABFSS_FORM = new RegExp(
   `^abfss://(${CONTAINER})@(${ACCOUNT})\\.dfs\\.core\\.windows\\.net(?:/(.*))?$`,
);

/**
 * Parse an Azure package location. A query is refused, and not quoted back:
 * the location is stored and returned as the package's `location`, so a SAS
 * token in it would be handed to every reader. The server reads with its own
 * Azure identity instead.
 */
export function parseAzureBlobLocation(location: string): AzureBlobLocation {
   if (/[?#]/.test(location)) {
      throw new BadRequestError(
         "An Azure package location carries no query or fragment (such as a SAS token): Publisher reads it as its own Azure identity, which needs Storage Blob Data Reader on the container.",
      );
   }
   const https = HTTPS_FORM.exec(location);
   const abfss = https ? null : ABFSS_FORM.exec(location);
   if (!https && !abfss) {
      throw new BadRequestError(
         `Invalid Azure package location "${location}": use https://<account>.blob.core.windows.net/<container>/<path> or abfss://<container>@<account>.dfs.core.windows.net/<path>.`,
      );
   }
   const [account, container, rest] = https
      ? [https[1], https[2], https[3]]
      : [abfss![2], abfss![1], abfss![3]];
   return {
      accountUrl: `https://${account}.blob.core.windows.net`,
      container,
      path: (rest ?? "").replace(/^\/+/, ""),
   };
}

function isNotFound(error: unknown): boolean {
   return error instanceof RestError && error.statusCode === 404;
}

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
   const out = await fs.promises.open(filePath, "w").catch((error: unknown) => {
      (body as { destroy?: (e: unknown) => void }).destroy?.(error);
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
         isNotFound(error)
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
         await downloadBlob(containerClient, name, absoluteFilePath, group);
      });
      logger.info(
         `Downloaded Azure directory ${location} to ${absoluteDirPath}`,
      );
   }
}
