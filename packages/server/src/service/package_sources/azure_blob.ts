// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Azure Blob Storage as a place the server reads its own inputs from (a
 * package, a build manifest, an input contract), as it reads them from GCS
 * and S3: the two location forms, and a client signed in as the server's
 * own Azure identity.
 */

import { DefaultAzureCredential, type TokenCredential } from "@azure/identity";
import { BlobServiceClient, RestError } from "@azure/storage-blob";
import { BadRequestError } from "../../errors";
import { redactLocation } from "../../redaction";

/** Builds the Blob service client for one storage account's endpoint. */
export type AzureBlobServiceFactory = (accountUrl: string) => BlobServiceClient;

let credential: TokenCredential | undefined;

/**
 * The real client: the account's endpoint, signed in as the server's own
 * Azure identity (DefaultAzureCredential: workload identity on AKS, a managed
 * identity, a service principal in AZURE_* variables, or the Azure CLI's
 * sign-in), as the GCS and S3 readers use the host's own credentials. One
 * credential for the process, so its token is cached across reads.
 */
export function defaultAzureBlobService(accountUrl: string): BlobServiceClient {
   credential ??= new DefaultAzureCredential();
   return new BlobServiceClient(accountUrl, credential);
}

/**
 * An Azure Blob Storage location for a package, build manifest or input
 * contract: `https://<account>.blob.core.windows.net/<container>[/<path>]`.
 * Each is one blob, read whole, so the Blob endpoint is the form; the ADLS
 * Gen2 `abfss://` form belongs to DuckLake storage, whose engine writes
 * through it. Both are claimed here, by scheme or host, so an `abfss://` one
 * or a malformed one is refused by {@link parseAzureBlobLocation} with a
 * reason rather than read as some other kind of location.
 */
export function isAzureBlobURL(location: string): boolean {
   return (
      location.startsWith("abfss://") ||
      // `:443` and a trailing dot name the same host as the plain form.
      /^https:\/\/[^/?#]+\.blob\.core\.windows\.net\.?(?::443)?(?:[/?#]|$)/i.test(
         location,
      )
   );
}

/**
 * Whether the server claims `location` as its own Azure identity's: an Azure
 * location ({@link isAzureBlobURL}) bar a Blob URL that carries a query, which
 * is a SAS link, a signed https location read as any other is (the `?` is
 * looked for as the URL parser sees the text, which drops tabs and newlines).
 * Every `abfss://` string is claimed, so that {@link parseAzureBlobLocation}
 * refuses it with its reason rather than it being read as some other location.
 */
export function isAzureIdentityURL(location: string): boolean {
   return (
      isAzureBlobURL(location) &&
      (location.startsWith("abfss://") ||
         !location.replace(/[\t\n\r]/g, "").includes("?"))
   );
}

/** Where an Azure location's blobs are: the account endpoint, container and path. */
export interface AzureBlobLocation {
   /** `https://<account>.blob.core.windows.net` */
   accountUrl: string;
   account: string;
   container: string;
   /** A blob name, or a folder of blobs; empty for the whole container. */
   path: string;
}

const ACCOUNT = "[a-z0-9]{3,24}";
const CONTAINER = "[a-z0-9][a-z0-9-]{1,61}[a-z0-9]";
const HTTPS_FORM = new RegExp(
   `^https://(${ACCOUNT})\\.blob\\.core\\.windows\\.net\\.?(?::443)?/(${CONTAINER})(?:/(.*))?$`,
);

/** The form an Azure location takes, for an error that names it. */
export const AZURE_LOCATION_FORMS =
   "https://<account>.blob.core.windows.net/<container>/<path>";

/**
 * Parse an Azure location. A query is refused, and not quoted back: a
 * location is stored and returned (a package's `location`, a version's
 * manifest), so a SAS token in it would be handed to every reader. The
 * server reads with its own Azure identity instead.
 */
export function parseAzureBlobLocation(location: string): AzureBlobLocation {
   if (/[?#]/.test(location)) {
      throw new BadRequestError(
         "An Azure location read as the server's own Azure identity (which needs Storage Blob Data Reader on the container) carries no query or fragment. A package may also be a SAS link, but only to a .zip blob: its path must end in .zip.",
      );
   }
   if (location.startsWith("abfss://")) {
      throw new BadRequestError(
         `An abfss:// location is the form DuckLake storage takes; a package, build manifest or input contract in Azure is one blob, written ${AZURE_LOCATION_FORMS}.`,
      );
   }
   // The scheme and host are case-insensitive; a container and a blob name are not.
   const https = HTTPS_FORM.exec(
      location.replace(/^https:\/\/[^/?#]+/i, (head) => head.toLowerCase()),
   );
   if (!https) {
      throw new BadRequestError(
         `Invalid Azure location "${redactLocation(location)}": use ${AZURE_LOCATION_FORMS}.`,
      );
   }
   const [, account, container, rest] = https;
   // A `?` written %3F would put a SAS query in the blob's name, which is stored and answered.
   if (/%3f/i.test(rest ?? "")) {
      throw new BadRequestError(
         "An Azure location's path may not hold an encoded query (%3F): Publisher reads a location without a query as its own Azure identity.",
      );
   }
   // The path is URL text, as the portal and a browser copy it: `sales%20data`
   // names the folder `sales data`. A blob whose name holds a literal `%` is
   // written `%25`.
   let path: string;
   try {
      path = decodeURIComponent(rest ?? "");
   } catch {
      throw new BadRequestError(
         "An Azure location's path is URL text, and this one has a malformed percent-encoding: write a literal % as %25.",
      );
   }
   return {
      accountUrl: `https://${account}.blob.core.windows.net`,
      account,
      container,
      path: path.replace(/^\/+/, ""),
   };
}

/**
 * Whether `location` is a well-formed Azure location naming one blob (not a
 * folder, no query): what a manifest or a contract location may be.
 */
export function isAzureBlobObject(location: string): boolean {
   if (!isAzureBlobURL(location)) return false;
   try {
      const { path } = parseAzureBlobLocation(location);
      return path !== "" && !path.endsWith("/");
   } catch {
      return false;
   }
}

/** Whether Azure answered that the blob or its container does not exist. */
export function isAzureNotFound(error: unknown): boolean {
   return error instanceof RestError && error.statusCode === 404;
}

/**
 * One blob's content as a stream, the request aborted with `signal`. The
 * location must name a blob, not a folder. A missing blob or container
 * rejects with a 404 `RestError` ({@link isAzureNotFound}).
 */
export async function azureBlobObjectStream(
   location: string,
   signal?: AbortSignal,
   service: AzureBlobServiceFactory = defaultAzureBlobService,
): Promise<NodeJS.ReadableStream> {
   const { accountUrl, container, path } = parseAzureBlobLocation(location);
   if (!path || path.endsWith("/")) {
      throw new BadRequestError(
         `Azure location "${redactLocation(location)}" names a folder, not a blob.`,
      );
   }
   const response = await service(accountUrl)
      .getContainerClient(container)
      .getBlobClient(path)
      .download(0, undefined, signal ? { abortSignal: signal } : {});
   if (!response.readableStreamBody) {
      throw new Error(
         `Azure returned no content for ${redactLocation(location)}`,
      );
   }
   return response.readableStreamBody;
}
