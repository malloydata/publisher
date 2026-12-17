// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as path from "path";
import { fileURLToPath } from "url";
import { BadRequestError, ManifestBindFailedError } from "../errors";
import { redactLocation } from "../redaction";
import {
   isAzureBlobObject,
   isAzureBlobURL,
   isAzureIdentityURL,
} from "../service/azure_blob";
import {
   fetchManifestEntries,
   type ManifestPreread,
} from "../service/materialization";

/** What a `manifestLocation` that is refused is told it may be. */
export const MANIFEST_LOCATION_FORMS =
   "a gs:// or s3:// URI, an https:// URL (an Azure Blob Storage one with no query, https://<account>.blob.core.windows.net/<container>/<path>, is read as the server's Azure identity; with a SAS query it is a signed link), a file:// URL or an absolute path to a build manifest";

/**
 * Whether `value` names a build manifest this server can read: a gs:// or
 * s3:// URI, an https:// URL (a signed one, for a caller with no cloud
 * identity, an Azure SAS link included; an Azure Blob Storage URL with no query
 * is read as the server's Azure identity and must name a blob), a file:// URL, or
 * an absolute path (a manifest on a mounted
 * volume), which are what the manifest loader reads. A relative path is not:
 * it would resolve against the server's working directory, which the caller
 * cannot know, so a manifest named that way could bind on one server and fail
 * on the next. A file URL must be written `file://`, the only form the loader
 * recognizes: it reads `file:/abs` as a relative path and binds nothing.
 */
export function isManifestLocation(value: string): boolean {
   if (/^(gs|s3):\/\/[^/]+\/./.test(value)) return true;
   // Before any other https URL: a blob URL with no query is the server's Azure identity's, and names a blob.
   if (isAzureIdentityURL(value)) return isAzureBlobObject(value);
   if (/^https:\/\/[^/?#\s]+/i.test(value)) return URL.canParse(value);
   if (value.startsWith("file://")) {
      try {
         return path.isAbsolute(fileURLToPath(value));
      } catch {
         return false;
      }
   }
   return !value.includes("://") && path.isAbsolute(value);
}

/** What a request's `manifestLocation` comes to: the location to store, log and answer, and the one-shot read of a signed URL. */
export interface ManifestRequest {
   /** A manifest location as stored; null serves live; undefined when the request names none. */
   location: string | null | undefined;
   /** Set when the request's URL carried a credential: the only holder of it. */
   preread?: ManifestPreread;
}

/**
 * A `manifestLocation` a request binds to: a manifest location (see
 * isManifestLocation), or null (also for an empty string) to serve live;
 * undefined when the request does not name one. Anything else is refused with
 * 400. An https URL is stored with a lower-case scheme and without userinfo,
 * query and fragment; when it carried any, `preread` reads the manifest with
 * them, once, for this request, so the credential is held nowhere else.
 */
export function versionManifestRequest(
   value: unknown,
   {
      absentNote = "",
      emptyClears = true,
   }: {
      /** Words between "null" and "to serve live" in the refusal, for a route that also reads an absent field as null. */
      absentNote?: string;
      /** A version's routes refuse an empty string, which a PATCH reads as unset. */
      emptyClears?: boolean;
   } = {},
): ManifestRequest {
   if (value === undefined) return { location: undefined };
   if (value === null || (emptyClears && value === "")) {
      return { location: null };
   }
   if (typeof value !== "string" || !isManifestLocation(value)) {
      throw new BadRequestError(
         `\`manifestLocation\` must be ${MANIFEST_LOCATION_FORMS}, or null ${absentNote}to serve live.`,
      );
   }
   const sent = value.replace(/^https:/i, "https:");
   const location = redactLocation(sent);
   // Not `location !== sent`: normalizing the host's case strips no credential.
   const url = sent.startsWith("https:") ? new URL(sent) : undefined;
   if (!url || !(url.username || url.password || url.search || url.hash)) {
      return { location };
   }
   return {
      location,
      preread: {
         location,
         read: (options) => fetchManifestEntries(sent, options),
      },
   };
}

/**
 * Whether `error` is a bind of `location`, which a PATCH echoed back from what
 * it stores, failing only because the bare URL cannot be read. An https link
 * (an Azure SAS one too) is stored without its signature, so after a restart
 * its echo reads the bare URL: the host refuses it, or an Azure one finds no
 * server identity. Such an echo changes nothing; every other failure is the
 * caller's to hear about.
 */
export function isUnreadableEcho(location: string, error: unknown): boolean {
   if (
      !/^https:/i.test(location) ||
      !(error instanceof ManifestBindFailedError)
   ) {
      return false;
   }
   return (
      error.fetchFailure === "refused" ||
      error.problem === "not_found" ||
      (isAzureBlobURL(location) && noServerIdentity(error.cause))
   );
}

/** DefaultAzureCredential is a chain: with no identity at all it throws an aggregate of its members' unavailable errors. */
function noServerIdentity(cause: unknown): boolean {
   const error = cause as { name?: string; errors?: unknown[] } | undefined;
   if (error?.name === "AggregateAuthenticationError") {
      return (
         Array.isArray(error.errors) &&
         error.errors.length > 0 &&
         error.errors.every(noServerIdentity)
      );
   }
   return error?.name === "CredentialUnavailableError";
}
