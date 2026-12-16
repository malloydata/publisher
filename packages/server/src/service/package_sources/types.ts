// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   BadRequestError,
   fetchFailureWords,
   filesystemAccessFailure,
   PackageFetchFailedError,
   PackageVersionError,
   PayloadTooLargeError,
} from "../../errors";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import {
   classifyFetchFailure,
   HttpFetchError,
   transportCode,
} from "./https_fetch";

/** What a fetch needs to know beyond the location: who asked, for messages. */
export interface PackageFetchOptions {
   /** Named in a "not found" error. */
   environmentName: string;
   /** Named in a "not found" error. */
   packageName: string;
   /**
    * Labels the clone progress line (`[env] cloning owner/repo (pkgs)`).
    * Omitted on the publish path, which labels a clone by the repo alone.
    */
   progress?: { environmentName?: string; packageNames?: string[] };
   /**
    * Cancels the fetch: a clone's git process is killed, and an object
    * store's requests are aborted or stop being waited on.
    */
   signal?: AbortSignal;
}

/**
 * `work`, or the signal's reason once it aborts first: for a client call
 * that takes no signal of its own, which is then no longer waited on.
 */
export function unlessAborted<T>(
   work: Promise<T>,
   signal: AbortSignal | undefined,
): Promise<T> {
   if (!signal) return work;
   if (signal.aborted) {
      work.catch(() => undefined);
      return Promise.reject(signal.reason);
   }
   let onAbort: (() => void) | undefined;
   const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason);
      signal.addEventListener("abort", onAbort, { once: true });
   });
   work.catch(() => undefined);
   return Promise.race([work, aborted]).finally(() =>
      signal.removeEventListener("abort", onAbort!),
   );
}

/**
 * Waits for every one of `tasks` to settle, then throws the first failure,
 * if any: a cancel rejects one task at once, and its caller removes the
 * staging tree, which a directory another task was still making would
 * otherwise outlive.
 */
export async function settledOrThrow(tasks: Promise<unknown>[]): Promise<void> {
   const settled = await Promise.allSettled(tasks);
   const failed = settled.find((s) => s.status === "rejected");
   if (failed) throw (failed as PromiseRejectedResult).reason;
}

/**
 * One way of bringing a package location to a directory on disk: a git
 * clone, a GCS or S3 prefix (or .zip), or a local directory (or .zip).
 * `fetch` replaces whatever `targetDir` held with the package's files.
 */
export interface PackageSource {
   fetch(
      location: string,
      targetDir: string,
      opts: PackageFetchOptions,
   ): Promise<void>;
}

/**
 * The one wrapper of a failed location read, for an object store's SDK call
 * and an https download alike, passed to `.catch`: a failure that is a
 * transport failure is a {@link PackageFetchFailedError} (424 when the
 * location refused, 502 when it could not be reached), the message naming the
 * class and never the status or text, which go to the log with the status and
 * the SDK's error name; the cause is kept for the log. A cancelled load's own
 * reason, a refusal already ours (a 413, a bad archive, a location the URL
 * parser rejects, which is a 400 `INVALID_REQUEST`) and this disk's own
 * failure (its path left out) pass; so does anything that is no transport
 * failure (classifyFetchFailure), which stays a 500.
 */
export function asFetchFailure(
   location: string,
   signal: AbortSignal | undefined,
): (error: unknown) => never {
   return (error) => {
      if (signal?.aborted) throw signal.reason ?? error;
      const named = redactLocation(location);
      if (
         error instanceof PayloadTooLargeError ||
         error instanceof BadRequestError ||
         error instanceof PackageFetchFailedError ||
         error instanceof PackageVersionError
      ) {
         throw error;
      }
      if (error instanceof HttpFetchError && error.code === "ERR_INVALID_URL") {
         throw new PackageVersionError(
            "INVALID_REQUEST",
            `The package location ${named} is not a valid URL.`,
         );
      }
      // This disk's own failure: the code, and no path of the server's.
      if (
         !(error instanceof HttpFetchError) &&
         filesystemAccessFailure(error)
      ) {
         throw Object.assign(
            new Error(
               `Could not write the package archive from ${named}: ${transportCode(error)}`,
            ),
            { code: (error as { code?: unknown }).code },
         );
      }
      const failure = classifyFetchFailure(error);
      if (failure === undefined) throw error;
      const detail = error as {
         name?: string;
         status?: number;
         $metadata?: { httpStatusCode?: number };
      };
      logger.warn(`Failed to download the package from ${named}`, {
         failure,
         status:
            detail.status ??
            detail.$metadata?.httpStatusCode ??
            (typeof (error as { code?: unknown }).code === "number"
               ? (error as { code: number }).code
               : undefined),
         errorName: detail.name,
         // The error's own code, or its cause's; none is none, never a stand-in text.
         code: [
            (error as { cause?: { code?: unknown } }).cause?.code,
            (error as { code?: unknown }).code,
         ].find((value) => typeof value === "string"),
      });
      throw new PackageFetchFailedError(
         `Could not download the package from ${named}: ${fetchFailureWords(failure)}.`,
         failure,
         { cause: error },
      );
   };
}

/** A location with nothing under it: refused, as an object store that answers 404 is. */
export function nothingAt(location: string): PackageFetchFailedError {
   return new PackageFetchFailedError(
      `Could not download the package from ${redactLocation(location)}: ${fetchFailureWords("refused")}.`,
      "refused",
   );
}
