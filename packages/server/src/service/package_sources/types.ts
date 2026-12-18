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
   type FetchFailureClass,
   HttpFetchError,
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
 * The key prefix of a GCS or S3 package folder: the location's path with a
 * trailing `/`, so `sales` lists `sales/…` and not `sales-old/…`. An empty
 * path (the whole bucket) stays empty.
 */
export function folderKeyPrefix(locationPath: string): string {
   return locationPath === "" || locationPath.endsWith("/")
      ? locationPath
      : `${locationPath}/`;
}

/**
 * An object's path within the folder `folder` (from folderKeyPrefix), or
 * undefined for an object outside it. Leading `/`s are stripped
 * (`sales//a`), which `safeJoinUnderRoot` would reject as absolute.
 */
export function pathInFolder(
   objectName: string,
   folder: string,
): string | undefined {
   if (!objectName.startsWith(folder)) return undefined;
   return objectName.slice(folder.length).replace(/^\/+/, "");
}

/**
 * How many objects of a GCS or S3 folder are transferred at once. Each
 * transfer holds a response body and an open file until it ends, so a folder
 * of more objects than the process may hold descriptors for would otherwise
 * fail with EMFILE.
 */
export const FOLDER_DOWNLOAD_CONCURRENCY = 8;

/**
 * Runs `task` for each of `items` as one group, at most `concurrency` at a
 * time, waits for every started task to settle, then throws the first
 * failure, if any. The group's signal, which each task waits on its network
 * calls with, aborts at the first failure as well as with `signal`: no
 * further task is started, and a sibling still transferring stops being
 * waited on (an S3 request is aborted), so one object's failure is answered
 * at once, not after the slowest download. Its filesystem work (a directory
 * being made, a body being written) still settles first, since the caller
 * then removes the staging tree, which that work would otherwise outlive.
 */
export async function settledOrThrow<T>(
   items: readonly T[],
   signal: AbortSignal | undefined,
   task: (item: T, groupSignal: AbortSignal) => Promise<unknown>,
   concurrency: number = FOLDER_DOWNLOAD_CONCURRENCY,
): Promise<void> {
   const group = new AbortController();
   const onAbort = () => group.abort(signal?.reason);
   if (signal?.aborted) onAbort();
   else signal?.addEventListener("abort", onAbort, { once: true });
   let failure: { reason: unknown } | undefined;
   let next = 0;
   // Each worker takes the next item once its last one has settled, so no
   // more than `concurrency` transfers hold a body and a file at once.
   const worker = async () => {
      while (!group.signal.aborted && next < items.length) {
         const item = items[next++];
         try {
            await task(item, group.signal);
         } catch (error) {
            // The first failure is the group's answer; a sibling stopped
            // by it rejects with it too.
            failure ??= { reason: error };
            group.abort(error);
         }
      }
   };
   try {
      await Promise.all(
         Array.from(
            { length: Math.max(1, Math.min(concurrency, items.length)) },
            worker,
         ),
      );
   } finally {
      signal?.removeEventListener("abort", onAbort);
   }
   if (failure) throw failure.reason;
   // Cancelled between tasks, with items never started: the fetch is not
   // whole, so it is answered with the cancel.
   if (next < items.length) throw group.signal.reason;
}

/**
 * One way of bringing a package location to a directory on disk: a git
 * clone, a GCS, S3 or Azure Blob Storage prefix (or .zip), or a local
 * directory (or .zip).
 * `fetch` replaces whatever `targetDir` held with the package's files.
 */
export interface PackageSource {
   fetch(
      location: string,
      targetDir: string,
      opts: PackageFetchOptions,
   ): Promise<void | PackageFetched>;
}

/** What a fetch learned of where the files it brought came from. */
export interface PackageFetched {
   /**
    * The branch or tag a GitHub `/tree/<ref>` location was cloned at: the
    * ref it names, or the repository's default branch when that ref is no
    * branch or tag of it (#2225). Recorded on the version, whose load warns
    * when it differs from the location's ref.
    */
   gitRef?: string;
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
 * failure (classifyFetchFailure), which stays a 500. A caller that classified the
 * failure itself (a git clone, by git's text) passes it, so no status is made up.
 */
export function asFetchFailure(
   location: string,
   signal: AbortSignal | undefined,
): (error: unknown, classified?: FetchFailureClass) => never {
   return (error, classified) => {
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
      // This disk's own failure (the archive's write, an SDK's credentials
      // read): its code and syscall, which the mappers name, and no path of the
      // server's; the cause stays for the log.
      const disk = !(error instanceof HttpFetchError)
         ? filesystemAccessFailure(error)
         : undefined;
      if (disk) {
         throw Object.assign(
            new Error(
               `Could not use the disk for the package from ${named}: ${disk.code}`,
               { cause: error },
            ),
            { code: disk.code, syscall: disk.syscall },
         );
      }
      const failure = classified ?? classifyFetchFailure(error);
      if (failure === undefined) throw error;
      const detail = error as {
         name?: string;
         status?: number;
         statusCode?: number;
         $metadata?: { httpStatusCode?: number };
      };
      logger.warn(
         `Failed to download the package from ${loggedLocation(location)}`,
         {
            failure,
            status:
               detail.status ??
               detail.$metadata?.httpStatusCode ??
               detail.statusCode ??
               (typeof (error as { code?: unknown }).code === "number"
                  ? (error as { code: number }).code
                  : undefined),
            errorName: detail.name,
            // The error's own code, or its cause's; none is none, never a stand-in text.
            code: [
               (error as { cause?: { code?: unknown } }).cause?.code,
               (error as { code?: unknown }).code,
            ].find((value) => typeof value === "string"),
         },
      );
      throw new PackageFetchFailedError(
         `Could not download the package from ${named}: ${fetchFailureWords(failure, error)}.`,
         failure,
         { cause: error },
      );
   };
}

/** An object-store location as a log line names it: a bucket and key carry no credential, but userinfo, a query or a fragment appended to one might. The stored location stays as written. */
export function loggedLocation(location: string): string {
   return redactLocation(location.split(/[?#]/)[0], { anyScheme: true });
}

/** A location with nothing under it: refused, as an object store that answers 404 is. */
export function nothingAt(location: string): PackageFetchFailedError {
   return new PackageFetchFailedError(
      `Could not download the package from ${redactLocation(location)}: ${fetchFailureWords("refused")}.`,
      "refused",
   );
}
