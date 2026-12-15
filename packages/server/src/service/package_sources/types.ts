// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { fetchFailureWords, PackageFetchFailedError } from "../../errors";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import { classifyFetchFailure, transportCode } from "./https_fetch";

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
 * `rethrow` for an object store's SDK call: its failure is a
 * {@link PackageFetchFailedError} (424 when the location refused, 502 when it
 * could not be reached), the message naming the class and never the SDK's
 * status or text, which go to the log; a cancelled load's own reason passes.
 */
export function asFetchFailure(
   location: string,
   signal: AbortSignal | undefined,
): (error: unknown) => never {
   return (error) => {
      if (signal?.aborted) throw signal.reason ?? error;
      const failure = classifyFetchFailure(error);
      const named = redactLocation(location);
      logger.warn(`Failed to download the package from ${named}`, {
         failure,
         code: transportCode(error),
      });
      throw new PackageFetchFailedError(
         `Could not download the package from ${named}: ${fetchFailureWords(failure)}.`,
         failure,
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
