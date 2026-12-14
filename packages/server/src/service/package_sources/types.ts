// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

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
