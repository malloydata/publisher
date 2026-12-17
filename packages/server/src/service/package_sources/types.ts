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
