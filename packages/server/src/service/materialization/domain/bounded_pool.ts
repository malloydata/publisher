// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bounded pool: run tasks at most a given number at once, each started in
 * order as a slot frees, and answer their results in the tasks' order. The
 * one pool the catalog reads, the container reads and the extract describes
 * share. No I/O of its own.
 */

/**
 * Run `tasks`, at most `limit` at once, starting each in order as one
 * finishes; resolves with each task's result at its index, or rejects with
 * the first task that rejects (the tasks already started run on).
 */
export async function runBounded<R>(
   tasks: readonly (() => Promise<R>)[],
   limit: number,
): Promise<R[]> {
   const results: R[] = [];
   let next = 0;
   const worker = async () => {
      while (next < tasks.length) {
         const i = next++;
         results[i] = await tasks[i]();
      }
   };
   await Promise.all(
      Array.from({ length: Math.min(limit, tasks.length) }, worker),
   );
   return results;
}
