// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import { toList } from "../service/compile/saves/version_to_list";
import { Package } from "../service/package/package";

/**
 * `load`'s result, after the listing it asked a load worker for has also run
 * on this thread: the same job over the same saves. For a spec that watches,
 * with a spy of its own, a step of the listing that a worker runs, where the
 * spy does not reach.
 */
export async function listedHere<T>(load: () => Promise<T>): Promise<T> {
   const asked = spyOn(Package, "listOnWorker");
   let loaded: T;
   // Read before the spy is restored, which empties its calls.
   let jobs: Parameters<typeof Package.listOnWorker>[0][];
   try {
      loaded = await load();
   } finally {
      jobs = asked.mock.calls.map(([job]) => job);
      asked.mockRestore();
   }
   if (jobs.length !== 1) {
      throw new Error(
         `The load asked a worker for ${jobs.length} listings, not one.`,
      );
   }
   await Package.listVersion(toList(jobs[0]!));
   return loaded;
}
