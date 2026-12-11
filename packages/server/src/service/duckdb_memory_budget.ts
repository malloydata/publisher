// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the DuckDB instances this process holds could, together, reach
 * more memory than it has.
 *
 * Each instance's `memory_limit` caps what it may hold, fixed when it opens
 * (config.ts `getDuckDBMemoryLimit`, derived from the memory ceiling when the
 * operator sets none). DuckDB reserves nothing up front, so an idle instance
 * costs little; but caches grow toward the cap as an instance serves, and it
 * is the SUM of the caps that has to fit under the ceiling. This module sums
 * them: once after the boot load (a warning), and on every `/status` read
 * (`duckdbMemoryOvercommit`, present only when the sum exceeds the ceiling).
 */

import {
   duckDBByteSize,
   duckDBMemoryLimitSource,
   type DuckDBMemoryLimitSource,
   getDuckDBDestinationMemoryLimit,
   getDuckDBMemoryLimit,
   memoryCeiling,
   type MemoryCeilingSource,
} from "../config";
import { logger } from "../logger";
import { openDuckDBInstancesByOwner } from "./duckdb_instance_sharing";

/**
 * DuckDB's own `memory_limit` default, as a share of the memory it detects:
 * what an instance may reach under `off`.
 */
const DUCKDB_DEFAULT_LIMIT_FRACTION = 0.8;

/** What the sum is made of: counts by owner, and the cap of each kind. */
export interface DuckDBMemoryCommitmentInput {
   /** Open instances by owner (`openDuckDBInstancesByOwner`). */
   instancesByOwner: ReadonlyMap<string, number>;
   /**
    * Package copies held in memory (unversioned packages and loaded
    * versions): each opens a sandbox on its first statement, so the expected
    * sandboxes are at least this many even before they open.
    */
   loadedPackageCopies: number;
   /** The `memory_limit` of an instance that is not a destination's; undefined under `off`. */
   instanceLimitBytes: number | undefined;
   /** The `memory_limit` of a storage destination's instance; undefined under `off`. */
   destinationLimitBytes: number | undefined;
   ceilingBytes: number;
}

/** The sum of the caps, over the instances expected now. */
export interface DuckDBMemoryCommitment {
   /** Instances counted: the open ones, the package copies' sandboxes not yet open, and the metadata store. */
   instances: number;
   committedBytes: number;
}

/**
 * Sum the caps of the instances expected now: each open instance, a sandbox
 * for every loaded package copy whose own has not opened yet, and the
 * metadata store (not a db-duckdb instance, so not in the counts). An
 * instance under `off` is counted at DuckDB's own default, 80% of the
 * ceiling. Pure.
 */
export function duckDBMemoryCommitment(
   input: DuckDBMemoryCommitmentInput,
): DuckDBMemoryCommitment {
   const uncapped = Math.floor(
      input.ceilingBytes * DUCKDB_DEFAULT_LIMIT_FRACTION,
   );
   const instanceCap = input.instanceLimitBytes ?? uncapped;
   const destinationCap = input.destinationLimitBytes ?? uncapped;
   let destinations = 0;
   let others = 0;
   for (const [owner, count] of input.instancesByOwner) {
      if (owner === "destination") destinations += count;
      else if (owner !== "package") others += count;
   }
   const sandboxes = Math.max(
      input.instancesByOwner.get("package") ?? 0,
      input.loadedPackageCopies,
   );
   const metadataStore = 1;
   const instances = destinations + others + sandboxes + metadataStore;
   return {
      instances,
      committedBytes:
         destinations * destinationCap +
         (others + sandboxes + metadataStore) * instanceCap,
   };
}

/** `/status`'s `duckdbMemoryOvercommit` (name pending sign-off). */
export interface DuckDBMemoryOvercommit {
   /** The `memory_limit` every instance but a storage destination's opens with; absent under `off`. */
   memoryLimit?: string;
   memoryLimitSource: DuckDBMemoryLimitSource;
   instances: number;
   committedBytes: number;
   memoryCeilingBytes: number;
   memoryCeilingSource: MemoryCeilingSource;
}

function bytesOf(size: string | undefined): number | undefined {
   if (size === undefined) return undefined;
   try {
      return duckDBByteSize(size);
   } catch {
      return undefined;
   }
}

/**
 * The caps of this process's DuckDB instances against its memory ceiling,
 * when their sum exceeds it; undefined when it fits. Reads only memory and
 * the settings, so `/status` can call it on every poll.
 */
export function duckDBMemoryOvercommit(
   loadedPackageCopies: number,
   instancesByOwner: ReadonlyMap<string, number> = openDuckDBInstancesByOwner(),
): DuckDBMemoryOvercommit | undefined {
   const ceiling = memoryCeiling();
   const memoryLimit = getDuckDBMemoryLimit();
   const { instances, committedBytes } = duckDBMemoryCommitment({
      instancesByOwner,
      loadedPackageCopies,
      instanceLimitBytes: bytesOf(memoryLimit),
      destinationLimitBytes: bytesOf(getDuckDBDestinationMemoryLimit()),
      ceilingBytes: ceiling.bytes,
   });
   if (committedBytes <= ceiling.bytes) return undefined;
   return {
      ...(memoryLimit !== undefined ? { memoryLimit } : {}),
      memoryLimitSource: duckDBMemoryLimitSource(),
      instances,
      committedBytes,
      memoryCeilingBytes: ceiling.bytes,
      memoryCeilingSource: ceiling.source,
   };
}

/**
 * Warn, once the boot load is done, when the instances' caps exceed the
 * memory ceiling; and log the limit in force either way.
 */
export function warnIfDuckDBMemoryOvercommitted(
   loadedPackageCopies: number,
): void {
   const over = duckDBMemoryOvercommit(loadedPackageCopies);
   if (!over) return;
   const mib = (bytes: number) => `${Math.round(bytes / (1024 * 1024))} MiB`;
   logger.warn(
      `DuckDB memory is overcommitted: ${over.instances} DuckDB instances may hold ` +
         `${mib(over.committedBytes)} together, more than the ${mib(over.memoryCeilingBytes)} ` +
         `memory ceiling (${over.memoryCeilingSource}), so the process can be OOM-killed ` +
         `while each instance is inside its own memory_limit ` +
         `(${over.memoryLimit ?? "DuckDB's per-instance default"}, ${over.memoryLimitSource}). ` +
         `Lower duckdb.memoryLimit, or raise duckdb.memoryBudgetInstances when it is derived, ` +
         `or give the process more memory. /status reports this as duckdbMemoryOvercommit.`,
      { ...over },
   );
}
