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
   detectedMemoryBytes,
   memoryCeiling,
   type MemoryCeilingSource,
} from "../../config";
import { logger } from "../../logger";
import { unclosedDeadDuckDBInstances } from "./duckdb_hard_close";
import {
   duckDBInstanceOwnCap,
   heldDuckDBInstanceCaps,
} from "./duckdb_instance_caps";
import {
   duckDBInstanceOwner,
   openDuckDBInstances,
   openDuckDBInstancesByOwner,
} from "./duckdb_instance_sharing";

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
    * Package sandboxes a lookup has built whose instance has not opened yet
    * (Environment.loadedPackageCopiesWithUnopenedSandbox): in no open-instance
    * count, each about to open. A copy that built none opens none.
    */
   unopenedSandboxes: number;
   /** The `memory_limit` of an instance that is not a destination's; undefined under `off`. */
   instanceLimitBytes: number | undefined;
   /** The `memory_limit` of a storage destination's instance; undefined under `off`. */
   destinationLimitBytes: number | undefined;
   ceilingBytes: number;
   /**
    * The memory DuckDB detects on its own (the cgroup or host memory, not
    * `memory.maxBytes`): an instance under `off` may reach 80% of it.
    */
   detectedBytes: number;
   /**
    * Open instances that set a cap of their own after they opened (an admin
    * load's session takes `admin.memoryLimit`), each counted in
    * `instancesByOwner` too: counted at its own cap instead of its owner's.
    */
   ownCaps?: readonly { owner: string; bytes: number }[];
   /**
    * Native instances Publisher holds outside db-duckdb's cache (the SQL
    * parser, the memory janitor), by their caps (duckdb_instance_caps.ts).
    */
   heldCaps?: readonly number[];
   /**
    * Dead instances not yet closed (draining their in-flight calls, or kept
    * for good): out of the cache, still holding up to their caps. Each with
    * its owner and, when one was recorded, its own cap; otherwise its
    * owner's. A copy whose sandbox died opens a new one on its next lookup,
    * so the dead one and the copy's next are both counted: both can exist at
    * once.
    */
   unclosedDead?: readonly { owner: string; bytes?: number }[];
}

/** The sum of the caps, over the instances expected now. */
export interface DuckDBMemoryCommitment {
   /** Instances counted: the open ones, the package copies' sandboxes not yet open, and the metadata store. */
   instances: number;
   committedBytes: number;
}

/**
 * Sum the caps of the instances expected now: each open instance, each
 * package sandbox built but not yet open, the native instances Publisher
 * holds, the dead ones not yet closed, and the metadata store (not a
 * db-duckdb instance, so not in the counts). An
 * instance under `off` is counted at DuckDB's own default, 80% of the
 * memory it detects (`detectedBytes`), whatever the ceiling the sum is
 * compared with. Pure.
 */
export function duckDBMemoryCommitment(
   input: DuckDBMemoryCommitmentInput,
): DuckDBMemoryCommitment {
   const uncapped = Math.floor(
      input.detectedBytes * DUCKDB_DEFAULT_LIMIT_FRACTION,
   );
   const instanceCap = input.instanceLimitBytes ?? uncapped;
   const destinationCap = input.destinationLimitBytes ?? uncapped;
   const byOwner = new Map(input.instancesByOwner);
   let ownCapBytes = 0;
   for (const { owner, bytes } of input.ownCaps ?? []) {
      byOwner.set(owner, Math.max(0, (byOwner.get(owner) ?? 0) - 1));
      ownCapBytes += bytes;
   }
   let destinations = 0;
   let others = 0;
   for (const [owner, count] of byOwner) {
      if (owner === "destination") destinations += count;
      else if (owner !== "package") others += count;
   }
   const sandboxes = (byOwner.get("package") ?? 0) + input.unopenedSandboxes;
   const metadataStore = 1;
   const ownCapped = input.ownCaps?.length ?? 0;
   const held = input.heldCaps ?? [];
   // Gone from the cache but never closed: each keeps up to its cap.
   const deadCaps = (input.unclosedDead ?? []).map(
      ({ owner, bytes }) =>
         bytes ?? (owner === "destination" ? destinationCap : instanceCap),
   );
   const dead = deadCaps.length;
   const instances =
      destinations +
      others +
      sandboxes +
      metadataStore +
      ownCapped +
      held.length +
      dead;
   return {
      instances,
      committedBytes:
         destinations * destinationCap +
         (others + sandboxes + metadataStore) * instanceCap +
         deadCaps.reduce((sum, bytes) => sum + bytes, 0) +
         ownCapBytes +
         held.reduce((sum, bytes) => sum + bytes, 0),
   };
}

/** `/status`'s `duckdbMemoryOvercommit`. */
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

/** The dead instances not yet closed, each with its owner and its recorded cap, if any. */
function unclosedDeadInventory(): { owner: string; bytes?: number }[] {
   return unclosedDeadDuckDBInstances().map((activeDB) => {
      const bytes = duckDBInstanceOwnCap(activeDB.instance as object);
      return {
         owner: duckDBInstanceOwner(activeDB),
         ...(bytes !== undefined ? { bytes } : {}),
      };
   });
}

/** The open instances carrying a cap of their own (duckdb_instance_caps.ts). */
function openOwnCaps(): { owner: string; bytes: number }[] {
   const caps: { owner: string; bytes: number }[] = [];
   for (const { activeDB, owner } of openDuckDBInstances()) {
      const bytes = duckDBInstanceOwnCap(activeDB.instance as object);
      if (bytes !== undefined) caps.push({ owner, bytes });
   }
   return caps;
}

/**
 * The caps of this process's DuckDB instances against its memory ceiling,
 * when their sum exceeds it; undefined when it fits. Reads only memory and
 * the settings, so `/status` can call it on every poll.
 */
export function duckDBMemoryOvercommit(
   unopenedSandboxes: number,
   {
      instancesByOwner = openDuckDBInstancesByOwner(),
      ownCaps = openOwnCaps(),
      heldCaps = heldDuckDBInstanceCaps(),
      unclosedDead = unclosedDeadInventory(),
   }: Partial<
      Pick<
         DuckDBMemoryCommitmentInput,
         "instancesByOwner" | "ownCaps" | "heldCaps" | "unclosedDead"
      >
   > = {},
): DuckDBMemoryOvercommit | undefined {
   const ceiling = memoryCeiling();
   const memoryLimit = getDuckDBMemoryLimit();
   const { instances, committedBytes } = duckDBMemoryCommitment({
      instancesByOwner,
      unopenedSandboxes,
      heldCaps,
      unclosedDead,
      instanceLimitBytes: bytesOf(memoryLimit),
      destinationLimitBytes: bytesOf(getDuckDBDestinationMemoryLimit()),
      ceilingBytes: ceiling.bytes,
      detectedBytes: detectedMemoryBytes(),
      ownCaps,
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
 * memory ceiling. Logs nothing when they fit: the limit in force is logged
 * at startup (main_server.ts).
 */
export function warnIfDuckDBMemoryOvercommitted(
   unopenedSandboxes: number,
): void {
   const over = duckDBMemoryOvercommit(unopenedSandboxes);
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
