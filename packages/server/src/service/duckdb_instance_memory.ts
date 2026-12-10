// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How much memory each open DuckDB instance holds, read from DuckDB itself:
 * the sum of `memory_usage_bytes` over `duckdb_memory()`, the buffer manager's
 * own account of what the instance holds (its buffers, hash tables, the
 * in-memory database), on a fresh native connection to the instance. That is
 * memory inside the instance's `memory_limit`, not the process's native heap
 * as a whole: DuckDB's own allocator overhead and the instance's fixed cost
 * are outside it.
 *
 * Telemetry only. A read never waits on a query: an instance with a native
 * call running or queued on any of its connections (a retired one still
 * draining included) is not read, and counts at its last reading. A dead
 * instance, or one already closing, is never touched. Each instance is held
 * open while it is read, as a joining open is (duckdb_instance_sharing.ts), so
 * the read never races its close.
 */

import { logger } from "../logger";
import {
   duckDBInstanceUse,
   type DuckDBActiveInstance,
   isDeadDuckDBInstance,
   withFreshDuckDBConnection,
} from "./duckdb_hard_close";
import {
   holdDuckDBInstanceOpen,
   openDuckDBInstances,
} from "./duckdb_instance_sharing";
import { packageSandboxHasQueried } from "./package_sandbox_use";

/** What the owners of {@link openDuckDBInstances} are, every one reported. */
const OWNERS = [
   "environment",
   "destination",
   "package",
   "session",
   "unscoped",
] as const;

const MEMORY_SQL =
   "SELECT COALESCE(SUM(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory()";

/** One reading of every open instance. */
export interface DuckDBMemorySnapshot {
   /** Bytes by owner, every owner present, 0 when it has none. */
   bytesByOwner: Map<string, number>;
   /**
    * Open package sandboxes, by whether they have served a query ("true") or
    * only their own setup, the data-file probe and compiles ("false"): how
    * many, and their bytes.
    */
   packageSandboxes: Map<"true" | "false", { count: number; bytes: number }>;
   /** Instances read now, skipped as busy (counted at their last reading), and left out (dead, closing, failed, or past the budget). */
   read: number;
   busy: number;
   leftOut: number;
}

/** A snapshot is reused for this long, so scrapes closer together than this read nothing. */
const MIN_INTERVAL_MS = 10_000;
/** A whole read stops starting new instances past this; the rest count at their last reading. */
const READ_BUDGET_MS = 2_000;

let minIntervalMs = MIN_INTERVAL_MS;
let readBudgetMs = READ_BUDGET_MS;

/** Each instance's last reading, so one busy at a scrape still counts. */
const lastBytes = new WeakMap<DuckDBActiveInstance, number>();
/** Instances whose read is still running (one that outlived its budget). */
const reading = new WeakSet<DuckDBActiveInstance>();
/** Whose pin holds an instance open during a read (duckdb_lockdown.ts records it). */
const READER = {};

let last: { at: number; snapshot: DuckDBMemorySnapshot } | undefined;
let running: Promise<DuckDBMemorySnapshot | undefined> | undefined;

/**
 * The memory of every open DuckDB instance of this thread, read at most once
 * per {@link MIN_INTERVAL_MS}: a caller within that window gets the last
 * snapshot, and one arriving while a read runs shares it. Undefined when the
 * hard-close accounting is off (db-duckdb's internals changed shape), since a
 * busy instance could not then be told apart from an idle one. Never throws.
 */
export function readDuckDBMemory(): Promise<DuckDBMemorySnapshot | undefined> {
   if (last && Date.now() - last.at < minIntervalMs) {
      return Promise.resolve(last.snapshot);
   }
   running ??= readAll()
      .then((snapshot) => {
         if (snapshot) last = { at: Date.now(), snapshot };
         return snapshot;
      })
      .catch((error: unknown) => {
         logger.debug("Reading DuckDB instance memory failed", {
            error: error instanceof Error ? error.message : String(error),
         });
         return undefined;
      })
      .finally(() => {
         running = undefined;
      });
   return running;
}

function readAll(): Promise<DuckDBMemorySnapshot | undefined> {
   return readDuckDBMemoryOf(openDuckDBInstances(), readBudgetMs);
}

/**
 * One reading of `instances`, each with the owner it is reported under, as
 * {@link readDuckDBMemory} takes of every open instance; no instance is
 * started past `budgetMs`. Exported for specs, which read only their own.
 */
export async function readDuckDBMemoryOf(
   instances: readonly { activeDB: DuckDBActiveInstance; owner: string }[],
   budgetMs: number,
): Promise<DuckDBMemorySnapshot | undefined> {
   const deadline = Date.now() + budgetMs;
   const bytesByOwner = new Map<string, number>(
      OWNERS.map((owner) => [owner, 0]),
   );
   const packageSandboxes = new Map<
      "true" | "false",
      { count: number; bytes: number }
   >([
      ["true", { count: 0, bytes: 0 }],
      ["false", { count: 0, bytes: 0 }],
   ]);
   const snapshot: DuckDBMemorySnapshot = {
      bytesByOwner,
      packageSandboxes,
      read: 0,
      busy: 0,
      leftOut: 0,
   };
   for (const { activeDB, owner } of instances) {
      const use = duckDBInstanceUse(activeDB);
      if (!use) return undefined;
      const bytes = await bytesOf(
         activeDB,
         use.callsInFlight,
         deadline,
         snapshot,
      );
      bytesByOwner.set(owner, (bytesByOwner.get(owner) ?? 0) + bytes);
      if (owner === "package") {
         const queried = use.wrappers.some(packageSandboxHasQueried)
            ? "true"
            : "false";
         const entry = packageSandboxes.get(queried)!;
         entry.count += 1;
         entry.bytes += bytes;
      }
   }
   return snapshot;
}

/** `activeDB`'s bytes now, or at its last reading when it cannot be read now. */
async function bytesOf(
   activeDB: DuckDBActiveInstance,
   callsInFlight: number,
   deadline: number,
   snapshot: DuckDBMemorySnapshot,
): Promise<number> {
   const previous = lastBytes.get(activeDB) ?? 0;
   if (isDeadDuckDBInstance(activeDB)) {
      snapshot.leftOut += 1;
      return 0;
   }
   if (callsInFlight > 0 || reading.has(activeDB)) {
      snapshot.busy += 1;
      return previous;
   }
   const remaining = deadline - Date.now();
   if (remaining <= 0) {
      snapshot.leftOut += 1;
      return previous;
   }
   const release = holdDuckDBInstanceOpen(activeDB, READER);
   if (!release) {
      snapshot.leftOut += 1;
      return 0;
   }
   reading.add(activeDB);
   const read = withFreshDuckDBConnection(activeDB, async (fresh) => {
      const reader = await fresh.runAndReadAll(MEMORY_SQL);
      return Number(reader.getRows()[0]?.[0] ?? 0);
   }).finally(() => {
      reading.delete(activeDB);
      release();
   });
   const outcome = await withinMs(read, remaining);
   if (!outcome || "error" in outcome || !Number.isFinite(outcome.value)) {
      snapshot.leftOut += 1;
      return previous;
   }
   lastBytes.set(activeDB, outcome.value);
   snapshot.read += 1;
   return outcome.value;
}

/** `work`'s value, or undefined past `ms`; `work` carries on either way. */
function withinMs<T>(work: Promise<T>, ms: number): Promise<T | undefined> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   return Promise.race([
      work,
      new Promise<undefined>((resolve) => {
         timer = setTimeout(() => resolve(undefined), ms);
      }),
   ]).finally(() => clearTimeout(timer));
}

/** Test seam: forget the last snapshot, and set the reuse window and read budget (undefined restores each). */
export function resetDuckDBMemoryReaderForTesting(
   options: { minIntervalMs?: number; readBudgetMs?: number } = {},
): void {
   last = undefined;
   minIntervalMs = options.minIntervalMs ?? MIN_INTERVAL_MS;
   readBudgetMs = options.readBudgetMs ?? READ_BUDGET_MS;
}
