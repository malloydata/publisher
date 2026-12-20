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
 * instance, one already closing, and one carrying a catalog (DuckLake,
 * MotherDuck) are never touched and have no reading; an owner none of whose
 * instances has one is reported as unknown, not 0. Each instance is held open while
 * it is read, as a joining open is (duckdb_instance_sharing.ts), so the read
 * never races its close; the hold lasts until the native connect and
 * statement settle, past the budget if they do, since dropping it earlier
 * would let a close race them.
 *
 * A read stops starting instances after its budget, and one whose connect
 * finishes past it runs no statement: those count at their last reading, 0
 * before their first. So a first scrape that runs out of budget under-reports
 * until a later one reaches them. While a read that outlived its budget has
 * not settled, no later read starts any instance, so native work that never
 * settles holds one instance open, not one more per scrape.
 */

import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import {
   duckDBInstanceCarriesCatalog,
   duckDBInstanceUse,
   type DuckDBActiveInstance,
   instanceIdOf,
   isDeadDuckDBInstance,
   isStrandedDuckDBInstance,
   withFreshDuckDBConnection,
} from "./duckdb_hard_close";
import {
   holdDuckDBInstanceOpen,
   openDuckDBInstances,
} from "./duckdb_instance_sharing";
import {
   PACKAGE_SANDBOX_LAST_QUERY,
   type PackageSandboxLastQuery,
   packageInstanceLastQueryAt,
   packageSandboxLastQuery,
} from "./package_sandbox_use";
import { assertTestSeam } from "../../test_seam";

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
   /**
    * Bytes by owner, from each instance's reading now or its last one. An
    * owner with no open instance is present at 0. An owner none of whose
    * instances has any reading (each carries a catalog, or was never reached)
    * is absent: its memory is unknown, and a 0 would read as a measurement.
    */
   bytesByOwner: Map<string, number>;
   /**
    * Instances this read did not read now, by owner, every owner present:
    * counted at an earlier reading (busy, past the budget, failed) or not
    * counted at all (a catalog, dead, closing). Non-zero says the owner's
    * bytes are stale or partial.
    */
   unreadByOwner: Map<string, number>;
   /**
    * Open package sandboxes by when one last served a query (`never`,
    * `under_1h`, `over_1h`): how many, and their bytes. `bytes` is absent for
    * a bucket whose sandboxes have no reading at all.
    */
   packageSandboxes: Map<
      PackageSandboxLastQuery,
      { count: number; bytes?: number }
   >;
   /** Instances read now, skipped as busy, and left out (dead, closing, a catalog, failed, or past the budget). */
   read: number;
   busy: number;
   leftOut: number;
}

/** An instance's bytes this read, and whether they are a reading now, an earlier one, or none. */
interface InstanceBytes {
   bytes: number;
   reading: "now" | "earlier" | "none";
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
/**
 * Reads whose native work has not settled, across every instance. Reads run
 * one at a time, so one is outstanding past its read only when it outlived
 * its budget; while one is, no read starts another, so native work that does
 * not settle holds at most one instance open, not one more per scrape.
 */
let outstanding = 0;
/** Whose pin holds an instance open during a read (duckdb_lockdown.ts records it). */
const READER = {};
/** Instances whose failed read was logged at warn already. */
const warnedFailure = new WeakSet<DuckDBActiveInstance>();
/** Why a read whose connect outlasted the budget ran no statement. */
const PAST_BUDGET = new Error("DuckDB memory read past its budget");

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
         logger.warn("Reading DuckDB instance memory failed", {
            errorCode: errorCodeOf(error),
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
   // Per owner: the bytes of its instances that have a reading, and how many
   // instances it has and how many have none.
   const owners = new Map<
      string,
      { bytes: number; instances: number; unread: number; none: number }
   >(
      OWNERS.map((owner) => [
         owner,
         { bytes: 0, instances: 0, unread: 0, none: 0 },
      ]),
   );
   const sandboxes = new Map<
      PackageSandboxLastQuery,
      { count: number; bytes: number; none: number }
   >(
      PACKAGE_SANDBOX_LAST_QUERY.map((bucket) => [
         bucket,
         { count: 0, bytes: 0, none: 0 },
      ]),
   );
   const snapshot: DuckDBMemorySnapshot = {
      bytesByOwner: new Map(),
      unreadByOwner: new Map(),
      packageSandboxes: new Map(),
      read: 0,
      busy: 0,
      leftOut: 0,
   };
   for (const { activeDB, owner } of instances) {
      const use = duckDBInstanceUse(activeDB);
      if (!use) return undefined;
      const { bytes, reading } = await bytesOf(
         activeDB,
         use,
         deadline,
         snapshot,
      );
      let tally = owners.get(owner);
      if (!tally) {
         tally = { bytes: 0, instances: 0, unread: 0, none: 0 };
         owners.set(owner, tally);
      }
      tally.instances += 1;
      tally.bytes += bytes;
      if (reading !== "now") tally.unread += 1;
      if (reading === "none") tally.none += 1;
      if (owner === "package") {
         const bucket = packageSandboxLastQuery(
            packageInstanceLastQueryAt(activeDB, use.wrappers),
            Date.now(),
         );
         const entry = sandboxes.get(bucket)!;
         entry.count += 1;
         entry.bytes += bytes;
         if (reading === "none") entry.none += 1;
      }
   }
   for (const [owner, tally] of owners) {
      snapshot.unreadByOwner.set(owner, tally.unread);
      // Unknown, not 0, when no instance of the owner has a reading.
      if (tally.instances === 0 || tally.none < tally.instances) {
         snapshot.bytesByOwner.set(owner, tally.bytes);
      }
   }
   for (const [bucket, entry] of sandboxes) {
      snapshot.packageSandboxes.set(bucket, {
         count: entry.count,
         ...(entry.count === 0 || entry.none < entry.count
            ? { bytes: entry.bytes }
            : {}),
      });
   }
   return snapshot;
}

/** `activeDB`'s bytes now, or at its last reading when it cannot be read now, or none. */
async function bytesOf(
   activeDB: DuckDBActiveInstance,
   use: { wrappers: object[]; callsInFlight: number },
   deadline: number,
   snapshot: DuckDBMemorySnapshot,
): Promise<InstanceBytes> {
   const earlier = lastBytes.get(activeDB);
   const previous: InstanceBytes =
      earlier === undefined
         ? { bytes: 0, reading: "none" }
         : { bytes: earlier, reading: "earlier" };
   const none: InstanceBytes = { bytes: 0, reading: "none" };
   // Never touched: a dead instance; one a fresh connection failed to leave
   // (its native state is unknown); and one carrying a catalog, whose
   // DuckLake reopen refuses while any holder outside its own pool, a reader
   // included, holds it (duckDBInstanceHasHoldersOutside).
   if (
      isDeadDuckDBInstance(activeDB) ||
      isStrandedDuckDBInstance(activeDB) ||
      duckDBInstanceCarriesCatalog(activeDB) ||
      // Closing or closed: nothing holds it, so nothing is left to read.
      activeDB.connections.length === 0
   ) {
      snapshot.leftOut += 1;
      return none;
   }
   // An instance with no bound wrapper is still opening (its preload's LOAD
   // and SET statements run before the bind), so it counts as busy too.
   if (
      use.callsInFlight > 0 ||
      use.wrappers.length === 0 ||
      reading.has(activeDB)
   ) {
      snapshot.busy += 1;
      return previous;
   }
   const remaining = deadline - Date.now();
   // Past the budget, or an earlier read's native work still unsettled.
   if (remaining <= 0 || outstanding > 0) {
      snapshot.leftOut += 1;
      return previous;
   }
   const release = holdDuckDBInstanceOpen(activeDB, READER);
   if (!release) {
      snapshot.leftOut += 1;
      return none;
   }
   reading.add(activeDB);
   outstanding += 1;
   const read = withFreshDuckDBConnection(activeDB, async (fresh) => {
      // A connect that waited out the budget runs nothing: its answer would
      // be dropped, and the statement would take a native worker for it.
      if (Date.now() >= deadline) throw PAST_BUDGET;
      const reader = await fresh.runAndReadAll(MEMORY_SQL);
      return Number(reader.getRows()[0]?.[0] ?? 0);
   }).finally(() => {
      reading.delete(activeDB);
      outstanding -= 1;
      if (isStrandedDuckDBInstance(activeDB)) {
         // The fresh connection failed to disconnect: closing the instance
         // under it could free what it still uses, so the pin stays and the
         // instance is left open, as a dead one in that state is abandoned.
         logger.warn(
            "A DuckDB memory read could not disconnect; its instance is kept open",
         );
         return;
      }
      release();
   });
   const outcome = await withinMs(read, remaining);
   if (outcome && "error" in outcome && outcome.error !== PAST_BUDGET) {
      // A native failure, not a budget skip: say so, once per instance at
      // warn (a scrape every few seconds would repeat it), then at debug.
      const fields = {
         instance: instanceIdOf(activeDB),
         errorCode: errorCodeOf(outcome.error),
      };
      if (warnedFailure.has(activeDB)) {
         logger.debug("Reading a DuckDB instance's memory failed", fields);
      } else {
         warnedFailure.add(activeDB);
         logger.warn(
            "Reading a DuckDB instance's memory failed; it counts at its last reading",
            fields,
         );
      }
   }
   if (!outcome || "error" in outcome || !Number.isFinite(outcome.value)) {
      snapshot.leftOut += 1;
      return previous;
   }
   lastBytes.set(activeDB, outcome.value);
   snapshot.read += 1;
   return { bytes: outcome.value, reading: "now" };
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
   assertTestSeam("resetDuckDBMemoryReaderForTesting");
   last = undefined;
   minIntervalMs = options.minIntervalMs ?? MIN_INTERVAL_MS;
   readBudgetMs = options.readBudgetMs ?? READ_BUDGET_MS;
}
