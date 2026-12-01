// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The DuckDB sessions every storage destination in the process may run at
 * once, summed, against the native worker pool they all wait on.
 *
 * Each DuckLake destination keeps `duckdb.sessionsPerDestination` sessions
 * (connection.ts), and every blocking DuckDB call in the process runs on one
 * native pool (`UV_THREADPOOL_SIZE`). Sessions beyond the pool only queue
 * there, and a destination that fills it delays every other DuckDB instance
 * (sandboxes, builds, the metadata store). So when the sum across every
 * destination of every environment exceeds the pool, the server says so: once
 * at boot, as environments load their destinations, and again whenever a
 * destination added later raises the sum further.
 */

import {
   getDuckDBSessionsPerDestination,
   getMaxConcurrentQueries,
} from "../config";
import { logger } from "../logger";
import { nativePoolSize } from "./statement_timing";

/**
 * `duckdb.sessionsPerDestination`'s default: half the native pool, so one busy
 * destination leaves workers for the others, sandboxes and builds; capped by
 * `query.maxConcurrent` when that is on (0 is no cap); never below 1.
 */
export function defaultSessionsPerDestination(
   nativePool: number,
   maxConcurrent: number,
): number {
   const half = Math.max(1, Math.floor(nativePool / 2));
   return maxConcurrent > 0 ? Math.max(1, Math.min(half, maxConcurrent)) : half;
}

/**
 * Sessions each DuckLake storage destination serves reads on at once:
 * `PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION`, else the derived default over
 * the native pool statement_timing.ts detects. 1 is the behaviour before
 * the pool.
 */
export function sessionsPerDestination(): number {
   return (
      getDuckDBSessionsPerDestination() ??
      defaultSessionsPerDestination(nativePoolSize(), getMaxConcurrentQueries())
   );
}

interface Registration {
   generation: object;
   destinations: number;
}

/** Per environment (its destination root), its current generation's count. */
const registrations = new Map<string, Registration>();
/** The sum last warned about; 0 once it is back within the pool. */
let warnedSum = 0;

export interface DestinationSessionLimits {
   sessionsPerDestination: number;
   nativePool: number;
}

function currentLimits(): DestinationSessionLimits {
   return {
      sessionsPerDestination: sessionsPerDestination(),
      nativePool: nativePoolSize(),
   };
}

/** The sessions summed over every registered destination. */
export function destinationSessionSum(
   perDestination = sessionsPerDestination(),
): number {
   let destinations = 0;
   for (const { destinations: count } of registrations.values()) {
      destinations += count;
   }
   return destinations * perDestination;
}

/**
 * Record that `owner`'s destination `generation` pools `destinations` DuckLake
 * destinations, replacing what its previous generation recorded, and warn when
 * the sum across owners now exceeds the native pool and has grown since the
 * last warning.
 */
export function noteDestinationSessions(
   owner: string,
   generation: object,
   destinations: number,
   limits: DestinationSessionLimits = currentLimits(),
): void {
   registrations.set(owner, { generation, destinations });
   const sum = destinationSessionSum(limits.sessionsPerDestination);
   if (sum <= limits.nativePool) {
      warnedSum = 0;
      return;
   }
   if (sum <= warnedSum) return;
   warnedSum = sum;
   logger.warn(
      `Storage destinations hold ${sum} DuckDB sessions in all, more than the ${limits.nativePool} native workers every DuckDB call in this process shares: reads beyond ${limits.nativePool} queue on the pool, and a busy destination delays package sandboxes and builds. Lower PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION (now ${limits.sessionsPerDestination}) or raise UV_THREADPOOL_SIZE at process start.`,
      {
         sessions: sum,
         nativePool: limits.nativePool,
         sessionsPerDestination: limits.sessionsPerDestination,
      },
   );
}

/** Forget `owner`'s count, unless a later generation has replaced it. */
export function forgetDestinationSessions(
   owner: string,
   generation: object,
): void {
   if (registrations.get(owner)?.generation === generation) {
      registrations.delete(owner);
   }
}

/** Test seam. */
export function resetDestinationSessionsForTesting(): void {
   registrations.clear();
   warnedSum = 0;
}
