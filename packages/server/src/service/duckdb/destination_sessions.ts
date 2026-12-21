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
 * destination of every environment could exceed the pool, the server says
 * so: once, when the boot load is done, and again, rate-limited, when a
 * destination added later raises the sum further.
 */

import {
   getDuckDBSessionsPerDestination,
   getMaxConcurrentQueries,
} from "../../config";
import { logger } from "../../logger";
import { nativePoolSize } from "./statement_timing";
import { assertTestSeam } from "../../test_seam";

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

export interface DestinationSessionLimits {
   sessionsPerDestination: number;
   nativePool: number;
}

/** After boot, a destination that raises the sum warns at most this often. */
export const DESTINATION_SESSIONS_WARN_INTERVAL_MS = 10 * 60_000;

/** Whether the server has finished its boot load (destinationSessionsReady). */
let ready = false;
/** The sum the last warning named; a later one warns only above it. */
let warnedSum = 0;
let lastWarnedAt: number | undefined;
let limitsOverride: DestinationSessionLimits | undefined;
let now: () => number = Date.now;

function realTimer(run: () => void, ms: number): () => void {
   const timer = setTimeout(run, ms);
   timer.unref?.();
   return () => clearTimeout(timer);
}

let setTimer: (run: () => void, ms: number) => () => void = realTimer;
/** The scheduled re-check of a held-back warning, if any. */
let cancelRecheck: (() => void) | undefined;

function currentLimits(): DestinationSessionLimits {
   return (
      limitsOverride ?? {
         sessionsPerDestination: sessionsPerDestination(),
         nativePool: nativePoolSize(),
      }
   );
}

function destinationCount(): number {
   let destinations = 0;
   for (const { destinations: count } of registrations.values()) {
      destinations += count;
   }
   return destinations;
}

/**
 * Warn when the destinations' sessions, at most, exceed the native pool. A
 * ceiling: members join as reads arrive, so an idle destination holds one.
 * Never at one session per destination, the behaviour before the pool, which
 * nothing here could improve. Lowering the setting is recommended only when it
 * would bring the sum within the pool.
 */
function warnIfOver(): void {
   const limits = currentLimits();
   const { sessionsPerDestination: perDestination, nativePool } = limits;
   if (perDestination <= 1) return;
   const destinations = destinationCount();
   const sum = destinations * perDestination;
   if (sum <= nativePool) {
      warnedSum = 0;
      return;
   }
   if (sum <= warnedSum) return;
   const at = now();
   if (
      lastWarnedAt !== undefined &&
      at - lastWarnedAt < DESTINATION_SESSIONS_WARN_INTERVAL_MS
   ) {
      // Held back: check again once the interval ends, so it is logged then
      // if the sum is still over.
      cancelRecheck ??= setTimer(
         () => {
            cancelRecheck = undefined;
            warnIfOver();
         },
         lastWarnedAt + DESTINATION_SESSIONS_WARN_INTERVAL_MS - at,
      );
      return;
   }
   warnedSum = sum;
   lastWarnedAt = at;
   const fitting = Math.floor(nativePool / destinations);
   const lower =
      fitting >= 1
         ? `Lower PUBLISHER_DUCKDB_SESSIONS_PER_DESTINATION to ${fitting} (now ${perDestination}) to keep them within it, or raise`
         : "Raise";
   logger.warn(
      `Storage destinations can open at most ${sum} DuckDB sessions in all (${destinations} destinations × ${perDestination}; each joins its sessions as reads arrive), more than the ${nativePool} native workers every DuckDB call in this process shares: at peak, reads beyond ${nativePool} queue on the pool and delay package sandboxes and builds. ${lower} UV_THREADPOOL_SIZE at process start.`,
      {
         sessions: sum,
         destinations,
         nativePool,
         sessionsPerDestination: perDestination,
      },
   );
}

/**
 * Record that `owner`'s destination `generation` pools `destinations` DuckLake
 * destinations, replacing what its previous generation recorded. During the
 * boot load this only records; after it ({@link destinationSessionsReady}), a
 * destination that raises the sum past the native pool warns, at most once
 * per {@link DESTINATION_SESSIONS_WARN_INTERVAL_MS}.
 */
export function noteDestinationSessions(
   owner: string,
   generation: object,
   destinations: number,
): void {
   registrations.set(owner, { generation, destinations });
   if (ready) warnIfOver();
}

/** The boot load is done: check the sum once (environment_store.ts). */
export function destinationSessionsReady(): void {
   ready = true;
   warnIfOver();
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

/** Test seam: the limits to check against, instead of the settings'. */
export function setDestinationSessionLimitsForTesting(
   limits: DestinationSessionLimits | undefined,
): void {
   assertTestSeam("setDestinationSessionLimitsForTesting");
   limitsOverride = limits;
}

/** Test seam: forget everything, back to before the boot load. */
export function resetDestinationSessionsForTesting(
   options: {
      now?: () => number;
      setTimer?: (run: () => void, ms: number) => () => void;
   } = {},
): void {
   assertTestSeam("resetDestinationSessionsForTesting");
   cancelRecheck?.();
   cancelRecheck = undefined;
   setTimer = options.setTimer ?? realTimer;
   registrations.clear();
   ready = false;
   warnedSum = 0;
   lastWarnedAt = undefined;
   limitsOverride = undefined;
   now = options.now ?? Date.now;
}
