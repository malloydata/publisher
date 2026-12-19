// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The session broker's telemetry (docs/database-sessions.md §10). Every
 * series is labelled by `connection`, the connection's own name (never its
 * host), and by `catalog` (`true` for its catalog connection's sessions);
 * where it differs by pool, by `class` (`query` or `build`; a catalog read's
 * is `query`) and, kept for the deprecation window, `lane` (`metadata` for a
 * catalog read; deprecation:db-session-metric-lane). Every other label is a
 * closed code.
 */

import {
   lazyCounter,
   lazyHistogram,
   lazyInstrument,
   publisherMeter,
} from "../../telemetry";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import type { Lane } from "./scope";

/** A connection's pool: its `query` or its `build`. */
export type PoolClassLabel = "query" | "build";

/** Why a caller got no session ({@link ExhaustionCause}). */
export type ExhaustionCause =
   | "queue_full"
   | "cap"
   | "breaker"
   | "lane"
   | "statements"
   | "login_rate"
   | "total";

/** Why a session was closed. */
export type CloseReason =
   | "idle"
   | "lifetime"
   | "error"
   | "cancel"
   | "reset_failed"
   | "evicted"
   | "over_cap"
   | "no_reuse"
   | "drained";

const waitSeconds = lazyHistogram(
   "publisher_db_session_wait_seconds",
   "How long a statement waited for a database session, served or not. Labels: connection, lane, class, catalog.",
   {
      unit: "s",
      buckets: [0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
   },
);

const exhausted = lazyCounter(
   "publisher_db_sessions_exhausted_total",
   "Statements answered 503 CONNECTION_POOL_EXHAUSTED because no session of their connection's pool came free. Labels: connection, lane, class ('query'|'build'), catalog ('true'|'false'), cause ('queue_full'|'cap'|'breaker'|'login_rate'|'total').",
);

const logins = lazyCounter(
   "publisher_db_session_logins_total",
   "Sessions opened on a database (logins), by outcome. Labels: connection, outcome ('ok'|'failed'|'refused'; refused is the database or a pooler refusing for lack of connections).",
);

const closed = lazyCounter(
   "publisher_db_sessions_closed_total",
   "Database sessions closed. Labels: connection, reason ('idle'|'lifetime'|'error'|'cancel'|'reset_failed'|'evicted'|'over_cap'|'no_reuse'|'drained').",
);

export function recordSessionWait(
   connection: string,
   lane: Lane,
   ms: number,
   cls: PoolClassLabel = lane === "build" ? "build" : "query",
   catalog = lane === "metadata",
): void {
   waitSeconds().record(ms / 1000, {
      connection,
      lane,
      class: cls,
      catalog: String(catalog),
   });
}

export function recordSessionExhausted(
   connection: string,
   lane: Lane,
   cause: ExhaustionCause,
   cls: PoolClassLabel = lane === "build" ? "build" : "query",
   catalog = lane === "metadata",
): void {
   exhausted().add(1, {
      connection,
      lane,
      class: cls,
      catalog: String(catalog),
      cause,
   });
}

export function recordSessionLogin(
   connection: string,
   outcome: "ok" | "failed" | "refused",
): void {
   logins().add(1, { connection, outcome });
}

export function recordSessionClosed(
   connection: string,
   reason: CloseReason,
): void {
   closed().add(1, { connection, reason });
}

/** One pool's numbers at a scrape. */
export interface PoolGaugeReading {
   class: PoolClassLabel;
   /** Kept for the deprecation window: `metadata` for a catalog connection's pool. */
   lane: Lane;
   inUse: number;
   waiting: number;
   /** Its size in force. */
   capEffective: number;
}

/** One connection's, or its catalog connection's, numbers at a scrape. */
export interface DatabaseGaugeReading {
   connection: string;
   catalog: boolean;
   open: number;
   pools: PoolGaugeReading[];
}

/**
 * Readings merged by their labels, which carry no environment: two
 * environments' connections of one name are summed into one series, not
 * observed twice under the same labels.
 */
export function mergedGaugeReadings(
   readings: readonly DatabaseGaugeReading[],
): DatabaseGaugeReading[] {
   const out = new Map<string, DatabaseGaugeReading>();
   for (const r of readings) {
      const key = `${r.connection}\u0000${r.catalog}`;
      const merged = out.get(key);
      if (!merged) {
         out.set(key, { ...r, pools: r.pools.map((p) => ({ ...p })) });
         continue;
      }
      merged.open += r.open;
      for (const pool of r.pools) {
         const same = merged.pools.find(
            (p) => p.class === pool.class && p.lane === pool.lane,
         );
         if (!same) {
            merged.pools.push({ ...pool });
            continue;
         }
         same.inUse += pool.inUse;
         same.waiting += pool.waiting;
         same.capEffective += pool.capEffective;
      }
   }
   return [...out.values()];
}

let observed: (() => DatabaseGaugeReading[]) | null = null;
let lastGaugeFailureLog = 0;

const gauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const open = meter.createObservableGauge("publisher_db_sessions_open", {
      description:
         "Sessions open on a connection: in use, idle, being reset, and reserved by DuckDB attaches. Labels: connection, catalog.",
   });
   const inUse = meter.createObservableGauge("publisher_db_sessions_in_use", {
      description:
         "Sessions of a connection's pool taken now: lent to a statement, logging in for one, or reserved by a DuckDB attach. Labels: connection, lane, class, catalog.",
   });
   const waiting = meter.createObservableGauge(
      "publisher_db_sessions_waiting",
      {
         description:
            "Statements waiting for a session of a connection's pool. Labels: connection, lane, class, catalog.",
      },
   );
   const cap = meter.createObservableGauge(
      "publisher_db_sessions_cap_effective",
      {
         description:
            "A connection's pool size in force now: its size, or lower while its refusal breaker is open. Labels: connection, class, catalog.",
      },
   );
   meter.addBatchObservableCallback(
      (result) => {
         let readings: DatabaseGaugeReading[];
         try {
            readings = mergedGaugeReadings(observed?.() ?? []);
         } catch (error) {
            // Logged at most once a minute: the export interval would repeat it.
            const now = Date.now();
            if (now - lastGaugeFailureLog > 60_000) {
               lastGaugeFailureLog = now;
               logger.warn("Could not read the session broker's gauges", {
                  code: errorCodeOf(error),
               });
            }
            return;
         }
         for (const r of readings) {
            const catalog = String(r.catalog);
            result.observe(open, r.open, { connection: r.connection, catalog });
            for (const pool of r.pools) {
               const labels = {
                  connection: r.connection,
                  lane: pool.lane,
                  class: pool.class,
                  catalog,
               };
               result.observe(cap, pool.capEffective, {
                  connection: r.connection,
                  class: pool.class,
                  catalog,
               });
               result.observe(inUse, pool.inUse, labels);
               result.observe(waiting, pool.waiting, labels);
            }
         }
      },
      [open, inUse, waiting, cap],
   );
   return open;
});

/** The broker's gauges, read from `read` at each scrape. */
export function observeDatabaseSessions(
   read: () => DatabaseGaugeReading[],
): void {
   observed = read;
   gauges();
}
