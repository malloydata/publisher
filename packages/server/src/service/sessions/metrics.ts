// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The session broker's telemetry (docs/database-sessions.md §10). Every
 * series is labelled by `connection`, the connection's own name (never its
 * host), and, where it differs by lane, by `lane`: `query` and `build` for
 * the connection's two pools, `metadata` for its catalog connection's. Every
 * other label is a closed code.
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
   "How long a statement waited for a database session, served or not. Labels: connection, lane.",
   {
      unit: "s",
      buckets: [0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
   },
);

const exhausted = lazyCounter(
   "publisher_db_sessions_exhausted_total",
   "Statements answered 503 CONNECTION_POOL_EXHAUSTED because no session of their database came free. Labels: connection, lane, cause ('queue_full'|'cap'|'breaker'|'lane'|'statements'|'login_rate'|'total').",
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
): void {
   waitSeconds().record(ms / 1000, { connection, lane });
}

export function recordSessionExhausted(
   connection: string,
   lane: Lane,
   cause: ExhaustionCause,
): void {
   exhausted().add(1, { connection, lane, cause });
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

/** One database's numbers at a scrape. */
export interface DatabaseGaugeReading {
   connection: string;
   open: number;
   capEffective: number;
   inUse: Record<Lane, number>;
   waiting: Record<Lane, number>;
}

let observed: (() => DatabaseGaugeReading[]) | null = null;
let lastGaugeFailureLog = 0;

const gauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const open = meter.createObservableGauge("publisher_db_sessions_open", {
      description:
         "Sessions open on a database: in use, idle, being reset, and reserved by DuckDB attaches. Label: connection.",
   });
   const inUse = meter.createObservableGauge("publisher_db_sessions_in_use", {
      description:
         "Sessions of a database taken now: lent to a statement, logging in for one, or reserved by a DuckDB attach. Labels: connection, lane.",
   });
   const waiting = meter.createObservableGauge(
      "publisher_db_sessions_waiting",
      {
         description:
            "Statements waiting for a session of a database. Labels: connection, lane.",
      },
   );
   const cap = meter.createObservableGauge(
      "publisher_db_sessions_cap_effective",
      {
         description:
            "A database's session cap now: its configured cap, or lower while the refusal breaker is open. Label: connection.",
      },
   );
   meter.addBatchObservableCallback(
      (result) => {
         let readings: DatabaseGaugeReading[];
         try {
            readings = observed?.() ?? [];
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
            result.observe(open, r.open, { connection: r.connection });
            result.observe(cap, r.capEffective, { connection: r.connection });
            for (const lane of Object.keys(r.inUse) as Lane[]) {
               result.observe(inUse, r.inUse[lane], {
                  connection: r.connection,
                  lane,
               });
               result.observe(waiting, r.waiting[lane], {
                  connection: r.connection,
                  lane,
               });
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
