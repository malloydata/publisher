// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How long a build's statement waits for a session of its connection's
 * `build` pool: {@link buildSessionWaitUntil}, set on the build's session
 * scope by the materialization service.
 */

import { settings } from "../../../settings";

/** The longest timer the runtime keeps: a longer one fires at once. */
const LONGEST_WAIT_MS = 2_147_483_647;

/**
 * The instant, as `performance.now()` reads it, until which a build's
 * statement that asks for a session now waits for one: as long as a build
 * statement may run (`sessions.buildStatementTimeoutMs`, or the longest
 * timer when that is `0`, none), in place of the interactive
 * `sessions.waitMs`. A build queued behind its connection's other builds is
 * admitted when one finishes, rather than failed after the interactive
 * wait. A stop or a run deadline ends the wait of a statement that carries
 * the run's signal in its scope (a materialize build's CTAS); any other
 * statement of a stopped build waits until a session comes free, then
 * stops. Read as each statement asks. A connection's own
 * `buildStatementTimeoutMs` is not read: the scope spans every connection
 * a build touches, and the broker reads the wait without the connection.
 */
export function buildSessionWaitUntil(): number {
   const ms = settings.get("sessions.buildStatementTimeoutMs");
   return performance.now() + (ms > 0 ? ms : LONGEST_WAIT_MS);
}
