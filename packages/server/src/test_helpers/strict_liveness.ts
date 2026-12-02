// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { resetLivenessForTests, unrecoverableScope } from "../liveness";
import {
   heldDownConnections,
   resetHeldDownConnectionsForTests,
} from "../service/duckdb_instance_sharing";

/** What `/health/liveness?strict=true` fails on right now, read from the same two records the probe reads. */
export function strictLivenessScope(): "process" | "connection" | undefined {
   return (
      unrecoverableScope() ??
      (heldDownConnections().length > 0 ? "connection" : undefined)
   );
}

/** Clear both records, so one test's fault never reaches the next. */
export function resetStrictLivenessForTests(): void {
   resetLivenessForTests();
   resetHeldDownConnectionsForTests();
}
