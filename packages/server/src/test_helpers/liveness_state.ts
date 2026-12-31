// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { resetLivenessForTests } from "../liveness";
import { resetHeldDownConnectionsForTests } from "../service/duckdb/duckdb_instance_sharing";

/** Clear the store's fault and the held-down connections, so one test's fault never reaches the next. */
export function resetLivenessStateForTests(): void {
   resetLivenessForTests();
   resetHeldDownConnectionsForTests();
}
