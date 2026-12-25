// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A run record as v0's API answers it (docs/publisher-v1.md, step 3:
// "storage/mappers/*, at the controller edge only").

import type { components } from "../../api";
import type {
   Materialization,
   MaterializationTarget,
} from "../DatabaseInterface";

/**
 * A run as the API answers it. The record keeps the version a run built for
 * the server's own use, but the wire Materialization has no `version` field:
 * the version goes out in `metadata.versionId`. So it is left off here, for
 * every package, with versioning on or off.
 */
export function toApiRun(
   run: Materialization,
): Omit<
   Materialization,
   | "version"
   | "trigger"
   | "mode"
   | "scope"
   | "leaseOwner"
   | "leaseExpiresAt"
   | "revision"
> {
   // The lease is the server's own bookkeeping, not a field of the resource;
   // the revision is v1's ETag, which v0's Materialization does not declare.
   // The control fields go out in `metadata`, as the version does.
   const {
      version: _version,
      trigger: _trigger,
      mode: _mode,
      scope: _scope,
      leaseOwner: _leaseOwner,
      leaseExpiresAt: _leaseExpiresAt,
      revision: _revision,
      ...wire
   } = run;
   return wire;
}

/**
 * A run's target as the API answers it (`MaterializationTarget`): a field
 * the row holds no value for is left out, and the run and environment it
 * belongs to are the run's own.
 */
export function toApiTarget(
   target: MaterializationTarget,
): components["schemas"]["MaterializationTarget"] {
   return {
      sourceEntityId: target.sourceEntityId,
      kind: target.kind,
      address: target.address,
      ...(target.generation !== null ? { generation: target.generation } : {}),
      physicalTableName: target.physicalTableName,
      ...(target.stagingTableName !== null
         ? { stagingTableName: target.stagingTableName }
         : {}),
      // A settle in progress is a swap under way: `parked` is the store's
      // own record of it (cut_swap.ts), not a phase of the API's set.
      phase: target.phase === "parked" ? "swapping" : target.phase,
      ...(target.statementHandles !== null
         ? { statementHandles: target.statementHandles }
         : {}),
      ...(target.entry !== null
         ? {
              entry: target.entry as unknown as components["schemas"]["ManifestEntry"],
           }
         : {}),
      ...(target.deltaRange !== null ? { deltaRange: target.deltaRange } : {}),
      ...(target.owes !== null && target.owes.length > 0
         ? { owes: target.owes }
         : {}),
      updatedAt: target.updatedAt.toISOString(),
      ...(target.startedAt !== null
         ? { startedAt: target.startedAt.toISOString() }
         : {}),
   };
}
