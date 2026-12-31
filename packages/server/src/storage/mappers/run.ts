// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A run record as v0's API answers it (docs/publisher-v1.md, step 3:
// "storage/mappers/*, at the controller edge only").

import type { components } from "../../api";
import { TABLE_OWNERS_KEY } from "../../service/materialization/domain/serving_line";
import type {
   Materialization,
   MaterializationTarget,
} from "../DatabaseInterface";

/**
 * A run's `metadata` as the API answers it: the stored one, with the run's
 * control fields taken from their columns (#2852). The stored copies are for
 * 0.32.x, which answers from them after a rollback.
 *
 * A column that holds nothing adds nothing and takes nothing away. The copy of
 * an older run agrees with its columns: `trigger`, `mode` and `scope` were
 * filled from it when the store was opened (migrations 0027 and 0036). No
 * migration fills `version` (0013), but every release since 0.11.0, which added
 * it, writes both when it creates a run. The release that stops writing the
 * copies relies on this.
 *
 * Which file declares each table is for the server alone, and is left out.
 */
function apiMetadata(run: Materialization): Materialization["metadata"] {
   const recorded = Object.entries({
      mode: run.mode,
      trigger: run.trigger,
      versionId: run.version,
      scope: run.scope,
   }).filter(([, value]) => value != null);
   if (!run.metadata && recorded.length === 0) return run.metadata;
   const { [TABLE_OWNERS_KEY]: _, ...metadata } = run.metadata ?? {};
   return { ...metadata, ...Object.fromEntries(recorded) };
}

/**
 * A run as the API answers it. The wire Materialization has no `version`,
 * `trigger`, `mode` or `scope` field: they go out in `metadata`, the version
 * as `versionId`, for every package, with versioning on or off.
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
   return { ...wire, metadata: apiMetadata(run) };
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
