// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A run record as v0's API answers it (docs/publisher-v1.md, step 3:
// "storage/mappers/*, at the controller edge only").

import type { Materialization } from "../DatabaseInterface";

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
   "version" | "leaseOwner" | "leaseExpiresAt" | "revision"
> {
   // The lease is the server's own bookkeeping, not a field of the resource;
   // the revision is v1's ETag, which v0's Materialization does not declare.
   const {
      version: _version,
      leaseOwner: _leaseOwner,
      leaseExpiresAt: _leaseExpiresAt,
      revision: _revision,
      ...wire
   } = run;
   return wire;
}
