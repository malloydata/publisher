// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lease a running materialization holds on its slot: who owns it
 * (`<hostname>:<pid>:<bootId>`), how long a renewal keeps it valid, and which
 * runs a sweep may treat as abandoned. The plan's numbers (publisher-v1.md,
 * "Concurrency and leases"): renewed every 30 s, valid for 2 min.
 *
 * Pure apart from its defaults (the clock, `os.hostname()`, `process.pid` and
 * a boot id drawn once per process), each overridable in
 * `createRunLeasePolicy`, so a spec decides what time it is and which process
 * it is.
 */

import { randomUUID } from "node:crypto";
import os from "node:os";

/** How often an in-process run renews its lease. */
export const LEASE_RENEW_INTERVAL_MS = 30_000;
/** How long a renewal keeps a lease valid. */
export const LEASE_VALIDITY_MS = 120_000;

/** One id per process lifetime: a restart is another boot even when the pid repeats (a container's is always 1). */
const PROCESS_BOOT_ID = randomUUID();

export interface RunLeasePolicy {
   hostname: string;
   pid: number;
   bootId: string;
   validityMs: number;
   /** Epoch millis. */
   now(): number;
}

export function ownerOf(policy: RunLeasePolicy): string {
   return `${policy.hostname}:${policy.pid}:${policy.bootId}`;
}

/** The parts of a lease owner, or null for a value this format does not produce. */
export function parseOwner(
   owner: string | null,
): { hostname: string; pid: number; bootId: string } | null {
   if (!owner) return null;
   const last = owner.lastIndexOf(":");
   const middle = owner.lastIndexOf(":", last - 1);
   if (last < 0 || middle < 0) return null;
   const pid = Number(owner.slice(middle + 1, last));
   if (!Number.isInteger(pid)) return null;
   return {
      hostname: owner.slice(0, middle),
      pid,
      bootId: owner.slice(last + 1),
   };
}

export function createRunLeasePolicy(
   overrides: Partial<RunLeasePolicy> = {},
): RunLeasePolicy {
   return {
      hostname: os.hostname(),
      pid: process.pid,
      bootId: PROCESS_BOOT_ID,
      validityMs: LEASE_VALIDITY_MS,
      now: () => Date.now(),
      ...overrides,
   };
}

/**
 * Whether a run found by the store-open sweep has no one to settle it. One
 * process opens a store (DuckDB's file lock, or the Postgres store's lock that
 * StorageManager takes before it migrates), so a run another process owns
 * (another host, another pid, an earlier boot of this one) or that has no
 * lease (written by a release without leases) belongs to a process that is
 * gone, whatever its lease says. Only this boot's own runs are live: the
 * sweep retried after a failed open runs once this process may have started
 * some, and leaves those alone.
 */
export function isAbandonedAtOpen(
   run: { leaseOwner: string | null },
   policy: RunLeasePolicy,
): boolean {
   const owner = parseOwner(run.leaseOwner);
   return !(
      owner !== null &&
      owner.hostname === policy.hostname &&
      owner.pid === policy.pid &&
      owner.bootId === policy.bootId
   );
}

/**
 * The runs a lifecycle in this process is running, by id. Such a run is kept
 * alive by its own heartbeat and settled by its stop, so the expiry sweep
 * leaves it alone: after a long event-loop stall the sweep's timer can fire
 * before the heartbeat's, and failing a live run then would be a mistake.
 * Lease expiry is for runs whose owner is gone or that nothing here tracks.
 */
export const trackedRunIds: Set<string> = new Set();
