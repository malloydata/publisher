// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lease a running materialization holds on its slot: who owns it
 * (`<hostname>:<pid>:<bootId>`), how long a renewal keeps it valid, and which
 * runs a sweep may treat as abandoned. The plan's numbers (publisher-v1.md,
 * "Concurrency and leases"): renewed every 30 s, valid for 2 min.
 *
 * Pure apart from the default clock and the pid probe, both injectable so a
 * spec decides what time it is and who is alive.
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
   /** Whether a process of this host with this pid is running. */
   isPidAlive(pid: number): boolean;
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

function processIsAlive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch (err) {
      // EPERM: it exists, owned by another user.
      return (err as NodeJS.ErrnoException).code === "EPERM";
   }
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
      isPidAlive: processIsAlive,
      ...overrides,
   };
}

/**
 * Whether a run found at store open belongs to a process that is gone, so
 * nothing will settle it. A run without a lease was written by a release that
 * had none: it is settled here, as that release did. A run with a lease is
 * settled only when the lease expired, or its owner is this host's dead pid
 * or an earlier boot of this pid; another host's, or a live other process's,
 * unexpired lease is left alone.
 */
export function isAbandonedAtOpen(
   run: { leaseOwner: string | null; leaseExpiresAt: Date | null },
   policy: RunLeasePolicy,
): boolean {
   if (run.leaseExpiresAt === null) return true;
   if (run.leaseExpiresAt.getTime() < policy.now()) return true;
   const owner = parseOwner(run.leaseOwner);
   if (owner === null || owner.hostname !== policy.hostname) return false;
   if (owner.pid === policy.pid) return owner.bootId !== policy.bootId;
   return !policy.isPidAlive(owner.pid);
}

/**
 * The runs a lifecycle in this process is running, by id. Such a run is kept
 * alive by its own heartbeat and settled by its stop, so the expiry sweep
 * leaves it alone: after a long event-loop stall the sweep's timer can fire
 * before the heartbeat's, and failing a live run then would be a mistake.
 * Lease expiry is for runs whose owner is gone or that nothing here tracks.
 */
export const trackedRunIds: Set<string> = new Set();
