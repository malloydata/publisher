// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lane rule (docs/database-sessions.md §5): each lane's floor, the
 * sessions held for it that no other lane may take, its ceiling, the most it
 * may use, and what a DuckDB attach reserves. Fixed, not settings, and kept
 * here alone, so the rule changes in one place.
 */

import { LANES, type Lane } from "./scope";

export type PerLane = Record<Lane, number>;

export interface LaneLimits {
   floor: PerLane;
   ceiling: PerLane;
}

/**
 * At most this many catalog statements (the `metadata` lane) run at once on
 * one database, however many loads read it: what keeps many loads from
 * exhausting its locks or shared memory (`53200`), which the breaker does not
 * handle.
 */
export const METADATA_STATEMENT_LIMIT = 2;

/**
 * At most this many connection tests' probe statements (`SELECT 1`) run at
 * once on one database, beside the `metadata` lane's ceiling and
 * {@link METADATA_STATEMENT_LIMIT} rather than under them: a probe takes no
 * catalog lock, so it is not what that limit guards against, and a test must
 * not wait behind catalog reads and read as bad credentials. It still counts
 * against the cap, the server's total, `sessions.statementsPerDatabase`, the
 * login rate and the breaker ({@link probeAdmits}).
 */
export const PROBE_STATEMENT_LIMIT = 1;

/** The most sessions the `metadata` and `build` lanes may use, at any cap. */
const METADATA_MAX = 4;
const BUILD_MAX = 3;

/**
 * The floors and ceilings at `cap`. At 3 or more: `query`'s floor is half the
 * cap, rounded up, `metadata`'s 1, `build`'s 0. `query`'s and `metadata`'s
 * ceilings are the cap less the other lanes' floors (`metadata` at most 4).
 * `build`'s is the same at most 3, and at least 1: where the floors leave
 * nothing (a cap of 3), its one session comes out of `query`'s share, never
 * `metadata`'s floor ({@link laneAdmits}). At 1 or 2 there are no floors,
 * `query`'s and `metadata`'s ceilings are the cap and `build`'s is 1, and a
 * free session goes by priority instead ({@link LANES}' order).
 */
export function laneLimits(cap: number): LaneLimits {
   if (cap < 3) {
      // No floors; at 2 a build takes at most one, so a query always has
      // the other.
      return {
         floor: { query: 0, metadata: 0, build: 0 },
         ceiling: { query: cap, metadata: cap, build: 1 },
      };
   }
   const floor: PerLane = {
      query: Math.ceil(cap / 2),
      metadata: 1,
      build: 0,
   };
   const others = (lane: Lane) =>
      LANES.filter((l) => l !== lane).reduce((sum, l) => sum + floor[l], 0);
   return {
      floor,
      ceiling: {
         query: cap - others("query"),
         metadata: Math.min(METADATA_MAX, cap - others("metadata")),
         build: Math.max(1, Math.min(BUILD_MAX, cap - others("build"))),
      },
   };
}

/**
 * Whether `lane` may take `k` more sessions, with `inUse` taken by lane now,
 * under `cap`: within its ceiling, within the cap, and leaving every other
 * lane's unused floor free. A `build` lease may take from `query`'s floor
 * what its own ceiling needs past the floors and the long-lived attaches,
 * at any cap, and never `metadata`'s; while builds hold it, it is not held
 * for `query` either. So a build never starves beside a long-lived attach,
 * and direct queries keep at least one slot of their floor whenever it is
 * more than one. `attached` of `inUse.query` are long-lived attaches: they
 * take only the slots above the query floor, so without a build the whole
 * floor stays held for direct queries. `asAttach` asks for a long-lived
 * attach's session: it leaves that floor free too. `granted` of
 * `inUse.build` are builds' own statements under their reservations: they
 * count against the cap and the floors, but not the build lane's ceiling,
 * which bounds how many builds hold an attach at once. `probes` are
 * sessions connection tests' probes hold, outside `inUse`: they count
 * against the cap only, never a lane's ceiling or floor.
 */
export function laneAdmits(
   lane: Lane,
   k: number,
   cap: number,
   inUse: PerLane,
   attached = 0,
   asAttach = false,
   granted = 0,
   probes = 0,
): boolean {
   const { floor, ceiling } = laneLimits(cap);
   const counted = lane === "build" ? inUse.build - granted : inUse[lane];
   if (counted + k > ceiling[lane]) return false;
   const held: PerLane = { ...floor };
   // Where the floors and the long-lived attaches leave the build lane
   // nothing (a cap of 3; a cap of 4 or 5 beside an attach), a build's
   // session comes out of query's floor: a build asks for it, and while a
   // build holds it no other lane counts it as held for query. Direct
   // queries keep at least one slot of a floor of more than one.
   // Every session builds hold counts, a build's own statements under its
   // reservation included, not only up to the lane's ceiling.
   const borrowed = lane === "build" ? inUse.build + k : inUse.build;
   held.query = queryHeld(cap, borrowed, attached);
   const used = LANES.reduce((sum, l) => sum + inUse[l], 0) + probes;
   const direct: PerLane = { ...inUse, query: inUse.query - attached };
   const heldForOthers = LANES.filter((l) => l !== lane || asAttach).reduce(
      (sum, l) => sum + Math.max(0, held[l] - direct[l]),
      0,
   );
   return used + k + heldForOthers <= cap;
}

/**
 * The query floor held for direct queries while builds hold `borrowed`
 * sessions and long-lived attaches `attached`: what the floors and the
 * attaches leave, never under one slot when the floor is more than one.
 */
function queryHeld(cap: number, borrowed: number, attached: number): number {
   const { floor } = laneLimits(cap);
   return Math.max(
      floor.query > 1 ? 1 : 0,
      Math.min(floor.query, cap - floor.metadata - borrowed - attached),
   );
}

/**
 * Whether a build's own statement under its reservation may take `k` more
 * sessions: past the build lane's ceiling (its reservation admits it), but
 * leaving the metadata floor and the query slots {@link laneAdmits} holds
 * free, so a catalog read and a direct query still find theirs. `probes`
 * as in {@link laneAdmits}.
 */
export function grantAdmits(
   k: number,
   cap: number,
   inUse: PerLane,
   attached = 0,
   probes = 0,
): boolean {
   const { floor } = laneLimits(cap);
   const used = LANES.reduce((sum, l) => sum + inUse[l], 0) + probes;
   const held =
      Math.max(0, floor.metadata - inUse.metadata) +
      Math.max(
         0,
         queryHeld(cap, inUse.build + k, attached) - (inUse.query - attached),
      );
   return used + k + held <= cap;
}

/**
 * Whether a connection test's probe may take `k` more sessions: any free
 * session under the cap, past the `metadata` lane's ceiling, leaving a direct
 * query room to enter beside it whenever none holds a session and query has
 * a floor (a build's borrowing leaves them the same): {@link laneAdmits}
 * must still admit one query once the probe holds its sessions, the floors
 * it keeps for the other lanes included. It may take a free session the `metadata` floor
 * holds, for the moment a probe runs, but never counts toward that floor or
 * the lane's ceiling: `probes`, the sessions probes hold now, are outside
 * `inUse`. Its own allowance, {@link PROBE_STATEMENT_LIMIT}, is checked by
 * the broker.
 */
export function probeAdmits(
   k: number,
   cap: number,
   inUse: PerLane,
   attached = 0,
   granted = 0,
   probes = 0,
): boolean {
   const { floor } = laneLimits(cap);
   const used = LANES.reduce((sum, l) => sum + inUse[l], 0) + probes;
   if (used + k > cap) return false;
   // Direct queries hold a session, or have no floor: nothing to keep.
   if (inUse.query - attached >= 1 || floor.query === 0) return true;
   return laneAdmits(
      "query",
      1,
      cap,
      inUse,
      attached,
      false,
      granted,
      probes + k,
   );
}

/**
 * Whether a federated build's attach may take `k` sessions: its lane admits
 * it, and its own statement will fit beside it afterwards, so a build never
 * holds an attach it cannot use.
 */
export function buildAttachAdmits(
   k: number,
   cap: number,
   inUse: PerLane,
   attached = 0,
   granted = 0,
   probes = 0,
): boolean {
   return (
      laneAdmits("build", k, cap, inUse, attached, false, granted, probes) &&
      grantAdmits(
         1,
         cap,
         { ...inUse, build: inUse.build + k },
         attached,
         probes,
      )
   );
}

/**
 * What one DuckDB attach to Postgres reserves of its database: a long-lived
 * attach (a DuckDB connection's attached Postgres database) 1 session from the
 * `query` lane, whose statements it serves; a build's or an extract's
 * attach 1 from the `build` lane, so one is always admitted while that lane
 * is idle, and as many builds run at once on a database as its ceiling.
 */
export function attachReservation(kind: "long-lived" | "build"): {
   lane: Lane;
   k: number;
} {
   return { lane: kind === "long-lived" ? "query" : "build", k: 1 };
}

/**
 * The long-lived DuckDB attaches a database's cap has room for: only the
 * `query` sessions above `query`'s floor, so direct queries keep their
 * floor, and leaving room for one federated build. None at caps 3 and 4,
 * then floor(cap/2) − 1 from 5 (1 at 5, 2 at 6 or 7, 3 at 8), so n need a
 * cap of max(5, 2n + 2) ({@link capForLongLivedAttaches}); at 1 or 2,
 * where there are no floors and no federated build runs, the cap less one,
 * so a query always has a session.
 */
export function longLivedAttachesAllowed(cap: number): number {
   if (cap < 3) return Math.max(0, cap - 1);
   const { floor, ceiling } = laneLimits(cap);
   // Above the query floor, and leaving room for one federated build (its
   // attach and its own statement, {@link FEDERATED_BUILD_SESSIONS}) beside
   // metadata's floor and a direct query's last slot, so a build never
   // starves beside the attaches.
   return Math.max(
      0,
      Math.min(
         ceiling.query - floor.query,
         cap - floor.metadata - 1 - FEDERATED_BUILD_SESSIONS,
      ),
   );
}

/** What one federated build holds at once: its attach, and its own statement under it. */
export const FEDERATED_BUILD_SESSIONS = 2;

/** The smallest cap a federated build runs at: its two sessions beside metadata's floor and a direct query's slot. */
export const FEDERATED_BUILD_MIN_CAP = 4;

/** The smallest cap at or above which `attaches` long-lived attaches fit. */
export function capForLongLivedAttaches(attaches: number): number {
   if (attaches <= 0) return 1;
   // One fits from 5 (4 leaves room only for a federated build); then
   // room grows by one every two.
   return Math.max(5, 2 * attaches + 2);
}
