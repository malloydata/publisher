// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a read of an input needs a check of it first, or beside it. Nothing
 * else starts one but a build and a request: no timer does. Pure: the caller
 * gives the time.
 *
 * All times are those a check started at. `checkedAt` is that of the last one
 * that finished, `lastAttempt` that of the last one tried.
 */

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;

/** How old an input's last finished check may be. */
export interface CheckAges {
   /** Up to this age, a read starts no check. */
   freshMs: number;
   /** Past this age, a read waits for one. */
   overdueMs: number;
}

/** The ages for one connection; undefined where age starts no check. */
export function checkAges(connection: {
   /** The server's setting; 0 turns off the checks that age starts. */
   intervalMs: number;
   /** Whether what a check costs has been measured on this kind of database. */
   measured: boolean;
   /** Whether reading the catalog keeps a warehouse running. */
   needsCompute: boolean;
   /** Whether nothing but checks uses the connection now. */
   idle: boolean;
}): CheckAges | undefined {
   const { intervalMs, measured, needsCompute, idle } = connection;
   if (intervalMs <= 0 || !measured) return undefined;
   const freshMs =
      needsCompute && idle ? Math.max(intervalMs, HOUR_MS) : intervalMs;
   return {
      freshMs,
      overdueMs: freshMs >= HOUR_MS ? 2 * freshMs : HOUR_MS,
   };
}

export interface InputAge {
   /** What the judge says of it. */
   state: "bound" | "waiting" | "broken";
   checkedAt?: Date;
   lastAttempt?: Date;
   /**
    * With `waiting`: the last check did finish, and did not read all that this
    * read needs. Another one tells at once.
    */
   notLookedFor?: boolean;
   /**
    * With `waiting`: what its version recorded is not trusted before a check,
    * so a read waits for one also where age starts none.
    */
   untrusted?: boolean;
   /** The last check of it got no answer, or not all that it needed. */
   unfinished?: boolean;
   /**
    * Given where this read runs SQL on the connection itself, and so may start
    * its warehouse: when a check that might last read the input, and whether it
    * failed. One that might not may have left something unread, so it does
    * not count.
    */
   mayWake?: { last?: Date; failed?: boolean };
}

/**
 * What a read of the input does: go on, start a check and go on, or wait for
 * one. `none` says nothing of the answer, which the input's state decides.
 */
type CheckNeed = "none" | "beside" | "wait";

export function checkNeed(
   input: InputAge,
   connection: {
      ages: CheckAges | undefined;
      /** When the version was loaded or the connection edited, the later. */
      since: Date;
   },
   now: Date,
): CheckNeed {
   const within = (ms: number, time: Date | undefined) =>
      time !== undefined && now.getTime() - time.getTime() <= ms;
   const { ages, since } = connection;
   if (!ages && !(input.untrusted && input.state === "waiting")) {
      const tried =
         !input.notLookedFor &&
         input.lastAttempt !== undefined &&
         input.lastAttempt >= since;
      if (!tried) return "beside";
      // Else a table that was repaired would stay refused.
      const isOpen = input.state !== "bound" || input.unfinished === true;
      return isOpen && input.mayWake && !within(HOUR_MS, input.lastAttempt)
         ? "beside"
         : "none";
   }
   if (input.state !== "bound") {
      // Of this input, not of its connection: a check that was just started
      // for another says nothing of it.
      return !input.notLookedFor && within(MINUTE_MS, input.lastAttempt)
         ? "none"
         : "wait";
   }
   if (!ages) return "none";
   if (within(ages.overdueMs, input.checkedAt)) {
      // A check that did not finish leaves the age as it is, so the attempt
      // counts too: age starts one check an interval at most.
      return within(ages.freshMs, input.checkedAt) ||
         within(ages.freshMs, input.lastAttempt)
         ? "none"
         : "beside";
   }
   const { last, failed } = input.mayWake ?? {
      last: input.lastAttempt,
      failed: input.unfinished,
   };
   if (within(ages.overdueMs, last)) return "none";
   // A database that gave no answer holds up one query, not one an hour.
   return failed ? "beside" : "wait";
}
