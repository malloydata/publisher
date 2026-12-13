// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lane rule, checked over every reachable state at caps 4 to 16: long-
 * lived attaches (a), build attaches (b), their builds' own statements (s,
 * one per build under its reservation), direct queries (q) and catalog
 * reads (m, at most 2 at once). Whatever happens, the sessions never pass
 * the cap; a catalog read always finds metadata's floor; a direct query
 * always finds a slot while its floor is more than one; a build beside only
 * long-lived attaches is admitted; and builds holding their attaches can
 * always run their own statements.
 */
import { describe, expect, it } from "bun:test";
import {
   buildAttachAdmits,
   grantAdmits,
   laneAdmits,
   laneLimits,
   longLivedAttachesAllowed,
} from "./lanes";

type State = { a: number; b: number; s: number; q: number; m: number };
const inUse = (x: State) => ({
   query: x.q + x.a,
   metadata: x.m,
   build: x.b + x.s,
});
const used = (x: State) => x.q + x.a + x.m + x.b + x.s;
const METADATA_STATEMENT_LIMIT = 2;

function moves(cap: number, x: State): [string, State][] {
   const out: [string, State][] = [];
   const u = inUse(x);
   if (
      x.a + 1 <= longLivedAttachesAllowed(cap) &&
      laneAdmits("query", 1, cap, u, x.a, true)
   ) {
      out.push(["attach", { ...x, a: x.a + 1 }]);
   }
   if (laneAdmits("query", 1, cap, u, x.a))
      out.push(["q", { ...x, q: x.q + 1 }]);
   if (
      x.m < METADATA_STATEMENT_LIMIT &&
      laneAdmits("metadata", 1, cap, u, x.a)
   ) {
      out.push(["m", { ...x, m: x.m + 1 }]);
   }
   if (buildAttachAdmits(1, cap, u, x.a)) {
      out.push(["battach", { ...x, b: x.b + 1 }]);
   }
   if (x.s < x.b && grantAdmits(1, cap, u, x.a)) {
      out.push(["bstmt", { ...x, s: x.s + 1 }]);
   }
   return out;
}

function reachable(cap: number): State[] {
   const key = (x: State) => `${x.a},${x.b},${x.s},${x.q},${x.m}`;
   const seen = new Map<string, State>();
   const stack: State[] = [{ a: 0, b: 0, s: 0, q: 0, m: 0 }];
   while (stack.length > 0) {
      const x = stack.pop()!;
      if (seen.has(key(x))) continue;
      seen.set(key(x), x);
      for (const [, y] of moves(cap, x)) stack.push(y);
      for (const f of ["q", "m", "s"] as const) {
         if (x[f] > 0) stack.push({ ...x, [f]: x[f] - 1 });
      }
      if (x.b > x.s) stack.push({ ...x, b: x.b - 1 });
      if (x.a > 0) stack.push({ ...x, a: x.a - 1 });
   }
   return [...seen.values()];
}

describe("the lane rule over every reachable state", () => {
   for (let cap = 4; cap <= 16; cap++) {
      it(`cap ${cap}: holds the floors, admits builds and never passes the cap`, () => {
         const { floor } = laneLimits(cap);
         const problems: string[] = [];
         for (const x of reachable(cap)) {
            const can = new Set(moves(cap, x).map(([n]) => n));
            const at = JSON.stringify(x);
            if (used(x) > cap) problems.push(`over the cap at ${at}`);
            if (floor.query > 1 && x.q === 0 && !can.has("q")) {
               problems.push(`no direct query slot at ${at}`);
            }
            if (x.m === 0 && !can.has("m")) {
               problems.push(`no catalog read at ${at}`);
            }
            if (
               x.q === 0 &&
               x.m === 0 &&
               x.s === 0 &&
               x.b > 0 &&
               !can.has("bstmt")
            ) {
               problems.push(`a build cannot run its statement at ${at}`);
            }
            if (
               x.q === 0 &&
               x.m === 0 &&
               x.b === 0 &&
               x.s === 0 &&
               !can.has("battach")
            ) {
               problems.push(`no build beside ${x.a} long-lived attaches`);
            }
         }
         expect(problems.slice(0, 5)).toEqual([]);
      });
   }
});
