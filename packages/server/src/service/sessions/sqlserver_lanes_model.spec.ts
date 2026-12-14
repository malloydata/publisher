// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The lane rule as SQL Server meets it, checked over every reachable state at
 * caps 1 to 16 (lanes_model.spec.ts checks it with DuckDB attaches, which
 * SQL Server never has): direct queries (q), catalog reads (m, at most 2 at
 * once) and an extract's reads (w, the build lane with no reservation: no
 * federated build attaches SQL Server). Whatever happens, the sessions never pass the cap, nor the
 * builds their lane's ceiling; at 3 or more a catalog read always finds
 * metadata's floor and a direct query a slot; and a build is admitted beside
 * fewer direct queries than their floor, borrowing its top slot.
 */
import { describe, expect, it } from "bun:test";
import { laneAdmits, laneLimits, METADATA_STATEMENT_LIMIT } from "./lanes";

type State = { q: number; m: number; w: number };
const inUse = (x: State) => ({ query: x.q, metadata: x.m, build: x.w });
const used = (x: State) => x.q + x.m + x.w;

function moves(cap: number, x: State): [string, State][] {
   const out: [string, State][] = [];
   const u = inUse(x);
   if (laneAdmits("query", 1, cap, u)) out.push(["q", { ...x, q: x.q + 1 }]);
   if (x.m < METADATA_STATEMENT_LIMIT && laneAdmits("metadata", 1, cap, u)) {
      out.push(["m", { ...x, m: x.m + 1 }]);
   }
   if (laneAdmits("build", 1, cap, u)) out.push(["w", { ...x, w: x.w + 1 }]);
   return out;
}

function reachable(cap: number): State[] {
   const key = (x: State) => `${x.q},${x.m},${x.w}`;
   const seen = new Map<string, State>();
   const stack: State[] = [{ q: 0, m: 0, w: 0 }];
   while (stack.length > 0) {
      const x = stack.pop()!;
      if (seen.has(key(x))) continue;
      seen.set(key(x), x);
      for (const [, y] of moves(cap, x)) stack.push(y);
      for (const f of ["q", "m", "w"] as const) {
         if (x[f] > 0) stack.push({ ...x, [f]: x[f] - 1 });
      }
   }
   return [...seen.values()];
}

describe("the lane rule for SQL Server, over every reachable state", () => {
   for (let cap = 1; cap <= 16; cap++) {
      it(`cap ${cap}: never passes the cap, holds the floors, admits a build`, () => {
         const { floor, ceiling } = laneLimits(cap);
         const problems: string[] = [];
         for (const x of reachable(cap)) {
            const can = new Set(moves(cap, x).map(([n]) => n));
            const at = JSON.stringify(x);
            if (used(x) > cap) problems.push(`over the cap at ${at}`);
            if (x.w > ceiling.build) problems.push(`builds over at ${at}`);
            if (cap >= 3 && x.q === 0 && !can.has("q")) {
               problems.push(`no direct query slot at ${at}`);
            }
            if (cap >= 3 && x.m === 0 && !can.has("m")) {
               problems.push(`no catalog read at ${at}`);
            }
            if (x.m === 0 && x.w === 0 && x.q === 0 && !can.has("w")) {
               problems.push(`no build on an idle database`);
            }
            if (
               cap >= 3 &&
               x.m === 0 &&
               x.w === 0 &&
               x.q < floor.query &&
               !can.has("w")
            ) {
               problems.push(`no build beside ${x.q} direct queries`);
            }
         }
         expect(problems.slice(0, 5)).toEqual([]);
      });
   }
});
