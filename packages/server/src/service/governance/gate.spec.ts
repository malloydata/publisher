// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { referencedGivenNames } from "../authorize";
import { gateGivens, gateOf } from "./gate";

const BODIES = [
   "org_id = $ORG",
   "region = $REGION and org_id in $ORGS",
   "'admin' in $ROLES",
   "$ROLE = 'admin'",
   "`cost $C` = $ROLE",
   "`$x`.id = $ROLE",
   "u.acct = $ACCT and u.region = $REGION",
   "true",
   "false",
   "name = '$NOT_A_GIVEN' and org_id = $ORG",
];

/** What each call site computed before it read the record: a set over the bodies. */
function before(exprs: readonly string[]): string[] {
   const out = new Set<string>();
   for (const expr of exprs) {
      for (const name of referencedGivenNames(expr)) out.add(name);
   }
   return [...out];
}

describe("the gate record", () => {
   for (const body of BODIES) {
      it(`${body}: its givens are the ones the sites derived`, () => {
         const gate = gateOf("access_filter", body);
         expect(gate.givens).toEqual(referencedGivenNames(body));
         expect(gate.route).toBe("access_filter");
         expect(gate.expr).toBe(body);
      });
   }

   it("the givens of several bodies are their union, in first-seen order", () => {
      expect(gateGivens(BODIES)).toEqual(before(BODIES));
      expect(gateGivens(BODIES)).toEqual([
         "ORG",
         "REGION",
         "ORGS",
         "ROLES",
         "ROLE",
         "ACCT",
      ]);
      expect(gateGivens([])).toEqual([]);
   });
});
