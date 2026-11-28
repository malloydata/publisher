// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table read past a row-level gate whose field is computed through
 * a join holds the joined value as of its build: the load warns, unless the
 * table declares a freshness window with a live fallback, and still loads.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import { GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE } from "./plan/gate_join_freshness";
import type { PackageMaterialization } from "./package_materialization";

const ACCOUNTS = `duckdb.sql("select 1 as id, 'acme' as org_id")`;
const ORDERS = `duckdb.sql("select 1 as id, 1 as account_id, 'acme' as org_id, 2.5 as amount")`;

/** The model, with `materialize` as the source's `#(materialize)` line and `gate` its access filter. */
function model(materialize: string, gate = "org in $GROUPS"): string {
   return `##! experimental { givens }
given: GROUPS :: string[]
source: accounts is ${ACCOUNTS} extend { primary_key: id }

#(access_filter) ${gate}
${materialize}
source: orders is ${ORDERS} extend {
  join_one: a is accounts on account_id = a.id
  dimension: org is a.org_id
  measure: total is amount.sum()
}
`;
}

describe("a gate field computed through a join, on a stored table", () => {
   let loaded: LoadedTempPackage | undefined;
   afterEach(async () => {
      await loaded?.cleanup();
      loaded = undefined;
   });

   const warnings = () =>
      (loaded!.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE,
      );
   // The database tables plan admitted: each is read past its source's gate.
   const kept = () => [
      ...((loaded!.pkg.materialization() as PackageMaterialization).plan
         .databaseSourceEligibility?.eligibleEntityIds ?? []),
   ];

   it("warns, naming the source and the fix, when the table declares no freshness window", async () => {
      loaded = await loadTempPackage({
         "m.malloy": model('#(materialize) inline=["a"]'),
      });
      // Admitted, so read past its gate: what makes the warning apply.
      expect(kept()).toHaveLength(1);
      const [w] = warnings();
      expect(warnings()).toHaveLength(1);
      expect(w).toMatchObject({
         model: "m.malloy",
         subject: "orders",
         severity: "warn",
      });
      expect(w.message).toContain("`org`");
      expect(w.message).toContain('freshness.window="');
      expect(w.message).toContain('freshness.fallback="live"');
   });

   it("warns when the window falls back to anything but live", async () => {
      loaded = await loadTempPackage({
         "m.malloy": model(
            '#(materialize) inline=["a"] freshness.window="1h" freshness.fallback="stale_ok"',
         ),
      });
      expect(warnings()).toHaveLength(1);
   });

   it("is silent with a freshness window that falls back to live", async () => {
      loaded = await loadTempPackage({
         "m.malloy": model(
            '#(materialize) inline=["a"] freshness.window="1h" freshness.fallback="live"',
         ),
      });
      expect(kept()).toHaveLength(1);
      expect(warnings()).toEqual([]);
   });

   it("is silent for a gate on a plain column", async () => {
      loaded = await loadTempPackage({
         "m.malloy": model('#(materialize) inline=["a"]', "org_id in $GROUPS"),
      });
      expect(kept()).toHaveLength(1);
      expect(warnings()).toEqual([]);
   });

   it("is silent for an ungated table", async () => {
      loaded = await loadTempPackage({
         "m.malloy": model('#(materialize) inline=["a"]').replace(
            "#(access_filter) org in $GROUPS\n",
            "",
         ),
      });
      expect(warnings()).toEqual([]);
   });
});
