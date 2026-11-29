// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table read past a row-level gate whose field reads through a join
 * the table bakes in (an `inline=` join, or a query upstream that computed
 * the value) holds the joined value as of its build: the load warns, unless
 * the table declares a freshness window with a live fallback, and still
 * loads. A gate through a join the table does not bake in is read live at
 * every query, and is silent. tests/component/r4/gate_join_staleness holds
 * served against live for these shapes after the joined source changes.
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
const HEAD = `##! experimental { givens persistence }
given: GROUPS :: string[]
source: accounts is ${ACCOUNTS} extend { primary_key: id }
`;

/** The model, with `materialize` as the source's `#(materialize)` line and `gate` its access filter. */
function model(materialize: string, gate = "org in $GROUPS"): string {
   return `${HEAD}
#(access_filter) ${gate}
${materialize}
source: orders is ${ORDERS} extend {
  join_one: a is accounts on account_id = a.id
  dimension: org is a.org_id
  dimension: org2 is upper(org)
  dimension: org_far is a.id
  measure: total is amount.sum()
}
`;
}

/** A query-shaped source that computes `org` through a join, persisted by `annotation`. */
function queryShaped(annotation: string, select = "org is a.org_id"): string {
   return `${HEAD}
source: base is ${ORDERS} extend {
  join_one: a is accounts on account_id = a.id
}

#(access_filter) org in $GROUPS
${annotation}
source: orders is base -> { select: id, amount, ${select} } extend {
  measure: total is amount.sum()
}
`;
}

describe("a gate field read through a join, on a stored table", () => {
   let loaded: LoadedTempPackage | undefined;
   afterEach(async () => {
      await loaded?.cleanup();
      loaded = undefined;
   });

   const load = async (text: string) => {
      loaded = await loadTempPackage({ "m.malloy": text });
   };
   const warnings = () =>
      (loaded!.pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE,
      );
   // The database tables plan admitted: each is read past its source's gate.
   const kept = () => [
      ...((loaded!.pkg.materialization() as PackageMaterialization).plan
         .databaseSourceEligibility?.eligibleEntityIds ?? []),
   ];

   describe("warns", () => {
      it("on a dimension through an inlined join, naming the source and the fix", async () => {
         await load(model('#(materialize) name="t" inline=["a"]'));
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

      it("on a dotted path through an inlined join", async () => {
         await load(
            model(
               '#(materialize) name="t" inline=["a"]',
               "a.org_id in $GROUPS",
            ),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toHaveLength(1);
         expect(warnings()[0].message).toContain("`a.org_id`");
      });

      it("on a dimension that reads one through an inlined join", async () => {
         await load(
            model('#(materialize) name="t" inline=["a"]', "org2 in $GROUPS"),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toHaveLength(1);
         expect(warnings()[0].message).toContain("`org2`");
      });

      it("when the window falls back to anything but live", async () => {
         await load(
            model(
               '#(materialize) name="t" inline=["a"] freshness.window="1h" freshness.fallback="stale_ok"',
            ),
         );
         expect(warnings()).toHaveLength(1);
      });

      it("on a v1 #@ persist whose query computes the gate field through a join", async () => {
         await load(queryShaped('#@ persist name="t"'));
         expect(kept()).toHaveLength(1);
         expect(warnings()).toHaveLength(1);
         expect(warnings()[0].message).toContain("`org`");
      });

      it("on a #(materialize) whose query computes the gate field through a join", async () => {
         await load(queryShaped('#(materialize) name="t"'));
         expect(kept()).toHaveLength(1);
         expect(warnings()).toHaveLength(1);
      });

      it("on a #(materialize) extending a query that computes the gate field through a join", async () => {
         await load(`${HEAD}
source: base is ${ORDERS} extend {
  join_one: a is accounts on account_id = a.id
}
source: q is base -> { select: id, amount, org is a.org_id }

#(access_filter) org in $GROUPS
#(materialize) name="t"
source: orders is q extend {
  measure: total is amount.sum()
}
`);
         expect(kept()).toHaveLength(1);
         expect(warnings()).toHaveLength(1);
      });
   });

   describe("is silent", () => {
      it("for a dimension through a join the table does not inline", async () => {
         await load(model('#(materialize) name="t"'));
         // Admitted all the same: the join is read live at every query.
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("for a dotted path through a join the table does not inline", async () => {
         await load(model('#(materialize) name="t"', "a.org_id in $GROUPS"));
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("for a dimension that reaches two hops past an inlined join, which the served copy keeps live", async () => {
         await load(`${HEAD}
source: owners is duckdb.sql("select 1 as id, 'acme' as org_id") extend { primary_key: id }
source: accts is ${ACCOUNTS} extend {
  primary_key: id
  join_one: o is owners on id = o.id
}

#(access_filter) org in $GROUPS
#(materialize) name="t" inline=["a"]
source: orders is ${ORDERS} extend {
  join_one: a is accts on account_id = a.id
  dimension: org is a.o.org_id
  measure: total is amount.sum()
}
`);
         expect(warnings()).toEqual([]);
      });

      it("for a v1 #@ persist on a table-shaped source, whose gate dimension reads its join at read", async () => {
         await load(model('#@ persist name="t"'));
         // Plan admits it, and its build refuses it
         // (persist-not-materializable: v1 builds only a query-shaped
         // source), so no table stores the joined value.
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("for a query that selects the gate field from its own table", async () => {
         await load(queryShaped('#@ persist name="t"', "org is org_id"));
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("with a freshness window that falls back to live", async () => {
         await load(
            model(
               '#(materialize) name="t" inline=["a"] freshness.window="1h" freshness.fallback="live"',
            ),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("with a freshness window and no fallback, which answers live past it", async () => {
         await load(
            model('#(materialize) name="t" inline=["a"] freshness.window="1h"'),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("with a freshness window that falls back to fail, which answers live past it", async () => {
         await load(
            model(
               '#(materialize) name="t" inline=["a"] freshness.window="1h" freshness.fallback="fail"',
            ),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("for a query-shaped table with a freshness window that falls back to live", async () => {
         await load(
            queryShaped(
               '#@ persist name="t" freshness.window="1h" freshness.fallback="live"',
            ),
         );
         expect(warnings()).toEqual([]);
      });

      it("for a gate on a plain column", async () => {
         await load(
            model('#(materialize) name="t" inline=["a"]', "org_id in $GROUPS"),
         );
         expect(kept()).toHaveLength(1);
         expect(warnings()).toEqual([]);
      });

      it("for an ungated table", async () => {
         await load(
            model('#(materialize) name="t" inline=["a"]').replace(
               "#(access_filter) org in $GROUPS\n",
               "",
            ),
         );
         expect(warnings()).toEqual([]);
      });

      it("for an extension that inherits the gate, which plan refuses", async () => {
         await load(`${model('#(materialize) name="t" inline=["a"]')}
#(materialize) name="t2" inline=["a"]
source: orders_ext is orders extend { measure: n is count() }
`);
         // Only the gated source itself is admitted; the extension is not.
         expect(kept()).toHaveLength(1);
         expect(warnings().map((w) => w.subject)).toEqual(["orders"]);
      });

      it("for a storage= table", async () => {
         await load(model('#(materialize) storage="lake" inline=["a"]'));
         expect(warnings()).toEqual([]);
      });
   });
});
