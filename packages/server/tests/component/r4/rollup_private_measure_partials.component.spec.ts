// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two measures in one `#(rollup)`, read through a source that keeps one
 * public and makes the other private. The variant restates each field's
 * access (rollup_variant_text.ts, `internalPartials`), and the access check
 * (`keepsAccess`) needs each partial (`total__partial`) at least as hidden as
 * its measure. The partials were always `internal`, so a private `total`
 * failed the check and even a query that reads only `n` answered live.
 *
 * The oracle is the same server's live answer: equal rows, answered from the
 * rollup. A query reading the private measure is refused, as live refuses it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const ORDERS =
   "id,amount,region\n1,10,east\n2,20,west\n3,30,east\n4,5,west\n5,7,north\n";

const MODEL = `##! experimental.access_modifiers
source: orders is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
  #(rollup) grain=["region"]
  measure: n is count()
}
source: n_only is orders include { public: region, n; private: total }
`;

const N_BY_REGION =
   "run: n_only -> { group_by: region; aggregate: n; order_by: region }";
const TOTAL_BY_REGION = "run: n_only -> { group_by: region; aggregate: total }";

function rowsOf(o: Outcome | undefined): Record<string, unknown>[] {
   return o && "answer" in o ? o.answer.rows : [];
}

function describeOutcome(o: Outcome | undefined): string {
   if (!o) return "no outcome";
   if ("error" in o) return `error: ${o.error}`;
   return `${o.answer.servedBy} ${JSON.stringify(o.answer.declines ?? o.answer.servedSkip ?? {})}`;
}

describe("a rollup measure made private by a refinement keeps its partials private", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;
   const live: Record<string, Outcome> = {};
   const served: Record<string, Outcome> = {};

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": MODEL, "orders.csv": ORDERS });
      for (const q of [N_BY_REGION, TOTAL_BY_REGION]) {
         live[q] = await loader.run("m.malloy", q);
      }
      fixture = await loader.bind({ includeRollups: true });
      for (const q of [N_BY_REGION, TOTAL_BY_REGION]) {
         served[q] = await fixture.run("m.malloy", q);
      }
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("builds one rollup for both measures", () => {
      expect(fixture?.buildErrors).toEqual({});
      expect(fixture?.built.map((b) => b.name)).toHaveLength(1);
   });

   it("answers the public measure from the rollup, equal to live", () => {
      expect(describeOutcome(live[N_BY_REGION])).toStartWith("live");
      expect(describeOutcome(served[N_BY_REGION])).toStartWith("rollup");
      expect(rowsOf(served[N_BY_REGION]).length).toBeGreaterThan(0);
      expect(
         rowDifference(rowsOf(live[N_BY_REGION]), rowsOf(served[N_BY_REGION])),
      ).toBeUndefined();
   });

   it("refuses the private measure, as live refuses it", () => {
      const before = live[TOTAL_BY_REGION];
      const after = served[TOTAL_BY_REGION];
      expect(before && "error" in before).toBe(true);
      expect(after && "error" in after).toBe(true);
   });
});

/**
 * A public rolled measure whose name starts with a private field's
 * (`foo__bar` beside a private `foo`): its generated `foo__bar__partial` is
 * named after `foo` as well, and `keepsAccess` needs it at least as hidden
 * as `foo`. It was `internal`, so the rollup was declined.
 */
describe("a rolled measure named after a private field keeps its partials private", () => {
   const PREFIXED = `##! experimental.access_modifiers
source: orders is duckdb.table('orders.csv') extend {
  dimension: foo is upper(region)
  #(rollup) grain=["region"]
  measure: foo__bar is amount.sum()
}
source: s is orders include { public: region, foo__bar; private: foo }
`;
   const BY_REGION =
      "run: s -> { group_by: region; aggregate: foo__bar; order_by: region }";
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;
   let live: Outcome | undefined;
   let served: Outcome | undefined;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         "m.malloy": PREFIXED,
         "orders.csv": ORDERS,
      });
      live = await loader.run("m.malloy", BY_REGION);
      fixture = await loader.bind({ includeRollups: true });
      served = await fixture.run("m.malloy", BY_REGION);
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("answers the measure from the rollup, equal to live", () => {
      expect(fixture?.buildErrors).toEqual({});
      expect(describeOutcome(live)).toStartWith("live");
      expect(describeOutcome(served)).toStartWith("rollup");
      expect(rowsOf(served).length).toBeGreaterThan(0);
      expect(rowDifference(rowsOf(live), rowsOf(served))).toBeUndefined();
   });
});
