// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A persisted view and a persisted query over a gate, on both tiers, through
 * the real package path (load, plan, build, bind, query): the two legs refuse
 * the same shapes. A gate of the entry point, its own or one it inherits (an
 * `extend`, a `->` derivation), refuses both, named by the gate's kind. So
 * does a gate on a source the entry point only joins, whether the result
 * reads the joined source or not: live does not apply that gate (the gate
 * walk never follows a join, `governance/gate_plan.ts`), but a frozen table
 * is never built over a gate it reaches (`referencesAuthorize`, the walk
 * every mechanism's build is judged by), so neither leg builds one. Every
 * caller, restricted or not, gets live's rows, or live's denial.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const MODEL = `##! experimental { givens persistence }
import "raw.malloy"

given: REGIONS :: string[]
given: ROLE :: string

#(access_filter) home_region in $REGIONS
source: g_customers is customers_raw extend {}

#(authorize) $ROLE = 'admin'
source: l_customers is customers_raw extend {}

// The gates are on the joined sources, never on the entry point.
source: orders_l is orders_raw extend {
  join_one: lc is l_customers on customer_id = lc.id
  measure: n is count()
  #@ persist name="lv_sto" storage="lake"
  view: by_lc_sto is { group_by: lc.segment; aggregate: n; order_by: segment }
}

#@ persist name="lq_col"
query: q_lock_only is orders_l -> { group_by: lc.segment; aggregate: n; order_by: segment }

source: orders_j is orders_raw extend {
  join_one: c is g_customers on customer_id = c.id
  join_one: lc is l_customers on customer_id = lc.id
  measure: n is count()
  #@ persist name="jv_col"
  view: by_c_col is { group_by: c.home_region; aggregate: n; order_by: home_region }
  #@ persist name="jv_sto" storage="lake"
  view: by_c_sto is { group_by: c.segment; aggregate: n; order_by: segment }
  #@ persist name="jv_lock"
  view: by_lc is { group_by: lc.segment, region; aggregate: n; order_by: segment, region }
  // Reads no joined field.
  #@ persist name="jv_plain"
  view: by_region is { group_by: region; aggregate: n; order_by: region }
}

#@ persist name="jq_plain" storage="lake"
query: q_joined_plain is orders_j -> { group_by: status; aggregate: n; order_by: status }

#@ persist name="jq_col"
query: q_joined_col is orders_j -> { group_by: c.home_region, status; aggregate: n; order_by: home_region, status }

#@ persist name="jq_sto" storage="lake"
query: q_joined_sto is orders_j -> { group_by: c.segment, status; aggregate: n; order_by: segment, status }

#@ persist name="jq_lock"
query: q_joined_lock is orders_j -> { group_by: lc.segment; aggregate: n; order_by: segment }

// The entry point's own gate.
#@ persist name="oq_col"
query: q_own_col is g_customers -> { group_by: home_region; aggregate: k is count(); order_by: home_region }

#@ persist name="oq_sto" storage="lake"
query: q_own_sto is g_customers -> { group_by: segment, home_region; aggregate: k is count(); order_by: segment, home_region }

#@ persist name="oq_lock"
query: q_own_lock is l_customers -> { group_by: segment; aggregate: k is count(); order_by: segment }

// A gate the entry point inherits: through an extend, and through \`->\`.
source: g_ext is g_customers extend { measure: k is count() }
source: g_der is g_customers -> { select: id, segment, home_region }

#@ persist name="iq_ext"
query: q_inherit_ext is g_ext -> { group_by: segment; aggregate: k; order_by: segment }

#@ persist name="iq_der" storage="lake"
query: q_inherit_der is g_der -> { group_by: segment; aggregate: k is count(); order_by: segment }

source: g_ext_views is g_ext extend {
  #@ persist name="iv_ext"
  view: by_seg is { group_by: segment; aggregate: k; order_by: segment }
}
`;

type Givens = Record<string, string | string[]>;

/** Callers: restricted to one region, to none, and the lock's admin and non-admin. */
const CALLERS: Givens[] = [
   { REGIONS: ["north"], ROLE: "" },
   { REGIONS: [], ROLE: "" },
   { REGIONS: ["east", "west"], ROLE: "admin" },
];

interface Case {
   malloy: string;
   /** The leg that answers once built, or live when the result is refused. */
   servedBy: "view" | "query" | "live";
}

const JOINED: Case[] = [
   { malloy: "run: orders_j -> by_c_col", servedBy: "live" },
   { malloy: "run: orders_j -> by_c_sto", servedBy: "live" },
   { malloy: "run: orders_j -> by_lc", servedBy: "live" },
   { malloy: "run: orders_j -> by_region", servedBy: "live" },
   { malloy: "run: orders_l -> by_lc_sto", servedBy: "live" },
   { malloy: "run: q_joined_col", servedBy: "live" },
   { malloy: "run: q_joined_sto", servedBy: "live" },
   { malloy: "run: q_joined_lock", servedBy: "live" },
   { malloy: "run: q_joined_plain", servedBy: "live" },
   { malloy: "run: q_lock_only", servedBy: "live" },
];
const OWN_OR_INHERITED: Case[] = [
   { malloy: "run: q_own_col", servedBy: "live" },
   { malloy: "run: q_own_sto", servedBy: "live" },
   { malloy: "run: q_own_lock", servedBy: "live" },
   { malloy: "run: q_inherit_ext", servedBy: "live" },
   { malloy: "run: q_inherit_der", servedBy: "live" },
   { malloy: "run: g_ext_views -> by_seg", servedBy: "live" },
];
const CASES = [...JOINED, ...OWN_OR_INHERITED];

describe("a persisted view or query and the gates it reaches", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": MODEL,
      });
      for (const c of CASES) {
         for (const [i, g] of CALLERS.entries()) {
            live.set(
               `${c.malloy}#${i}`,
               await loader.run("m.malloy", c.malloy, g),
            );
         }
      }
      fixture = await loader.bind();
   }, 180_000);

   afterAll(async () => {
      await loader?.dispose();
      restore?.();
      await freshLoadPool();
   });

   it("builds no view or query over a gate it reaches, on either tier: the entry point's own, an inherited one, or a joined one", () => {
      expect(fixture.buildErrors).toEqual({});
      expect(fixture.built).toEqual([]);
      const refusals = Object.values(
         (fixture.pkg.getBuildPlan()?.refusedSources ?? {}) as Record<
            string,
            { name: string; tier: string; reason?: string }
         >,
      )
         .map((r) => `${r.name}:${r.tier}:${r.reason}`)
         .sort();
      expect(refusals).toEqual(
         [
            // A joined gate, read or not: named by the kinds the walk finds
            // (orders_j joins a row filter and a lock).
            "orders_j__by_c_col__view:database:access_filter",
            "orders_j__by_c_sto__view:storage:access_filter",
            "orders_j__by_lc__view:database:access_filter",
            "orders_j__by_region__view:database:access_filter",
            "orders_l__by_lc_sto__view:storage:authorize",
            "q_joined_col__query:database:access_filter",
            "q_joined_lock__query:database:access_filter",
            "q_joined_plain__query:storage:access_filter",
            "q_joined_sto__query:storage:access_filter",
            "q_lock_only__query:database:authorize",
            // The entry point's own gate.
            "q_own_col__query:database:access_filter",
            "q_own_lock__query:database:authorize",
            "q_own_sto__query:storage:access_filter",
            // An inherited gate, through an extend and through `->`.
            "g_ext_views__by_seg__view:database:access_filter",
            "q_inherit_der__query:storage:access_filter",
            "q_inherit_ext__query:database:access_filter",
         ].sort(),
      );
   });

   for (const c of CASES) {
      it(`${c.malloy}: every caller gets live's answer, from ${c.servedBy}`, async () => {
         for (const [i, g] of CALLERS.entries()) {
            const before = live.get(`${c.malloy}#${i}`)!;
            const after = await fixture.run("m.malloy", c.malloy, g);
            if ("error" in before) {
               // Live's denial (a lock the caller fails) is the served one too.
               expect("error" in after ? after.error : "answered").toBe(
                  before.error,
               );
               continue;
            }
            if ("error" in after) throw new Error(after.error);
            expect(
               rowDifference(before.answer.rows, after.answer.rows),
            ).toBeUndefined();
            expect([c.malloy, i, after.answer.servedBy]).toEqual([
               c.malloy,
               i,
               c.servedBy,
            ]);
         }
      });
   }

   it("a restricted caller reads every row through a joined gate, live and served alike", async () => {
      // The joined source's filter is applied on neither path: a caller with
      // no region still sees every region's counts.
      const g = { REGIONS: [], ROLE: "" };
      const before = live.get(`run: q_joined_col#1`)!;
      const after = await fixture.run("m.malloy", "run: q_joined_col", g);
      if ("error" in before || "error" in after) throw new Error("errored");
      const regions = new Set(after.answer.rows.map((r) => r.home_region));
      expect(regions.size).toBeGreaterThan(1);
      expect(after.answer.rows).toEqual(before.answer.rows);
   });
});
