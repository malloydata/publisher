// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source with an unbound parameter (`s(x::number) is …`), on every
 * mechanism and both tiers, through the real package path (load, plan,
 * build, bind, query). One rule everywhere: a source with ANY unbound
 * parameter is never stored, whether or not its rows read it. It is refused
 * `free_parameter` (database and `storage=` `#@ persist`, `#(materialize)`
 * on both tiers, a rollup of it) and every invocation is answered live. A
 * source whose parameters are all bound (`s(x is 1)`, or an extension or
 * query over such an invocation) is an ordinary source: built and served,
 * with live's rows.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   LAKE,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const MODEL = `##! experimental { persistence parameters }
import "raw.malloy"

source: by_status is orders_raw -> { group_by: status, region; aggregate: n is count() }
source: reads_x(x::number) is orders_raw extend { where: amount > x }

// #@ persist: a query-shaped source cannot read its parameter in its query;
// one its own field reads; and a bound invocation.
#@ persist name="up_pc"
source: pc(x::number) is by_status -> { select: status, region, n }

#@ persist name="up_ps" storage="${LAKE}"
source: ps(x::number) is by_status -> { group_by: status, region; aggregate: n is n.sum() } extend {
  dimension: over is n > x
}

#@ persist name="up_pc_bound"
source: pc_bound is reads_x(x is 50) -> { group_by: status; aggregate: n is count() }

#@ persist name="up_ps_bound" storage="${LAKE}"
source: ps_bound is reads_x(x is 50) -> { group_by: region; aggregate: n is count() }

// #(materialize): unread, read, and a query source over a bound invocation.
#(materialize) name="up_mc"
source: mc(x::number) is orders_raw extend { dimension: k is 1 }

#(materialize) storage="${LAKE}"
source: ms(x::number) is orders_raw extend { where: amount > x }

#(materialize) name="up_mc_bound"
source: mc_bound is reads_x(x is 50) -> { select: * } extend { dimension: k is 1 }

#(materialize) storage="${LAKE}"
source: ms_bound is reads_x(x is 50) -> { select: * } extend { dimension: k2 is 2 }

// Rollups: over an unread and a read unbound parameter, and over a query
// source over a bound invocation.
source: rc(x::number) is orders_raw extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs(x::number) is orders_raw extend {
  where: amount > x
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}

source: rc_bound is reads_x(x is 50) -> { select: * } extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs_bound is reads_x(x is 50) -> { select: * } extend {
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}
`;

interface Case {
   cell: string;
   malloy: string;
   /** The leg that answers: a table's, or live. */
   servedBy: "materialized" | "rollup" | "live";
}

const CASES: Case[] = [
   {
      cell: "pc: unbound, unread",
      malloy:
         "run: pc(x is 1) -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "ps: unbound, read by a field",
      malloy:
         "run: ps(x is 1) -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "pc: bound",
      malloy:
         "run: pc_bound -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "ps: bound",
      malloy:
         "run: ps_bound -> { group_by: region; aggregate: t is n.sum(); order_by: region }",
      servedBy: "materialized",
   },
   {
      cell: "mc: unbound, unread",
      malloy:
         "run: mc(x is 1) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "ms: unbound, read",
      malloy:
         "run: ms(x is 50) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "mc: bound",
      malloy:
         "run: mc_bound -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "ms: bound",
      malloy:
         "run: ms_bound -> { group_by: region; aggregate: c is count(); order_by: region }",
      servedBy: "materialized",
   },
   {
      cell: "rc: unbound, unread",
      malloy:
         "run: rc(x is 1) -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "live",
   },
   {
      cell: "rs: unbound, read",
      malloy:
         "run: rs(x is 100) -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "live",
   },
   {
      cell: "rc: bound",
      malloy:
         "run: rc_bound -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "rollup",
   },
   {
      cell: "rs: bound",
      malloy:
         "run: rs_bound -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "rollup",
   },
];

describe("a source with an unbound parameter, on every mechanism", () => {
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
         live.set(c.malloy, await loader.run("m.malloy", c.malloy));
      }
      fixture = await loader.bind({ includeRollups: true });
   }, 180_000);

   afterAll(async () => {
      await loader?.dispose();
      restore?.();
      await freshLoadPool();
   });

   it("refuses every source with an unbound parameter, free_parameter, and builds every bound one", () => {
      expect(fixture.buildErrors).toEqual({});
      const plan = fixture.pkg.getBuildPlan();
      const rollup = (name: string) => name.replace(/__rollup__.*$/, " rollup");
      expect(
         fixture.built.map((b) => `${rollup(b.name)}:${b.tier}`).sort(),
      ).toEqual(
         [
            "mc_bound:database",
            "ms_bound:storage",
            "pc_bound:database",
            "ps_bound:storage",
            "rc_bound rollup:database",
            "rs_bound rollup:storage",
         ].sort(),
      );
      const refused = Object.values(plan?.refusedSources ?? {}) as {
         name: string;
         tier: string;
         reason?: string;
         message: string;
      }[];
      expect(
         refused.map((r) => `${r.name}:${r.tier}:${r.reason}`).sort(),
      ).toEqual(
         [
            "mc:database:free_parameter",
            "ms:storage:free_parameter",
            "pc:database:free_parameter",
            "ps:storage:free_parameter",
            "rc.total:database:free_parameter",
            "rs.total:storage:free_parameter",
         ].sort(),
      );
      for (const r of refused) {
         expect(r.message).toContain(
            "declares unbound parameter(s) 'x'; a source with an unbound parameter is not stored",
         );
      }
      expect(
         (plan as { omittedSources?: unknown[] } | undefined)?.omittedSources ??
            [],
      ).toEqual([]);
   });

   for (const c of CASES) {
      it(`${c.cell}: answered from ${c.servedBy}, equal to live`, async () => {
         const before = live.get(c.malloy)!;
         const after = await fixture.run("m.malloy", c.malloy);
         if ("error" in before) throw new Error(before.error);
         if ("error" in after) throw new Error(after.error);
         expect(before.answer.rows.length).toBeGreaterThan(0);
         expect(
            rowDifference(before.answer.rows, after.answer.rows),
         ).toBeUndefined();
         expect([c.cell, after.answer.servedBy]).toEqual([c.cell, c.servedBy]);
      });
   }
});
