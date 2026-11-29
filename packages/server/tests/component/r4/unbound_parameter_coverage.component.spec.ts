// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source with an unbound parameter (`s(x::number) is …`), on every
 * mechanism and both tiers, through the real package path (load, plan,
 * build, bind, query). One rule everywhere: a parameter the source's rows
 * read makes it a template instantiated per query, with no single relation
 * to store, so it is refused `free_parameter` and answered live; a
 * parameter it does not read leaves it one relation, so it is planned,
 * built (the parameter passed as `null`) and serves every invocation
 * (`s(x is 1) -> { … }`) with live's rows. A parameter forwarded by an
 * extension (`s2(y::number) is s(x is y)`) is read exactly when the source
 * it is forwarded to reads it. A rollup follows its base. Database
 * `#@ persist` plans what Malloy keys, as before.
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

// #@ persist: a query-shaped source, whose query cannot read its parameter.
#@ persist name="up_pc"
source: pc(x::number) is by_status -> { select: status, region, n }

#@ persist name="up_ps" storage="${LAKE}"
source: ps(x::number) is by_status -> { group_by: status, region; aggregate: n is n.sum() }

// #(materialize): unread, read, and forwarded either way.
source: reads_x(x::number) is orders_raw extend { where: amount > x }
source: ignores_x(x::number) is orders_raw extend { dimension: k0 is 0 }

#(materialize) name="up_mc"
source: mc(x::number) is orders_raw extend { dimension: k is 1 }

#(materialize) storage="${LAKE}"
source: ms(x::number) is orders_raw extend { dimension: k2 is 2 }

#(materialize) name="up_mc_read"
source: mc_read(x::number) is orders_raw extend { where: amount > x }

#(materialize) storage="${LAKE}"
source: ms_read(x::number) is orders_raw extend { dimension: over is amount > x }

// An extension of a stored parent over a bound invocation of it.
#(materialize) name="up_mc_chain"
source: mc_chain is mc(x is 1) extend { where: amount > 10 }

#(materialize) name="up_mc_fwd"
source: mc_fwd(y::number) is ignores_x(x is y)

#(materialize) storage="${LAKE}"
source: ms_fwd_read(y::number) is reads_x(x is y)

// Rollups follow their base.
source: rc(x::number) is orders_raw extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs(x::number) is orders_raw extend {
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}

source: rc_read(x::number) is orders_raw extend {
  where: amount > x
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs_read(x::number) is orders_raw extend {
  where: amount > x
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}

source: rc_fwd(y::number) is ignores_x(x is y) extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs_fwd_read(y::number) is reads_x(x is y) extend {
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
      cell: "pc: unread",
      malloy:
         "run: pc(x is 1) -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "ps: unread",
      malloy:
         "run: ps(x is 1) -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "mc: unread",
      malloy:
         "run: mc(x is 1) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "ms: unread",
      malloy:
         "run: ms(x is 7) -> { group_by: region; aggregate: c is count(); order_by: region }",
      servedBy: "materialized",
   },
   {
      cell: "mc: read",
      malloy:
         "run: mc_read(x is 50) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "ms: read",
      malloy:
         "run: ms_read(x is 50) -> { group_by: over; aggregate: c is count(); order_by: over }",
      servedBy: "live",
   },
   {
      cell: "mc: an extension over a bound invocation of a stored parent",
      malloy:
         "run: mc_chain -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "mc: forwarded, unread",
      malloy:
         "run: mc_fwd(y is 1) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "ms: forwarded, read",
      malloy:
         "run: ms_fwd_read(y is 50) -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "rc: unread",
      malloy:
         "run: rc(x is 1) -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "rollup",
   },
   {
      cell: "rs: unread",
      malloy:
         "run: rs(x is 1) -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "rollup",
   },
   {
      cell: "rc: read",
      malloy:
         "run: rc_read(x is 100) -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "live",
   },
   {
      cell: "rs: read",
      malloy:
         "run: rs_read(x is 100) -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "live",
   },
   {
      cell: "rc: forwarded, unread",
      malloy:
         "run: rc_fwd(y is 1) -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "rollup",
   },
   {
      cell: "rs: forwarded, read",
      malloy:
         "run: rs_fwd_read(y is 100) -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "live",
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

   it("plans and builds a source whose rows read no unbound parameter, and refuses one whose rows read one, free_parameter", () => {
      expect(fixture.buildErrors).toEqual({});
      const plan = fixture.pkg.getBuildPlan();
      const rollup = (name: string) => name.replace(/__rollup__.*$/, " rollup");
      expect(
         Object.values(plan?.sources ?? {})
            .map((s) => rollup(s.name))
            .sort(),
      ).toEqual(
         [
            "mc",
            "mc_chain",
            "mc_fwd",
            "ms",
            "pc",
            "ps",
            "rc rollup",
            "rc_fwd rollup",
            "rs rollup",
         ].sort(),
      );
      // rc_fwd's rollup is rc's relation, so the two share one table.
      expect(
         fixture.built.map((b) => `${rollup(b.name)}:${b.tier}`).sort(),
      ).toEqual(
         [
            "mc:database",
            "mc_chain:database",
            "mc_fwd:database",
            "ms:storage",
            "pc:database",
            "ps:storage",
            "rc rollup:database",
            "rs rollup:storage",
         ].sort(),
      );
      expect(
         Object.values(plan?.refusedSources ?? {})
            .map((r) => `${r.name}:${r.tier}:${r.reason}`)
            .sort(),
      ).toEqual(
         [
            "mc_read:database:free_parameter",
            "ms_fwd_read:storage:free_parameter",
            "ms_read:storage:free_parameter",
            "rc_read.total:database:free_parameter",
            "rs_fwd_read.total:storage:free_parameter",
            "rs_read.total:storage:free_parameter",
         ].sort(),
      );
      expect(
         (plan as { omittedSources?: unknown[] } | undefined)?.omittedSources ??
            [],
      ).toEqual([]);
   });

   for (const c of CASES) {
      it(`${c.cell}: answered from ${c.servedBy}, equal to live`, async () => {
         const before = live.get(c.malloy)!;
         const after = await fixture.run("m.malloy", c.malloy);
         if ("error" in before) {
            // Malloy answers a parameter forwarded to one its source reads
            // with an error, live: the refused source answers the same.
            expect(c.servedBy).toBe("live");
            expect("error" in after ? after.error : "answered").toBe(
               before.error,
            );
            return;
         }
         if ("error" in after) throw new Error(after.error);
         expect(before.answer.rows.length).toBeGreaterThan(0);
         expect(
            rowDifference(before.answer.rows, after.answer.rows),
         ).toBeUndefined();
         expect([c.cell, after.answer.servedBy]).toEqual([c.cell, c.servedBy]);
      });
   }

   it("a stored table over an unread parameter answers every argument alike, as live does", async () => {
      for (const x of [0, 1000]) {
         const malloy = `run: mc(x is ${x}) -> { aggregate: c is count() }`;
         const after = await fixture.run("m.malloy", malloy);
         if ("error" in after) throw new Error(after.error);
         expect(after.answer.servedBy).toBe("materialized");
         expect(after.answer.rows).toEqual([{ c: 48 }]);
      }
   });
});
