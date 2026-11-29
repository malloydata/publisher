// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A source that extends a bound invocation of a source that reads the
 * parameter it binds (`reads_x(x is 50) extend { … }`), through the real
 * package path (load, plan, build, bind, query). Malloy cannot key its build,
 * and it used to be dropped from the plan with no warning (an `unkeyable`
 * omission, no refusal, no verdict). It is now refused by name,
 * `bound_invocation_unkeyable`, under `#(materialize)` and `#(rollup)` on
 * both tiers, with the mechanism's `*-not-built` warning naming what stores
 * it instead, and a `refused` serve verdict; its queries answer live, as
 * before. The shapes that work are unchanged: a query source over the
 * invocation, and an extension of a call whose source reads no parameter.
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

source: reads_x(x::number) is orders_raw extend { where: amount > x }
source: ignores_x(x::number) is orders_raw extend { dimension: k0 is 0 }

#(materialize) name="bi_mc"
source: mc is reads_x(x is 50) extend { dimension: kk is 1 }

#(materialize) storage="${LAKE}"
source: ms is reads_x(x is 50) extend { dimension: kk is 2 }

source: rc is reads_x(x is 50) extend {
  #(rollup) grain=["status"]
  measure: total is amount.sum()
}

source: rs is reads_x(x is 50) extend {
  #(rollup) grain=["region"] storage="${LAKE}"
  measure: total is amount.sum()
}

// Through another source: an extension of the refused mc, a
// #(materialize) and a rollup over an un-annotated bound-invocation extend.
#(materialize) name="bi_two"
source: e_two is mc extend { dimension: k3 is 3 }

source: e_mid is reads_x(x is 50) extend { dimension: km is 1 }

#(materialize) name="bi_over_mid"
source: e_over_mid is e_mid extend { dimension: k4 is 4 }

source: r_mid is e_mid extend {
  #(rollup) grain=["status"]
  measure: t is amount.sum()
}

// A persisted view on such an extend, and a persisted named query over it.
source: pv is reads_x(x is 50) extend {
  dimension: kv is 1
  #@ persist name="bi_view"
  view: by_status is { group_by: status; aggregate: c is count() }
}

#@ persist name="bi_query"
query: pq is pv -> { group_by: status; aggregate: c is count() }

// What works, unchanged: a query source over the invocation, an extension
// of a call whose source reads no parameter, and one joining a call whose
// source does (the reference is the joined call's, not its own).
#(materialize) name="bi_join"
source: e_join is ignores_x(x is 3) extend {
  join_one: j is reads_x(x is 50) on id = j.id
}

#@ persist name="bi_query"
source: as_query is reads_x(x is 50) -> { group_by: status; aggregate: n is count() }

#(materialize) name="bi_ignores"
source: over_ignores is ignores_x(x is 50) extend { dimension: kk is 3 }
`;

interface Case {
   cell: string;
   malloy: string;
   servedBy: "materialized" | "rollup" | "live";
}

const CASES: Case[] = [
   {
      cell: "#(materialize), database",
      malloy:
         "run: mc -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "#(materialize) storage=",
      malloy:
         "run: ms -> { group_by: region; aggregate: c is count(); order_by: region }",
      servedBy: "live",
   },
   {
      cell: "#(rollup), database",
      malloy:
         "run: rc -> { group_by: status; aggregate: total; order_by: status }",
      servedBy: "live",
   },
   {
      cell: "#(rollup) storage=",
      malloy:
         "run: rs -> { group_by: region; aggregate: total; order_by: region }",
      servedBy: "live",
   },
   {
      cell: "a persisted view on the extend",
      malloy: "run: pv -> by_status",
      servedBy: "live",
   },
   {
      cell: "a persisted named query over the extend",
      malloy: "run: pq",
      servedBy: "live",
   },
   {
      cell: "an extension of the refused source",
      malloy:
         "run: e_two -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "#(materialize) over an un-annotated bound-invocation extend",
      malloy:
         "run: e_over_mid -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "#(rollup) over an un-annotated bound-invocation extend",
      malloy:
         "run: r_mid -> { group_by: status; aggregate: t; order_by: status }",
      servedBy: "live",
   },
   {
      // Built, as on main; its queries are answered live, as on main.
      cell: "an extension joining a call whose source reads its parameter",
      malloy:
         "run: e_join -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "live",
   },
   {
      cell: "a query source over the invocation, #@ persist",
      malloy:
         "run: as_query -> { group_by: status; aggregate: t is n.sum(); order_by: status }",
      servedBy: "materialized",
   },
   {
      cell: "an extension of a call whose source reads no parameter",
      malloy:
         "run: over_ignores -> { group_by: status; aggregate: c is count(); order_by: status }",
      servedBy: "materialized",
   },
];

describe("an extension of a bound invocation that cannot be keyed", () => {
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

   it("refuses it by name on every mechanism and tier, with a warning and a verdict, and drops nothing silently", () => {
      expect(fixture.buildErrors).toEqual({});
      const plan = fixture.pkg.getBuildPlan();
      expect(
         Object.values(plan?.refusedSources ?? {})
            .map((r) => `${r.name}:${r.tier}:${r.reason}`)
            .sort(),
      ).toEqual(
         [
            "mc:database:bound_invocation_unkeyable",
            "ms:storage:bound_invocation_unkeyable",
            "e_two:database:upstream_table_unusable",
            "pv__by_status__view:database:bound_invocation_unkeyable",
            "pq__query:database:bound_invocation_unkeyable",
            "e_over_mid:database:bound_invocation_unkeyable",
            "r_mid.t:database:bound_invocation_unkeyable",
            "rc.total:database:bound_invocation_unkeyable",
            "rs.total:storage:bound_invocation_unkeyable",
         ].sort(),
      );
      expect(
         (plan as { omittedSources?: unknown[] } | undefined)?.omittedSources ??
            [],
      ).toEqual([]);
      const warned = fixture.warnings
         .filter(
            (w) =>
               (w.message ?? "").includes("bound invocation") &&
               ["mc", "ms", "rc", "rs"].includes(
                  (w.subject ?? "").split(".")[0],
               ),
         )
         .map((w) => `${w.code}:${w.subject}`)
         .sort();
      expect(warned).toEqual(
         [
            "materialize-not-built:mc",
            "materialize-not-built:ms",
            "rollup-not-built:rc.total",
            "rollup-not-built:rs.total",
         ].sort(),
      );
      for (const w of fixture.warnings.filter(
         (w) =>
            (w.message ?? "").includes("bound invocation") &&
            ["mc", "ms", "rc", "rs"].includes((w.subject ?? "").split(".")[0]),
      )) {
         expect(w.message).toContain(
            "Write it as a query source over the invocation",
         );
         expect(w.message).toContain("-> { select: * } extend");
      }
      const verdicts = fixture.pkg
         .materialization()
         .serveVerdicts()
         .filter((v) =>
            ["mc", "ms", "rc", "rs"].includes(v.sourceName.split(".")[0]),
         )
         .map((v) => `${v.sourceName}:${v.verdict}:${v.reason}`)
         .sort();
      expect(verdicts).toEqual(
         [
            "mc:live:refused",
            "ms:live:refused",
            "rc.total:live:refused",
            "rs.total:live:refused",
         ].sort(),
      );
   });

   it("refuses the shapes through another source by name, with a warning, as main refused the extension of a refused parent", () => {
      const warned = (subject: string) =>
         fixture.warnings.find((w) => w.subject === subject);
      expect(warned("e_two")?.message).toContain(
         "extends a bound invocation that cannot be keyed",
      );
      expect(warned("e_over_mid")?.message).toContain(
         "it extends 'e_mid', which extends a bound invocation",
      );
      expect(warned("r_mid.t")?.code).toBe("rollup-not-built");
      const legs = fixture.warnings
         .filter(
            (w) =>
               (w.message ?? "").includes("bound invocation") &&
               ["persist-view-not-built", "persist-query-not-built"].includes(
                  w.code ?? "",
               ),
         )
         .map((w) => w.code)
         .sort();
      expect(legs).toEqual([
         "persist-query-not-built",
         "persist-view-not-built",
      ]);
   });

   it("plans and builds the shapes that work", () => {
      expect(fixture.built.map((b) => `${b.name}:${b.tier}`).sort()).toEqual([
         "as_query:database",
         "e_join:database",
         "over_ignores:database",
      ]);
   });

   for (const c of CASES) {
      it(`${c.cell}: answered from ${c.servedBy}, equal to live`, async () => {
         const before = live.get(c.malloy)!;
         const after = await fixture.run("m.malloy", c.malloy);
         if ("error" in before) {
            // Malloy answers a query on an extension of an extension of a
            // bound invocation with an error, live: the refused source
            // answers the same.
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
});
