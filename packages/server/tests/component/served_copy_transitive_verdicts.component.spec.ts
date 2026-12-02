// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored query-shaped source reached through an import of an import: its
 * serve verdict and each query's path report agree with the route the
 * router takes.
 *
 * `top.malloy` imports `mid.malloy`, which imports `base.malloy`, the file
 * that declares the stored sources; `direct.malloy` imports `base.malloy`
 * itself (the control). Three shapes, each on `storage=` and the database
 * tier, were answered live through the transitive import while the verdict
 * said `serves` with no `notServedIn` (or the defect's `not_rerooted`), and
 * the database tier's path report named no table considered:
 *
 * 1. a stored source with its own `#(access_filter)`: still answered live
 *    (the gate's declaring source is replaced in `top`'s copy, so it cannot
 *    be grafted there), and now named `inherited_gate` in `top`, with the
 *    table it did not read on both tiers' path reports;
 * 2. a source over it with a `where:` on a column its query computes
 *    (`where: n > 1` over a count): on `storage=` the scope was taken for
 *    one no stored column holds exactly (`served_copy_row_scope_inexact`);
 *    now served, as through a direct import;
 * 3. a query stage over an inline extension of it
 *    (`s is q extend { join_one: r … } -> { group_by: r.label … }`, and on
 *    `storage=` one that adds a dimension): left
 *    out of `top`'s copy as nothing it reads (`not_rerooted`); now served,
 *    as through a direct import. One whose join the copy leaves out across
 *    connections is answered live on its own, and leaves every other
 *    source over the same stored source served.
 *
 * Every answer equals live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   LAKE,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const DATA = {
   "deals.csv": "deal_id,region,amt\n1,a,10\n2,b,20\n3,a,30\n",
   "regions.csv": "rid,label\na,Alpha\nb,Beta\n",
};

const stored = (name: string, storage: boolean, gated = false) =>
   `${gated ? "#(access_filter) region = $REGION\n" : ""}#@ persist name="${name}"${
      storage ? ` storage="${LAKE}"` : ""
   }
source: ${name} is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
`;

const BASE = `##! experimental { persistence givens }
given: REGION :: string
${stored("qg_lake", true, true)}${stored("qg_db", false, true)}${stored("qc_lake", true)}${stored("qc_db", false)}${stored("qx_lake", true)}${stored("qx_db", false)}`;

// The sources over each stored shape, as `mid.malloy` and `direct.malloy`
// declare them: `p` prefixes each name.
const OVER = (p: string) => `
source: ${p}g_lake is qg_lake extend { dimension: twice is n * 2 }
source: ${p}g_db is qg_db extend { dimension: twice is n * 2 }
source: ${p}c_lake is qc_lake extend { where: n > 1 }
source: ${p}c_db is qc_db extend { where: n > 1 }
source: ${p}x_lake is qx_lake extend {
  dimension: label is concat('L-', region)
} -> { group_by: label; aggregate: t is n.sum() }
source: ${p}x_db is qx_db extend {
  join_one: r is duckdb.table('regions.csv') on region = r.rid
} -> { group_by: r.label; aggregate: t is n.sum() }
`;

const FILES = {
   "base.malloy": BASE,
   "mid.malloy": `##! experimental { persistence givens }
import "base.malloy"
${OVER("v")}`,
   "top.malloy": `##! experimental { persistence givens }
import "mid.malloy"
given: REGION :: string
`,
   "direct.malloy": `##! experimental { persistence givens }
import "base.malloy"
${OVER("d")}`,
   ...DATA,
};

const BY_REGION =
   "-> { group_by: region; aggregate: total is n.sum(); order_by: region }";
const BY_LABEL =
   "-> { group_by: label; aggregate: x is t.sum(); order_by: label }";

interface Shape {
   /** The stored source. */
   stored: string;
   /** The source over it, without its `v`/`d` prefix. */
   over: string;
   query: string;
   givens?: Record<string, string>;
   /** The verdict, `name:verdict` and each `notServedIn` entry. */
   verdict: string;
   /** How `top.malloy` answers: from the table, or live. */
   top: "materialized" | "live";
   /** A `top.malloy` answered live: its path report's skipped candidate. */
   skipped?: { reason: string; code?: string; declineCode: string };
}

const GATE_SKIP = {
   reason: "NOT_SERVED",
   code: "served_copy",
   declineCode: "served_copy_not_served",
};

const SHAPES: Record<string, Shape> = {
   "a stored source with its own gate, storage=": {
      stored: "qg_lake",
      over: "g_lake",
      query: BY_REGION,
      givens: { REGION: "a" },
      verdict: "qg_lake:serves top.malloy=inherited_gate",
      top: "live",
      skipped: GATE_SKIP,
   },
   "a stored source with its own gate, database": {
      stored: "qg_db",
      over: "g_db",
      query: BY_REGION,
      givens: { REGION: "a" },
      verdict: "qg_db:serves top.malloy=inherited_gate",
      top: "live",
      skipped: GATE_SKIP,
   },
   "a where: on a computed column, storage=": {
      stored: "qc_lake",
      over: "c_lake",
      query: BY_REGION,
      verdict: "qc_lake:serves",
      top: "materialized",
   },
   "a where: on a computed column, database": {
      stored: "qc_db",
      over: "c_db",
      query: BY_REGION,
      verdict: "qc_db:serves",
      top: "materialized",
   },
   "a query stage over an inline extension, storage=": {
      stored: "qx_lake",
      over: "x_lake",
      query: BY_LABEL,
      verdict: "qx_lake:serves",
      top: "materialized",
   },
   "a query stage over an inline extension, database": {
      stored: "qx_db",
      over: "x_db",
      query: BY_LABEL,
      verdict: "qx_db:serves",
      top: "materialized",
   },
};

/** Where an answer came from, and its rows as text (or the error). */
function answer(o: Outcome | undefined): { servedBy: string; rows: string } {
   if (!o) return { servedBy: "missing", rows: "" };
   if ("error" in o) return { servedBy: "error", rows: o.error };
   return {
      servedBy: o.answer.servedBy,
      rows: JSON.stringify(o.answer.rows, (_k, v: unknown) =>
         typeof v === "bigint" ? v.toString() : v,
      ),
   };
}

/** A source's verdict: `name:verdict`, then each `model=reasons`. */
function verdictOf(fixture: LoadedFixture | undefined, name: string): string {
   const v = fixture?.pkg
      .materialization()
      .serveVerdicts()
      .find((x) => x.sourceName === name);
   if (!v) return `${name}: no verdict`;
   return [
      `${name}:${v.verdict}${v.reason ? `:${v.reason}` : ""}`,
      ...(v.notServedIn ?? []).map((n) => `${n.model}=${n.reasons.join(",")}`),
   ].join(" ");
}

/** Loads `files`, answers each query live and then served. */
function harness(
   files: Record<string, string>,
   cases: () => Record<
      string,
      { model: string; query: string; givens?: Record<string, string> }
   >,
) {
   const state: {
      loader?: Awaited<ReturnType<typeof loadFixture>>;
      fixture?: LoadedFixture;
      live: Record<string, Outcome>;
      served: Record<string, Outcome>;
      restore?: () => void;
   } = { live: {}, served: {} };
   beforeAll(async () => {
      state.restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      state.loader = await loadFixture(files);
      for (const [name, q] of Object.entries(cases())) {
         state.live[name] = await state.loader.run(q.model, q.query, q.givens);
      }
      state.fixture = await state.loader.bind();
      for (const [name, q] of Object.entries(cases())) {
         state.served[name] = await state.fixture.run(
            q.model,
            q.query,
            q.givens,
         );
      }
   }, 600_000);
   afterAll(async () => {
      await state.fixture?.dispose();
      await state.loader?.dispose().catch(() => {});
      state.restore?.();
      await freshLoadPool();
   });
   return state;
}

describe("a transitive import's serve verdict agrees with the route", () => {
   const state = harness(FILES, () =>
      Object.fromEntries(
         Object.entries(SHAPES).flatMap(([name, s]) => [
            [
               `top: ${name}`,
               {
                  model: "top.malloy",
                  query: `run: v${s.over} ${s.query}`,
                  givens: s.givens,
               },
            ],
            [
               `direct: ${name}`,
               {
                  model: "direct.malloy",
                  query: `run: d${s.over} ${s.query}`,
                  givens: s.givens,
               },
            ],
         ]),
      ),
   );

   it("built every table, and no model leaves one as written for no named reason", () => {
      expect(state.fixture?.buildErrors).toEqual({});
      expect(state.fixture?.built.map((b) => b.name).sort()).toEqual([
         "qc_db",
         "qc_lake",
         "qg_db",
         "qg_lake",
         "qx_db",
         "qx_lake",
      ]);
      expect(state.fixture?.unnamedVerdicts).toEqual([]);
   });

   for (const [name, s] of Object.entries(SHAPES)) {
      it(`${name}: the verdict names the route the transitive import takes`, () => {
         expect(verdictOf(state.fixture, s.stored)).toBe(s.verdict);
      });

      it(`${name}: answered ${s.top === "live" ? "live" : "from its table"} through the transitive import, equal to live`, () => {
         const live = answer(state.live[`top: ${name}`]);
         expect(live.servedBy).toBe("live");
         expect(answer(state.served[`top: ${name}`])).toEqual({
            servedBy: s.top,
            rows: live.rows,
         });
      });

      it(`${name}: served from its table through a direct import, equal to live`, () => {
         const live = answer(state.live[`direct: ${name}`]);
         expect(answer(state.served[`direct: ${name}`])).toEqual({
            servedBy: "materialized",
            rows: live.rows,
         });
      });
   }

   it("a path report names the table a gated source did not read, on both tiers", async () => {
      for (const s of [
         SHAPES["a stored source with its own gate, storage="],
         SHAPES["a stored source with its own gate, database"],
      ]) {
         const { path } = await runWithPath(state.fixture, s);
         expect(path?.servedBy?.kind).toBe("live");
         expect(
            (path?.considered ?? []).map((c) => ({
               outcome: c.outcome as string,
               reason: c.reason as string | undefined,
               code: c.code,
               declineCode: c.declineCode,
            })),
         ).toEqual([
            {
               outcome: "skipped",
               reason: s.skipped?.reason,
               code: s.skipped?.code,
               declineCode: s.skipped?.declineCode,
            },
         ]);
      }
   });
});

/** One `top.malloy` query of `s`, with its path report. */
async function runWithPath(fixture: LoadedFixture | undefined, s: Shape) {
   const { unrecordedAudit } = await import("../../src/service/access_record");
   const { QueryPrivileges } = await import(
      "../../src/service/model_query_request"
   );
   const model = fixture?.pkg.getModel("top.malloy");
   if (!model) throw new Error("not loaded");
   return model.runQuery(
      unrecordedAudit(),
      {
         query: `run: v${s.over} ${s.query}`,
         ...(s.givens ? { givens: s.givens } : {}),
      } as never,
      QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
   );
}

// A query stage over an inline extension whose join the copy cannot keep
// across connections (`regions.csv` stays on the warehouse, `qx_lake` moves
// to the lake): the copy leaves that source out whole, and it answers live
// on its own, while another source over the same stored source is served.
describe("a query stage left out across connections, through a transitive import", () => {
   const LEFT_OUT = {
      "base.malloy": `##! experimental { persistence }
${stored("qx_lake", true)}`,
      "mid.malloy": `##! experimental { persistence }
import "base.malloy"
source: vx_lake is qx_lake extend {
  join_one: r is duckdb.table('regions.csv') on region = r.rid
} -> { group_by: r.label; aggregate: t is n.sum() }
source: vy_lake is qx_lake extend { dimension: twice is n * 2 }
`,
      "top.malloy": `##! experimental { persistence }
import "mid.malloy"
`,
      ...DATA,
   };
   const state = harness(LEFT_OUT, () => ({
      "left out": { model: "top.malloy", query: `run: vx_lake ${BY_LABEL}` },
      sibling: { model: "top.malloy", query: `run: vy_lake ${BY_REGION}` },
   }));

   it("the stored source serves, and no model leaves it for no named reason", () => {
      expect(state.fixture?.buildErrors).toEqual({});
      expect(verdictOf(state.fixture, "qx_lake")).toBe("qx_lake:serves");
      expect(state.fixture?.unnamedVerdicts).toEqual([]);
   });

   it("the source left out answers live, equal to live", () => {
      const live = answer(state.live["left out"]);
      expect(live.servedBy).toBe("live");
      expect(answer(state.served["left out"])).toEqual(live);
   });

   it("another source over the same stored source is served, equal to live", () => {
      expect(answer(state.served.sibling)).toEqual({
         servedBy: "materialized",
         rows: answer(state.live.sibling).rows,
      });
   });
});

// Beside other shapes in one model. A gated database-tier source read
// through a `where:`, in a model whose copy also leaves a join out across
// connections on an unrelated source: the gate is named whatever else the
// copy reports. And extensions of extensions over a stored source with a
// `where:` on a column its query computes (`c7b is c7 extend { … }`, `c7 is
// q extend { where: n > 1 }`, and a third level), on both tiers, and a
// source the entry model declares over them: served through the transitive
// import, as through a direct one. Over a gated stored source, the same
// chain answers live through the transitive import (the gate cannot be
// grafted there), and the verdict says `inherited_gate`.
describe("a transitive import's verdicts beside other shapes in the model", () => {
   const TIERS = ["lake", "db"] as const;
   const MIXED_OVER = (p: string) =>
      `
source: ${p}c10_db is qg_db extend { where: n > 1 }
source: ${p}j_lake is qc_lake extend {
  join_one: r is duckdb.table('regions.csv') on region = r.rid
}
` +
      TIERS.map(
         (t) => `
source: ${p}c7_${t} is qc_${t} extend { where: n > 1 }
source: ${p}c7b_${t} is ${p}c7_${t} extend { where: n < 100 }
source: ${p}c7c_${t} is ${p}c7b_${t} extend { dimension: twice is n * 2 }
source: ${p}g7_${t} is qg_${t} extend { where: n > 1 }
source: ${p}g7b_${t} is ${p}g7_${t} extend { where: n < 100 }
`,
      ).join("");
   const MIXED = {
      "base.malloy": `##! experimental { persistence givens }
given: REGION :: string
${stored("qg_db", false, true)}${stored("qg_lake", true, true)}${stored("qc_lake", true)}${stored("qc_db", false)}`,
      "mid.malloy": `##! experimental { persistence givens }
import "base.malloy"
${MIXED_OVER("v")}`,
      "top.malloy": `##! experimental { persistence givens }
import "mid.malloy"
given: REGION :: string
${TIERS.map((t) => `source: tc7b_${t} is vc7b_${t} extend { where: n > 0 }\n`).join("")}`,
      "direct.malloy": `##! experimental { persistence givens }
import "base.malloy"
${MIXED_OVER("d")}`,
      ...DATA,
   };
   const A = { REGION: "a" };
   const state = harness(MIXED, () => ({
      "top gated": {
         model: "top.malloy",
         query: `run: vc10_db ${BY_REGION}`,
         givens: A,
      },
      "direct gated": {
         model: "direct.malloy",
         query: `run: dc10_db ${BY_REGION}`,
         givens: A,
      },
      ...Object.fromEntries(
         TIERS.flatMap((t) => [
            [
               `top two-level ${t}`,
               { model: "top.malloy", query: `run: vc7b_${t} ${BY_REGION}` },
            ],
            [
               `direct two-level ${t}`,
               { model: "direct.malloy", query: `run: dc7b_${t} ${BY_REGION}` },
            ],
            [
               `top three-level ${t}`,
               { model: "top.malloy", query: `run: vc7c_${t} ${BY_REGION}` },
            ],
            [
               `direct three-level ${t}`,
               { model: "direct.malloy", query: `run: dc7c_${t} ${BY_REGION}` },
            ],
            [
               `top's own ${t}`,
               { model: "top.malloy", query: `run: tc7b_${t} ${BY_REGION}` },
            ],
            [
               `top gated two-level ${t}`,
               {
                  model: "top.malloy",
                  query: `run: vg7b_${t} ${BY_REGION}`,
                  givens: A,
               },
            ],
            [
               `direct gated two-level ${t}`,
               {
                  model: "direct.malloy",
                  query: `run: dg7b_${t} ${BY_REGION}`,
                  givens: A,
               },
            ],
         ]),
      ),
   }));

   const fromTable = (name: string) => {
      const live = answer(state.live[name]);
      expect(live.servedBy).toBe("live");
      expect(answer(state.served[name])).toEqual({
         servedBy: "materialized",
         rows: live.rows,
      });
   };
   const asLive = (name: string) => {
      const live = answer(state.live[name]);
      expect(live.servedBy).toBe("live");
      expect(answer(state.served[name])).toEqual(live);
   };

   it("a gated source names inherited_gate beside the copy's other reasons", () => {
      expect(state.fixture?.buildErrors).toEqual({});
      expect(state.fixture?.unnamedVerdicts).toEqual([]);
      expect(verdictOf(state.fixture, "qg_db")).toBe(
         "qg_db:serves top.malloy=cross_connection_join,inherited_gate",
      );
      expect(verdictOf(state.fixture, "qg_lake")).toBe(
         "qg_lake:serves top.malloy=cross_connection_join,inherited_gate",
      );
   });

   it("the gated source answers live through the transitive import, and from its table through a direct one", () => {
      asLive("top gated");
      fromTable("direct gated");
   });

   for (const t of TIERS) {
      it(`${t}: an extension of an extension is served through the transitive import, as through a direct one`, () => {
         fromTable(`top two-level ${t}`);
         fromTable(`direct two-level ${t}`);
      });

      it(`${t}: a third level is served through the transitive import, as through a direct one`, () => {
         fromTable(`top three-level ${t}`);
         fromTable(`direct three-level ${t}`);
      });

      it(`${t}: a source the entry model declares over them is served`, () => {
         fromTable(`top's own ${t}`);
      });

      it(`${t}: over a gated stored source, the chain answers live through the transitive import, and from its table through a direct one`, () => {
         asLive(`top gated two-level ${t}`);
         fromTable(`direct gated two-level ${t}`);
      });
   }

   it("the stored sources the chains read serve, with no model left out", () => {
      expect(verdictOf(state.fixture, "qc_lake")).toBe("qc_lake:serves");
      expect(verdictOf(state.fixture, "qc_db")).toBe("qc_db:serves");
   });
});
