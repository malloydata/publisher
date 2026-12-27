// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored query-shaped source reached through an import of an import: its
 * serve verdict and each query's path report agree with the route the
 * router takes.
 *
 * `top.malloy` imports `mid.malloy`, which imports `base.malloy`, the file
 * that declares the stored sources; `direct.malloy` imports `base.malloy`
 * itself (the control). Three shapes:
 *
 * 1. a stored source with its own `#(access_filter)`: answered live through
 *    the transitive import (the gate's declaring source is replaced in
 *    `top`'s copy, so it cannot be grafted there), named `inherited_gate` in
 *    `top`, with the table it did not read on the path report;
 * 2. a source over it with a `where:` on a column its query computes
 *    (`where: n > 1` over a count): served, as through a direct import;
 * 3. a query stage over an inline extension of it
 *    (`s is q extend { join_one: r … } -> { group_by: r.label … }`): served,
 *    as through a direct import, never left out of `top`'s copy as nothing
 *    it reads (`not_rerooted`).
 *
 * Every answer equals live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";

const DATA = {
   "deals.csv": "deal_id,region,amt\n1,a,10\n2,b,20\n3,a,30\n",
   "regions.csv": "rid,label\na,Alpha\nb,Beta\n",
};

const stored = (name: string, gated = false) =>
   `${gated ? "#(access_filter) region = $REGION\n" : ""}#(materialize) name="${name}"
source: ${name} is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
`;

const BASE = `##! experimental { persistence givens }
given: REGION :: string
${stored("qg_db", true)}${stored("qc_db")}${stored("qx_db")}`;

// The sources over each stored shape, as `mid.malloy` and `direct.malloy`
// declare them: `p` prefixes each name.
const OVER = (p: string) => `
source: ${p}g_db is qg_db extend { dimension: twice is n * 2 }
source: ${p}c_db is qc_db extend { where: n > 1 }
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
   "a stored source with its own gate, database": {
      stored: "qg_db",
      over: "g_db",
      query: BY_REGION,
      givens: { REGION: "a" },
      verdict: "qg_db:serves top.malloy=inherited_gate",
      top: "live",
      skipped: GATE_SKIP,
   },
   "a where: on a computed column, database": {
      stored: "qc_db",
      over: "c_db",
      query: BY_REGION,
      verdict: "qc_db:serves",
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
         "qg_db",
         "qx_db",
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

   it("a path report names the table a gated source did not read", async () => {
      for (const s of [SHAPES["a stored source with its own gate, database"]]) {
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
   const { unrecordedAudit } = await import(
      "../../src/service/governance/access_record"
   );
   const { QueryPrivileges } = await import(
      "../../src/service/query/model_query_request"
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

// Beside other shapes in one model. A gated stored source read through a
// `where:` names `inherited_gate`. And extensions of extensions over a stored
// source with a `where:` on a column its query computes (`c7b is c7 extend
// { … }`, `c7 is q extend { where: n > 1 }`, and a third level), and a
// source the entry model declares over them: served through the transitive
// import, as through a direct one. Over a gated stored source, the same
// chain answers live through the transitive import (the gate cannot be
// grafted there), and the verdict says `inherited_gate`.
describe("a transitive import's verdicts beside other shapes in the model", () => {
   const MIXED_OVER = (p: string) => `
source: ${p}c10_db is qg_db extend { where: n > 1 }
source: ${p}c7_db is qc_db extend { where: n > 1 }
source: ${p}c7b_db is ${p}c7_db extend { where: n < 100 }
source: ${p}c7c_db is ${p}c7b_db extend { dimension: twice is n * 2 }
source: ${p}g7_db is qg_db extend { where: n > 1 }
source: ${p}g7b_db is ${p}g7_db extend { where: n < 100 }
`;
   const MIXED = {
      "base.malloy": `##! experimental { persistence givens }
given: REGION :: string
${stored("qg_db", true)}${stored("qc_db")}`,
      "mid.malloy": `##! experimental { persistence givens }
import "base.malloy"
${MIXED_OVER("v")}`,
      "top.malloy": `##! experimental { persistence givens }
import "mid.malloy"
given: REGION :: string
source: tc7b_db is vc7b_db extend { where: n > 0 }
`,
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
      "top two-level": {
         model: "top.malloy",
         query: `run: vc7b_db ${BY_REGION}`,
      },
      "direct two-level": {
         model: "direct.malloy",
         query: `run: dc7b_db ${BY_REGION}`,
      },
      "top three-level": {
         model: "top.malloy",
         query: `run: vc7c_db ${BY_REGION}`,
      },
      "direct three-level": {
         model: "direct.malloy",
         query: `run: dc7c_db ${BY_REGION}`,
      },
      "top's own": { model: "top.malloy", query: `run: tc7b_db ${BY_REGION}` },
      "top gated two-level": {
         model: "top.malloy",
         query: `run: vg7b_db ${BY_REGION}`,
         givens: A,
      },
      "direct gated two-level": {
         model: "direct.malloy",
         query: `run: dg7b_db ${BY_REGION}`,
         givens: A,
      },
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

   it("a gated source names inherited_gate", () => {
      expect(state.fixture?.buildErrors).toEqual({});
      expect(state.fixture?.unnamedVerdicts).toEqual([]);
      expect(verdictOf(state.fixture, "qg_db")).toBe(
         "qg_db:serves top.malloy=inherited_gate",
      );
   });

   it("the gated source answers live through the transitive import, and from its table through a direct one", () => {
      asLive("top gated");
      fromTable("direct gated");
   });

   it("an extension of an extension is served through the transitive import, as through a direct one", () => {
      fromTable("top two-level");
      fromTable("direct two-level");
   });

   it("a third level is served through the transitive import, as through a direct one", () => {
      fromTable("top three-level");
      fromTable("direct three-level");
   });

   it("a source the entry model declares over them is served", () => {
      fromTable("top's own");
   });

   it("over a gated stored source, the chain answers live through the transitive import, and from its table through a direct one", () => {
      asLive("top gated two-level");
      fromTable("direct gated two-level");
   });

   it("the stored source the chains read serves, with no model left out", () => {
      expect(verdictOf(state.fixture, "qc_db")).toBe("qc_db:serves");
   });
});
