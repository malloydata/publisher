// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored query-shaped source that a model reaches only through an import
 * of an import, served from its table.
 *
 * Malloy imports are not transitive: `top.malloy` imports `mid.malloy`, which
 * imports `base.malloy`, the file that declares the stored source, so `top`
 * names only what `mid` declares over it. A query-shaped `#@ persist` source
 * in that position (`q is t -> { group_by: … }`) was never re-rooted in
 * `top`'s served copy: `top`'s compile holds it only as the unnamed base of
 * `mid`'s extension, and its re-root makes it table-backed, which Malloy
 * records no edge for, so the served compile no longer reached it from what
 * `top` names. The copy took that for a source nothing in the model reads and
 * left it as written, with no warning, so every query on it answered live
 * (the serve verdict's `not_rerooted`, "for no named reason").
 *
 * Through a real package (plan, build, bind, the served copy's compile, the
 * router), on DuckDB with a DuckDB `lake` destination: `#@ persist` and
 * `#(materialize)`, `storage=` and the database tier, through a direct import
 * and a transitive one, under gated entry points, and through a query stage
 * (`s is q -> { … }`), all served, equal to live. A join one source over the
 * stored source cannot keep across connections is left out of that source
 * alone: the others over it are served. A namesake the entry model declares
 * itself, a source with its own gate reached transitively, a failed
 * `#(authorize)`, the left-out join, a column whose collation changed after
 * the build and a stale table still answer as live does.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { contractFor } from "../../src/test_helpers/contract_fixture";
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

// Every stored shape, in the file only `mid.malloy` and `direct.malloy`
// import.
const BASE = `##! experimental { persistence givens }
given: REGION :: string
#@ persist name="q_lake" storage="${LAKE}"
source: q_lake is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#@ persist name="q_db"
source: q_db is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#(materialize) name="m_q_lake" storage="${LAKE}"
source: m_q_lake is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#(materialize) name="m_q_db"
source: m_q_db is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#@ persist name="qf_db"
source: qf_db is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
} extend { where: n > 1 }
#(access_filter) region = $REGION
#@ persist name="qg_lake" storage="${LAKE}"
source: qg_lake is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#(access_filter) region = $REGION
#@ persist name="qg_db"
source: qg_db is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#@ persist name="qq_lake" storage="${LAKE}"
source: qq_lake is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#@ persist name="qq_db"
source: qq_db is duckdb.table('deals.csv') -> {
  group_by: region
  aggregate: n is count()
}
#(materialize) name="m_t_db"
source: m_t_db is duckdb.table('deals.csv') extend {
  dimension: big is amt > 15
}
`;

const MID = `##! experimental { persistence }
import "base.malloy"
source: v_q_lake is q_lake extend { dimension: twice is n * 2 }
source: v_q_db is q_db extend { dimension: twice is n * 2 }
source: v_m_q_lake is m_q_lake extend { dimension: twice is n * 2 }
source: v_m_q_db is m_q_db extend { dimension: twice is n * 2 }
source: v_m_t_db is m_t_db extend { dimension: x is 1 }
source: v_qf_db is qf_db extend { dimension: twice is n * 2 }
source: v_qg_lake is qg_lake extend { dimension: twice is n * 2 }
source: v_qg_db is qg_db extend { dimension: twice is n * 2 }
// A join the copy cannot keep across connections (\`regions.csv\` stays on
// the warehouse, \`q_lake\` moves to the lake): left out of this source alone.
source: x_q_lake is q_lake extend {
  join_one: r is duckdb.table('regions.csv') on region = r.rid
}
// The only sources over \`qq_*\` are query stages.
source: s_qq_lake is qq_lake -> { group_by: region; aggregate: t is n.sum() }
source: s_qq_db is qq_db -> { group_by: region; aggregate: t is n.sum() } extend {
  dimension: z is 1
}
`;

// Imports `mid.malloy` only: every stored source is an import of an import.
// It declares a namesake of `q_db` of its own (no import brings base's into
// this file), and gated entry points over a `storage=` table.
const TOP = `##! experimental { persistence givens }
import "mid.malloy"
given: REGION :: string
given: ROLE :: string
source: w_q_lake is v_q_lake extend { dimension: thrice is n * 3 }
source: q_db is duckdb.table('deals.csv') -> {
  group_by: deal_id
  aggregate: n is count()
}
#(access_filter) region = $REGION
source: g_q_lake is v_q_lake extend { dimension: y is 1 }
#(authorize) $ROLE = 'admin'
source: a_q_lake is v_q_lake extend {}
`;

// The control: extensions in a file that imports the declaring file.
const DIRECT = `##! experimental { persistence givens }
import "base.malloy"
source: d_q_lake is q_lake extend { dimension: twice is n * 2 }
source: d_q_db is q_db extend { dimension: twice is n * 2 }
source: d_qf_db is qf_db extend { dimension: twice is n * 2 }
source: d_qg_lake is qg_lake extend { dimension: twice is n * 2 }
source: d_qg_db is qg_db extend { dimension: twice is n * 2 }
#(access_filter) region = $REGION
source: g_d_q_lake is d_q_lake extend { dimension: y is 1 }
`;

const BY_REGION =
   "-> { group_by: region; aggregate: total is n.sum(); order_by: region }";

interface Case {
   model: string;
   query: string;
   givens?: Record<string, string>;
}

function inTop(query: string, givens?: Record<string, string>): Case {
   return { model: "top.malloy", query, ...(givens ? { givens } : {}) };
}

function inDirect(query: string, givens?: Record<string, string>): Case {
   return { model: "direct.malloy", query, ...(givens ? { givens } : {}) };
}

/** Served from a table, equal to live. */
const SERVED: Record<string, Case> = {
   "transitive, #@ persist, storage=": inTop(`run: v_q_lake ${BY_REGION}`),
   "transitive, #@ persist, database": inTop(`run: v_q_db ${BY_REGION}`),
   "transitive, #@ persist with its own where:, database": inTop(
      `run: v_qf_db ${BY_REGION}`,
   ),
   "transitive, #(materialize), storage=": inTop(
      `run: v_m_q_lake ${BY_REGION}`,
   ),
   "transitive, #(materialize), database": inTop(`run: v_m_q_db ${BY_REGION}`),
   "transitive, table-backed #(materialize), database": inTop(
      "run: v_m_t_db -> { group_by: big; aggregate: c is count(); order_by: big }",
   ),
   "transitive, a sibling whose join is left out across connections, its own fields":
      inTop(`run: x_q_lake ${BY_REGION}`),
   "transitive, a query stage over a storage= table": inTop(
      "run: s_qq_lake -> { group_by: region; aggregate: x is t.sum(); order_by: region }",
   ),
   "transitive, a query stage over a database table, extended": inTop(
      "run: s_qq_db -> { group_by: region, z; aggregate: x is t.sum(); order_by: region }",
   ),
   "transitive, extended again in the entry model": inTop(
      "run: w_q_lake -> { group_by: region, thrice; aggregate: c is count(); order_by: region }",
   ),
   "transitive, under an #(access_filter) entry point": inTop(
      `run: g_q_lake ${BY_REGION}`,
      { REGION: "a" },
   ),
   "transitive, under an #(authorize) entry point it passes": inTop(
      `run: a_q_lake ${BY_REGION}`,
      { ROLE: "admin" },
   ),
   "one import, #@ persist, storage=": {
      model: "mid.malloy",
      query: `run: v_q_lake ${BY_REGION}`,
   },
   "direct, #@ persist, storage=": inDirect(`run: d_q_lake ${BY_REGION}`),
   "direct, #@ persist, database": inDirect(`run: d_q_db ${BY_REGION}`),
   "direct, #@ persist with its own where:, database": inDirect(
      `run: d_qf_db ${BY_REGION}`,
   ),
   "direct, under an #(access_filter) entry point": inDirect(
      `run: g_d_q_lake ${BY_REGION}`,
      { REGION: "a" },
   ),
   "direct, a source with its own gate, storage=": inDirect(
      `run: d_qg_lake ${BY_REGION}`,
      { REGION: "a" },
   ),
   "direct, a source with its own gate, database": inDirect(
      `run: d_qg_db ${BY_REGION}`,
      { REGION: "a" },
   ),
};

const NAMESAKE = "a namesake the entry model declares itself";
const REFUSED = "transitive, under an #(authorize) entry point it fails";

/** Answered as live answers, and not from a table. */
const DECLINED: Record<string, Case> = {
   // Three deals, one per row: base's `q_db` would give two regions.
   [NAMESAKE]: inTop(
      "run: q_db -> { aggregate: rows is count(), total is n.sum() }",
   ),
   // Fail-closed: the gate's proof does not reach the stored source through
   // a file the entry model does not import (a direct import serves it).
   "transitive, a source with its own gate, storage=": inTop(
      `run: v_qg_lake ${BY_REGION}`,
      { REGION: "a" },
   ),
   "transitive, a source with its own gate, database": inTop(
      `run: v_qg_db ${BY_REGION}`,
      { REGION: "a" },
   ),
   [REFUSED]: inTop(`run: a_q_lake ${BY_REGION}`, { ROLE: "viewer" }),
   // The join the copy left out: declined for this query only, while the
   // other sources over `q_lake` (above) are served.
   "transitive, a join left out across connections": inTop(
      "run: x_q_lake -> { group_by: r.label; aggregate: total is n.sum(); order_by: label }",
   ),
};

// A scope a case-insensitive collation would widen: no stored region is `A`.
const SCOPED = inTop(
   "run: v_q_db -> { where: region = 'A'; aggregate: c is count() }",
);
const STALE = "transitive, #@ persist, database";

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

/** The build plan's entry for the stored source named `name`. */
function planned(fixture: LoadedFixture | undefined, name: string) {
   const entry = Object.values(fixture?.pkg.getBuildPlan()?.sources ?? {}).find(
      (e) => e.name === name,
   );
   if (!entry) throw new Error(`${name} is not planned`);
   return entry;
}

describe("a stored query-shaped source reached through an import of an import", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   let fixture: LoadedFixture | undefined;
   const live: Record<string, Outcome> = {};
   const served: Record<string, Outcome> = {};
   const ALL: Record<string, Case> = { ...SERVED, ...DECLINED, scoped: SCOPED };

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({
         "base.malloy": BASE,
         "mid.malloy": MID,
         "top.malloy": TOP,
         "direct.malloy": DIRECT,
         ...DATA,
      });
      for (const [name, q] of Object.entries(ALL)) {
         live[name] = await loader.run(q.model, q.query, q.givens);
      }
      fixture = await loader.bind();
      for (const [name, q] of Object.entries(ALL)) {
         served[name] = await fixture.run(q.model, q.query, q.givens);
      }
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("built every table, and no model leaves one as written for no named reason", () => {
      expect(fixture?.buildErrors).toEqual({});
      expect(fixture?.built.map((b) => b.name).sort()).toEqual([
         "m_q_db",
         "m_q_lake",
         "m_t_db",
         "q_db",
         "q_lake",
         "qf_db",
         "qg_db",
         "qg_lake",
         "qq_db",
         "qq_lake",
      ]);
      expect(fixture?.unnamedVerdicts).toEqual([]);
   });

   for (const name of Object.keys(SERVED)) {
      it(`${name}: is served from its table, equal to live`, () => {
         expect(answer(live[name]).servedBy).toBe("live");
         expect(answer(served[name])).toEqual({
            servedBy: "materialized",
            rows: answer(live[name]).rows,
         });
      });
   }

   for (const name of Object.keys(DECLINED)) {
      it(`${name}: answers as live does, not from a table`, () => {
         const asLive = answer(live[name]);
         expect(["live", "error"]).toContain(asLive.servedBy);
         expect(answer(served[name])).toEqual(asLive);
      });
   }

   it("reads the namesake's own rows, and refuses the failed #(authorize) both ways", () => {
      expect(answer(live[NAMESAKE]).rows).toBe('[{"rows":3,"total":3}]');
      expect(answer(live[REFUSED])).toEqual({
         servedBy: "error",
         rows: 'Access denied for source "a_q_lake".',
      });
   });

   it("a scope over a column whose collation changed after the build answers live", async () => {
      expect(answer(served.scoped)).toEqual({
         servedBy: "materialized",
         rows: answer(live.scoped).rows,
      });
      const pkg = fixture?.pkg;
      if (!pkg || !loader) throw new Error("not loaded");
      const table = fixture?.tables[planned(fixture, "q_db").sourceEntityId];
      expect(table).toBeDefined();
      const origin = (await pkg.getMalloyConnection(
         loader.origin,
      )) as DuckDBConnection;
      await origin.runSQL(
         `ALTER TABLE ${table} ALTER "region" SET DATA TYPE VARCHAR COLLATE NOCASE`,
      );
      await fixture?.rebind();
      const after = await fixture?.run(SCOPED.model, SCOPED.query);
      expect(answer(after)).toEqual({
         servedBy: "live",
         rows: answer(live.scoped).rows,
      });
   });

   it("a stale table answers live", async () => {
      const pkg = fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const entry = planned(fixture, "q_db");
      pkg.materialization().bind({
         database: {
            [entry.sourceEntityId]: {
               tableName: fixture?.tables[entry.sourceEntityId],
               connectionName: "duckdb",
               contract: contractFor(),
               dataAsOf: "2020-01-01T00:00:00Z",
               freshnessWindowSeconds: 60,
               freshnessFallback: "live",
            },
         } as never,
      });
      await pkg.getModel("top.malloy")?.prepareServedCopy();
      const after = await fixture?.run(
         SERVED[STALE].model,
         SERVED[STALE].query,
      );
      expect(answer(after)).toEqual({
         servedBy: "live",
         rows: answer(live[STALE]).rows,
      });
   });
});
