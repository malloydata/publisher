// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A built table the served copy does not read is not served, and the serve
 * verdict says so in `notServedIn`, each model with every reason its
 * `served-copy-not-served` warnings give: the gtm-funnel report, where every
 * table built READY and the build reported success while every query
 * answered live, and the only signal was a package warning and each query's
 * path report.
 *
 * Through a real package (plan, build, bind, the served copy's compile, the
 * router), on DuckDB:
 * - a source a `.sql()` source embeds whole (`%{ x }`, `sql_embed_bare`):
 *   only that source is not served;
 * - a source two models hold, one of whose copies leaves it as written:
 *   `serves`, with that model in `notServedIn`;
 * - a package that serves every table, and a stale table;
 * - verdicts and warnings read the moment a bind's commit returns.
 *
 * Every verdict agrees with the `served-copy-not-served` warnings (one
 * compile of record) and with where each query is answered from; a served
 * answer equals live's, compared as text.
 */

import { contractFor } from "../../src/test_helpers/contract_fixture";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { installSettings } from "../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../src/test_helpers/conformance/package_runner";
import type { components } from "../../src/api";
import { setEventLoopYieldBudgetMsForTesting } from "../../src/service/event_loop_yield";
import { scopeFactsOf } from "../../src/service/materialization/serve/scope_facts";

type ServeVerdict = components["schemas"]["ServeVerdict"];
type PackageWarning = components["schemas"]["PackageWarning"];

const DATA = {
   "accounts.csv":
      "id,account_name,region\n1,acme,east\n2,globex,west\n3,initech,east\n",
   "deals.csv":
      "deal_id,account_id,amount\n10,1,100.0\n11,1,5.0\n12,2,300.0\n13,3,50.0\n14,9,75.0\n",
   "carriers.csv": "code,region\nAA,east\nUA,west\nDL,east\n",
};

// `deals_sql` embeds `d_stored` whole, so the served copy leaves `d_stored`
// as written; `crm_current` and `carriers_copy` serve.
const LEAVE_OUT = `##! experimental { persistence }
#(materialize) name="crm_current"
source: crm_current is duckdb.table('accounts.csv') -> { select: * } extend {
  primary_key: id
}

#(materialize) name="d_stored"
source: d_stored is duckdb.table('deals.csv') -> { select: * } extend {
  primary_key: deal_id
  measure: deal_total is amount.sum()
}

source: deals_sql is duckdb.sql("""select * from %{ d_stored }""")

#(materialize) name="carriers_copy"
source: carriers_copy is duckdb.table('carriers.csv') -> { select: * } extend {
  measure: carrier_count is count()
}
`;

const SERVED = `##! experimental { persistence }
#(materialize) name="acc_db"
source: acc_db is duckdb.table('accounts.csv') -> { select: * } extend {
  measure: n is count()
}

#(materialize) name="acc_grouped"
source: acc_grouped is duckdb.table('accounts.csv') -> {
  group_by: region
  aggregate: c is count()
}
`;

// One source, two models: `a.malloy` declares and serves it; `b.malloy`
// imports it and embeds it whole in a `.sql()` source, so its own copy
// leaves it as written.
const DECLARING = `##! experimental { persistence }
#(materialize) name="x_db"
source: x_db is duckdb.table('accounts.csv') -> { select: * } extend {
  measure: n is count()
}
`;
const IMPORTING_EMBEDS_WHOLE = `##! experimental { persistence }
import "a.malloy"
source: x_sql is duckdb.sql("""select * from %{ x_db }""")
`;

type Query = { model: string; query: string };

/** A package loaded, built and bound, with what was answered before the bind. */
function scenario(
   files: Record<string, string>,
   queries: Record<string, Query>,
) {
   const state: {
      fixture?: LoadedFixture;
      live: Record<string, Outcome>;
      served: Record<string, Outcome>;
   } = { live: {}, served: {} };
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ ...files, ...DATA });
      for (const [name, q] of Object.entries(queries)) {
         state.live[name] = await loader.run(q.model, q.query);
      }
      state.fixture = await loader.bind({ includeRollups: true });
      for (const [name, q] of Object.entries(queries)) {
         state.served[name] = await state.fixture.run(q.model, q.query);
      }
   }, 600_000);
   afterAll(async () => {
      await state.fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });
   return state;
}

function inM(query: string): Query {
   return { model: "m.malloy", query };
}

function verdictsOf(fixture: LoadedFixture | undefined): ServeVerdict[] {
   return fixture?.pkg.materialization().serveVerdicts() ?? [];
}

function verdict(
   fixture: LoadedFixture | undefined,
   name: string,
): ServeVerdict {
   const found = verdictsOf(fixture).filter((v) => v.sourceName === name);
   expect(found).toHaveLength(1);
   return found[0];
}

function servedCopyWarnings(
   fixture: LoadedFixture | undefined,
): PackageWarning[] {
   return (fixture?.pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === "served-copy-not-served",
   );
}

/** Where an answer came from, and its rows as text. */
function answer(o: Outcome | undefined): { servedBy: string; rows: string } {
   if (!o) return { servedBy: "missing", rows: "" };
   if ("error" in o) return { servedBy: "error", rows: o.error };
   return {
      servedBy: o.answer.servedBy,
      // Every value as text: a count arrives as a BigInt.
      rows: JSON.stringify(o.answer.rows, (_k, v: unknown) =>
         typeof v === "bigint" ? v.toString() : v,
      ),
   };
}

/**
 * The verdicts, the warnings and the answers agree:
 * - each source queried in its declaring model answers live exactly when
 *   its verdict is `live`;
 * - each reason `notServedIn` lists for a model (but `not_rerooted`) is a
 *   warning on that model naming the source or the model's whole copy;
 * - each source a warning leaves unserved (its query answered live) lists
 *   that model with that reason.
 */
function expectAgreement(
   s: {
      fixture?: LoadedFixture;
      served: Record<string, Outcome>;
   },
   queries: Record<string, Query>,
) {
   const warnings = servedCopyWarnings(s.fixture);
   const verdicts = verdictsOf(s.fixture);
   for (const [name, q] of Object.entries(queries)) {
      const v = verdicts.find((x) => x.sourceName === name);
      if (!v || v.modelPath !== q.model) continue;
      expect([name, answer(s.served[name]).servedBy === "live"]).toEqual([
         name,
         v.verdict === "live",
      ]);
   }
   for (const v of verdicts) {
      for (const { model, reasons } of v.notServedIn ?? []) {
         expect(reasons.length).toBeGreaterThan(0);
         for (const reason of reasons) {
            if (reason === "not_rerooted" || reason === "through_base")
               continue;
            expect([
               v.sourceName,
               model,
               reason,
               warnings.some(
                  (w) =>
                     w.model === model &&
                     w.reason === reason &&
                     (w.subject === undefined || w.subject === v.sourceName),
               ),
            ]).toEqual([v.sourceName, model, reason, true]);
         }
      }
   }
   for (const [name, q] of Object.entries(queries)) {
      if (answer(s.served[name]).servedBy !== "live") continue;
      const v = verdicts.find((x) => x.sourceName === name);
      if (!v || v.verdict !== "live" || v.reason !== "served_copy") continue;
      for (const w of warnings) {
         if (w.model !== q.model) continue;
         if (w.subject !== undefined && w.subject !== name) continue;
         expect(
            v.notServedIn?.find((n) => n.model === q.model)?.reasons,
         ).toContain(w.reason);
      }
   }
}

const LEAVE_OUT_QUERIES = {
   d_stored: inM(
      "run: d_stored -> { group_by: account_id; aggregate: deal_total; order_by: account_id }",
   ),
   carriers_copy: inM(
      "run: carriers_copy -> { group_by: region; aggregate: carrier_count; order_by: region }",
   ),
   crm_current: inM(
      "run: crm_current -> { group_by: region; aggregate: n is count(); order_by: region }",
   ),
};

describe("a source a .sql() source embeds whole", () => {
   const s = scenario({ "m.malloy": LEAVE_OUT }, LEAVE_OUT_QUERIES);

   it("built every table", () => {
      expect(s.fixture?.buildErrors).toEqual({});
   });

   it("marks only the source embedded whole not served, with every reason", () => {
      const reasons = servedCopyWarnings(s.fixture)
         .filter((w) => w.subject === "d_stored")
         .map((w) => w.reason);
      expect(reasons).toContain("sql_embed_bare");
      const left = verdict(s.fixture, "d_stored");
      expect(left).toMatchObject({
         verdict: "live",
         reason: "served_copy",
         tier: "database",
      });
      expect(left.notServedIn).toHaveLength(1);
      expect(left.notServedIn?.[0].model).toBe("m.malloy");
      expect(left.notServedIn?.[0].reasons[0]).toBe("sql_embed_bare");
      expect([...(left.notServedIn?.[0].reasons ?? [])].sort()).toEqual(
         [...new Set(reasons.map(String))].sort(),
      );
      for (const name of ["crm_current", "carriers_copy"]) {
         const v = verdict(s.fixture, name);
         expect(v.verdict).toBe("serves");
         expect(v.notServedIn).toBeUndefined();
      }
   });

   it("agrees with the warnings and the answers", () => {
      expectAgreement(s, LEAVE_OUT_QUERIES);
   });

   it("serves equal to live", () => {
      for (const name of ["carriers_copy", "crm_current"] as const) {
         expect(answer(s.served[name]).servedBy).toBe("materialized");
      }
      for (const name of Object.keys(LEAVE_OUT_QUERIES)) {
         expect(answer(s.served[name]).rows).toBe(answer(s.live[name]).rows);
      }
   });
});

const TWO_MODEL_QUERIES = {
   via_a: { model: "a.malloy", query: "run: x_db -> { aggregate: n }" },
   via_b: { model: "b.malloy", query: "run: x_db -> { aggregate: n }" },
};

describe("a source two models hold, one of whose copies leaves it as written", () => {
   const s = scenario(
      { "a.malloy": DECLARING, "b.malloy": IMPORTING_EMBEDS_WHOLE },
      TWO_MODEL_QUERIES,
   );

   it("serves, naming the model that answers it live", () => {
      expect(verdict(s.fixture, "x_db")).toMatchObject({
         verdict: "serves",
         notServedIn: [{ model: "b.malloy", reasons: ["sql_embed_bare"] }],
      });
   });

   it("is answered from its table in one model and live in the other, equal to live", () => {
      expect(answer(s.served.via_a).servedBy).toBe("materialized");
      expect(answer(s.served.via_b).servedBy).toBe("live");
      for (const name of Object.keys(TWO_MODEL_QUERIES)) {
         expect(answer(s.served[name]).rows).toBe(answer(s.live[name]).rows);
      }
   });
});

// `raw` opts out of persist and feeds the stored `acc_stored`. The served
// copy re-roots `acc_stored` on its table, so a query on it no longer reaches
// `raw` and is answered from the table.
const OPTED_OUT_INPUT = `##! experimental { persistence }
#@ -persist
source: raw is duckdb.table('accounts.csv') extend {
  measure: n is count()
}

#(materialize) name="acc_stored"
source: acc_stored is raw -> { select: * } extend {
  measure: c is count()
}
`;

const OPTED_OUT_INPUT_QUERIES = {
   acc_stored: inM(
      "run: acc_stored -> { group_by: region; aggregate: c; order_by: region }",
   ),
};

describe("a stored source whose opted-out input its re-root replaces", () => {
   const s = scenario({ "m.malloy": OPTED_OUT_INPUT }, OPTED_OUT_INPUT_QUERIES);

   it("is answered from its table, equal to live", () => {
      expect(answer(s.served.acc_stored).servedBy).toBe("materialized");
      expect(answer(s.served.acc_stored).rows).toBe(
         answer(s.live.acc_stored).rows,
      );
   });

   it("serves: the opted-out input is not on its served chain", () => {
      expect(verdict(s.fixture, "acc_stored")).toMatchObject({
         verdict: "serves",
      });
      expect(verdict(s.fixture, "acc_stored").notServedIn ?? []).toEqual([]);
   });

   it("agrees with the warnings and the answers", () => {
      expectAgreement(s, OPTED_OUT_INPUT_QUERIES);
   });
});

const SERVED_QUERIES = {
   acc_db: inM(
      "run: acc_db -> { group_by: region; aggregate: n; order_by: region }",
   ),
   acc_grouped: inM(
      "run: acc_grouped -> { group_by: region; aggregate: t is c.sum(); order_by: region }",
   ),
};

describe("a package that serves every table, then one gone stale", () => {
   const s = scenario({ "m.malloy": SERVED }, SERVED_QUERIES);

   it("marks every table served, with no models listed", () => {
      expect(servedCopyWarnings(s.fixture)).toEqual([]);
      for (const name of ["acc_db", "acc_grouped"]) {
         const v = verdict(s.fixture, name);
         expect(v.verdict).toBe("serves");
         expect(v.notServedIn).toBeUndefined();
         expect(answer(s.served[name]).servedBy).toBe("materialized");
         expect(answer(s.served[name]).rows).toBe(answer(s.live[name]).rows);
      }
   });

   it("says stale for a table past its window, with no models listed", async () => {
      const pkg = s.fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const entry = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (e) => e.name === "acc_db",
      );
      if (!entry) throw new Error("acc_db is not planned");
      const tableName = s.fixture?.tables[entry.sourceEntityId];
      await pkg.materialization().bindCompiled({
         database: {
            [entry.sourceEntityId]: {
               tableName,
               connectionName: "duckdb",
               contract: contractFor(),
               dataAsOf: "2020-01-01T00:00:00Z",
               freshnessWindowSeconds: 60,
               freshnessFallback: "live",
            },
         } as never,
      });
      await pkg.getModel("m.malloy")?.prepareServedCopy();
      const v = verdict(s.fixture, "acc_db");
      expect(v).toMatchObject({ verdict: "live", reason: "stale" });
      expect(v.notServedIn).toBeUndefined();
      const stale = await s.fixture?.run(
         "m.malloy",
         SERVED_QUERIES.acc_db.query,
      );
      expect(answer(stale).servedBy).toBe("live");
      expect(answer(stale).rows).toBe(answer(s.live.acc_db).rows);
   });
});

// Two `#@ persist` tables and a `#(materialize)` one, rebound by hand so the
// verdicts can be read the moment a bind's commit returns.
const AFTER_BIND = `${SERVED}
#(materialize) name="carriers_m"
source: carriers_m is duckdb.table('carriers.csv') extend {
  measure: carrier_count is count()
}
`;
const AFTER_BIND_QUERIES = {
   ...SERVED_QUERIES,
   carriers_m: inM(
      "run: carriers_m -> { group_by: region; aggregate: carrier_count; order_by: region }",
   ),
};
const AFTER_BIND_TABLES = ["acc_db", "acc_grouped", "carriers_m"];

describe("verdicts read the moment a bind's commit returns", () => {
   const s = scenario({ "m.malloy": AFTER_BIND }, AFTER_BIND_QUERIES);

   function bound() {
      const pkg = s.fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const mz = pkg.materialization();
      const database = mz.boundTables().boundDatabaseEntries();
      if (!database) throw new Error("no database tables bound");
      const model = pkg.getModel("m.malloy");
      if (!model) throw new Error("no model");
      // acc_db's table alone, and the others: two binds that add up to all.
      const accDb = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (e) => e.name === "acc_db",
      )?.sourceEntityId;
      if (!accDb) throw new Error("acc_db is not planned");
      const first = { [accDb]: database[accDb] };
      return { pkg, mz, database, first, model };
   }

   /** Unbind every table and let the copy compile over none. */
   async function unbindAll() {
      const { mz } = bound();
      await mz.bindCompiled({ database: {} });
   }

   /** Each table's verdict, `verdict[:reason]`. */
   function shapes(): Record<string, string> {
      return Object.fromEntries(
         AFTER_BIND_TABLES.map((name) => {
            const v = verdict(s.fixture, name);
            return [name, `${v.verdict}${v.reason ? `:${v.reason}` : ""}`];
         }),
      );
   }

   const SERVING = {
      acc_db: "serves",
      acc_grouped: "serves",
      carriers_m: "serves",
   };

   async function expectServedEqualLive() {
      for (const [name, q] of Object.entries(AFTER_BIND_QUERIES)) {
         const served = await s.fixture?.run(q.model, q.query);
         expect([name, answer(served).servedBy]).toEqual([
            name,
            "materialized",
         ]);
         expect(answer(served).rows).toBe(answer(s.live[name]).rows);
      }
   }

   it("serves every table once settled, equal to live", async () => {
      expect(s.fixture?.buildErrors).toEqual({});
      expect(shapes()).toEqual(SERVING);
      await expectServedEqualLive();
   });

   it("a bind's commit compiles the served copy before the swap: correct the moment it returns", async () => {
      const { mz, database, model } = bound();
      await unbindAll();
      // The models read the tables from before the bind until every copy
      // compiled over the new ones, so the verdicts are final when it returns.
      await mz.bindCompiled({ database: database as never });
      expect(model.servedCopySourceIDs()).not.toBe("uncompiled");
      expect(shapes()).toEqual(SERVING);
      for (const v of verdictsOf(s.fixture)) {
         expect(v).not.toHaveProperty("servedCopyPending");
      }
      await expectServedEqualLive();
   });

   it("a publish while a bind's commit records leaves the commit's scope facts", async () => {
      const { mz, database, first, model } = bound();
      await unbindAll();
      await mz.bindCompiled({ database: first as never });
      // A publish that fires while the commit records (a plan refresh, a
      // table-read retry): its copy is prepared over the snapshot the
      // models read until the swap, the one from before the bind. Its
      // scope facts must not land over the commit's. Its string-capability
      // read answers at once here, so it reads that snapshot while the
      // commit is still recording, as a quick catalog read does.
      const refresh = spyOn(
         model,
         "refreshStringCapabilities",
      ).mockResolvedValue(undefined);
      const record = model.recordScopeFactsOver.bind(model);
      // Every recording, the commit's and the publish's: the publish's is
      // awaited by nothing, so the check waits for both to land.
      const recordings: Promise<void>[] = [];
      let published = false;
      const spy = spyOn(model, "recordScopeFactsOver").mockImplementation(
         async (snapshot) => {
            if (!published) {
               published = true;
               (
                  mz as unknown as {
                     binding: { publish(models?: "installed"): void };
                  }
               ).binding.publish("installed");
            }
            const recording = record(snapshot);
            recordings.push(recording);
            return recording;
         },
      );
      const previous = setEventLoopYieldBudgetMsForTesting(0);
      try {
         await mz.bindCompiled({ database: database as never });
         await (mz as unknown as { binding: { commitChain: Promise<void> } })
            .binding.commitChain;
         const deadline = Date.now() + 60_000;
         while (recordings.length < 2 && Date.now() < deadline) {
            await Bun.sleep(10);
         }
         await Promise.all(recordings);
      } finally {
         setEventLoopYieldBudgetMsForTesting(previous);
         spy.mockRestore();
         refresh.mockRestore();
      }
      expect(published).toBe(true);
      expect(recordings).toHaveLength(2);
      const serving = (
         model as unknown as { servingSnapshot(): object }
      ).servingSnapshot();
      expect(
         scopeFactsOf(model.stringCapabilityRuntime(), serving as never),
      ).toBeDefined();
      await expectServedEqualLive();
   });

   it("a rebind that adds a table: correct the moment it returns", async () => {
      const { mz, database, first } = bound();
      await unbindAll();
      await mz.bindCompiled({ database: first as never });
      expect(shapes()).toMatchObject({
         acc_db: "serves",
         acc_grouped: "awaiting_build",
      });
      await mz.bindCompiled({ database: database as never });
      expect(shapes()).toEqual(SERVING);
      await expectServedEqualLive();
   });

   it("two binds back to back: the later bind's verdicts once both return", async () => {
      const { mz, database, first } = bound();
      await unbindAll();
      // Neither awaited before the other starts: the commits run in order.
      const earlier = mz.bindCompiled({ database: first as never });
      const later = mz.bindCompiled({ database: database as never });
      await Promise.all([earlier, later]);
      expect(shapes()).toEqual(SERVING);
      await expectServedEqualLive();
   });
});

describe("a package's warnings read the moment a bind's commit returns", () => {
   const s = scenario({ "m.malloy": LEAVE_OUT }, LEAVE_OUT_QUERIES);

   it("carry the new copy's served-copy-not-served warnings, never the previous one's", async () => {
      const pkg = s.fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const mz = pkg.materialization();
      const database = mz.boundTables().boundDatabaseEntries() ?? {};
      const declined = () =>
         servedCopyWarnings(s.fixture).filter((w) => w.subject === "d_stored");
      expect(declined()).toMatchObject([
         { model: "m.malloy", reason: "sql_embed_bare" },
      ]);
      // Unbind the tables the copy declined: what a bind response reads at
      // once is the package's warnings.
      await mz.bindCompiled({ database: {} });
      expect(declined()).toEqual([]);
      // Bound again: the new copy's own, at once.
      await mz.bindCompiled({ database: database as never });
      expect(declined()).toMatchObject([
         { model: "m.malloy", reason: "sql_embed_bare" },
      ]);
      expectAgreement(s, LEAVE_OUT_QUERIES);
   });
});

describe("a rebind whose served copy leaves a source as written", () => {
   const s = scenario({ "m.malloy": LEAVE_OUT }, LEAVE_OUT_QUERIES);

   it("judges that source live/served_copy the moment the commit returns", async () => {
      const pkg = s.fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const mz = pkg.materialization();
      const database = mz.boundTables().boundDatabaseEntries() ?? {};
      await mz.bindCompiled({ database: {} });
      await mz.bindCompiled({ database: database as never });
      expect(verdict(s.fixture, "d_stored")).toMatchObject({
         verdict: "live",
         reason: "served_copy",
      });
      expectAgreement(s, LEAVE_OUT_QUERIES);
      for (const [name, q] of Object.entries(LEAVE_OUT_QUERIES)) {
         const again = await s.fixture?.run(q.model, q.query);
         expect([name, answer(again).servedBy]).toEqual([
            name,
            name === "d_stored" ? "live" : "materialized",
         ]);
         expect(answer(again).rows).toBe(answer(s.live[name]).rows);
      }
   });
});

describe("a freshness window that lapses is a commit: the served copy compiles at the edge", () => {
   const s = scenario({ "m.malloy": SERVED }, SERVED_QUERIES);

   function parts() {
      const pkg = s.fixture?.pkg;
      if (!pkg) throw new Error("not loaded");
      const mz = pkg.materialization();
      const model = pkg.getModel("m.malloy");
      if (!model) throw new Error("no model");
      const entry = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (e) => e.name === "acc_db",
      );
      if (!entry) throw new Error("acc_db is not planned");
      const database = mz.boundTables().boundDatabaseEntries() ?? {};
      // The model's served copy, whose compile a spec may watch or fail.
      const copy = (model as unknown as { servedCopy: object }).servedCopy as {
         compileOver(...args: unknown[]): Promise<unknown>;
         isCurrent(): boolean;
      };
      return { pkg, mz, model, entry, database, copy };
   }

   /** `database` with acc_db's table given a window of `seconds`, anchored now. */
   function lapsing(
      database: object,
      sourceEntityId: string,
      seconds: number,
      fallback: "live" | "stale_ok",
   ) {
      return {
         ...database,
         [sourceEntityId]: {
            ...(database as Record<string, object>)[sourceEntityId],
            dataAsOf: new Date().toISOString(),
            freshnessWindowSeconds: seconds,
            freshnessFallback: fallback,
         },
      } as never;
   }

   it("compiles the copy over the tables read after the edge, with no query, read or bind", async () => {
      const { mz, entry, database, copy } = parts();
      await mz.bindCompiled({
         database: lapsing(database, entry.sourceEntityId, 1, "live"),
      });
      expect(verdict(s.fixture, "acc_db").verdict).toBe("serves");
      expect(copy.isCurrent()).toBe(true);
      const compiles = spyOn(copy, "compileOver");
      try {
         // Nothing reads the package across the edge: the commit armed at
         // it is what compiles the copy over the tables read after it.
         await new Promise((r) => setTimeout(r, 2_000));
         expect(compiles).toHaveBeenCalledTimes(1);
         expect(copy.isCurrent()).toBe(true);
      } finally {
         compiles.mockRestore();
      }
      expect(verdict(s.fixture, "acc_db")).toMatchObject({
         verdict: "live",
         reason: "stale",
      });
      expect(verdict(s.fixture, "acc_grouped").verdict).toBe("serves");
      for (const [name, q] of Object.entries(SERVED_QUERIES)) {
         const o = await s.fixture?.run(q.model, q.query);
         expect(answer(o).rows).toBe(answer(s.live[name]).rows);
      }
      // Rebound fresh for the next case.
      await mz.bindCompiled({ database: database as never });
   }, 30_000);

   it("arms nothing for a window whose fallback serves stale: no edge to compile at", async () => {
      const { mz, entry, database, copy } = parts();
      await mz.bindCompiled({
         database: lapsing(database, entry.sourceEntityId, 1, "stale_ok"),
      });
      const compiles = spyOn(copy, "compileOver");
      try {
         await new Promise((r) => setTimeout(r, 1_500));
         expect(compiles).toHaveBeenCalledTimes(0);
      } finally {
         compiles.mockRestore();
      }
      expect(verdict(s.fixture, "acc_db").verdict).toBe("serves");
      await mz.bindCompiled({ database: database as never });
   }, 30_000);

   it("reading the verdicts never compiles", async () => {
      const { mz, database, copy } = parts();
      await mz.bindCompiled({ database: {} });
      await mz.bindCompiled({ database: database as never });
      const compiles = spyOn(copy, "compileOver");
      try {
         for (let i = 0; i < 25; i++) verdictsOf(s.fixture);
         expect(compiles).toHaveBeenCalledTimes(0);
      } finally {
         compiles.mockRestore();
      }
   }, 30_000);

   it("a compile that throws is compile_failed the moment the commit returns, answers live, and serves again on a later query with no bind", async () => {
      const { mz, model, database, copy } = parts();
      await mz.bindCompiled({ database: {} });
      const thrown = spyOn(copy, "compileOver").mockImplementation(() =>
         Promise.reject(new Error("an escaped failure")),
      );
      try {
         await mz.bindCompiled({ database: database as never });
         expect(model.servedCopyProblems().map((p) => p.reason)).toEqual([
            "compile_failed",
         ]);
         for (const name of ["acc_db", "acc_grouped"]) {
            expect(verdict(s.fixture, name)).toMatchObject({
               verdict: "live",
               reason: "served_copy",
               notServedIn: [
                  { model: "m.malloy", reasons: ["compile_failed"] },
               ],
            });
         }
         for (const [name, q] of Object.entries(SERVED_QUERIES)) {
            const o = await s.fixture?.run(q.model, q.query);
            expect([name, answer(o).servedBy]).toEqual([name, "live"]);
            expect(answer(o).rows).toBe(answer(s.live[name]).rows);
         }
      } finally {
         thrown.mockRestore();
      }
      // The failure was transient: the next query compiles again, with no
      // bind, and serves; the verdict follows.
      for (const [name, q] of Object.entries(SERVED_QUERIES)) {
         const o = await s.fixture?.run(q.model, q.query);
         expect([name, answer(o).servedBy]).toEqual([name, "materialized"]);
         expect(answer(o).rows).toBe(answer(s.live[name]).rows);
      }
      expect(model.servedCopyProblems()).toEqual([]);
      for (const name of ["acc_db", "acc_grouped"]) {
         const v = verdict(s.fixture, name);
         expect(v.verdict).toBe("serves");
         expect(v.notServedIn).toBeUndefined();
      }
   }, 30_000);
});
