// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A materialized table past its source's own row-level gate under G3,
 * adversarially, through the real package path
 * (conformance/package_harness.ts): the plan's eligibility, the bind, the
 * router and `govern()`. Once per model: database `#(materialize)` tables,
 * and `#(materialize)` and v1 `#@ persist` tables side by side.
 *
 * G3 serves a table past the entry point's own row-level gate because the
 * gate is re-applied when it is read: a source's own row-level gate (an
 * `#(access_filter)` row filter, an `#(authorize)` lock, the two together,
 * or a lock inherited from a base). These specs pin that, and no further:
 *
 * - every caller, interleaved, gets exactly live's rows (or live's denial),
 *   from the served copy;
 * - the stored table holds every row, and its build SQL no gate value, so no
 *   build bakes one caller's rows;
 * - the gate cannot be read around: a caller's `rename:` or `except:` of the
 *   gate column, a raw read of the stored table, and a caller join are
 *   answered exactly as live;
 * - what G3 does not admit stays refused and answers live: an inherited row
 *   filter, a joined gate, a given the build would substitute;
 * - removing the gate's re-proof denies the answer, and removing the
 *   re-applied gate makes the per-caller check fail.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import { G3_DATABASE_MODEL, G3_PERSIST_MODEL } from "./g3_models";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference, type Row } from "./harness";

interface Case {
   name: string;
   malloy: string;
   /** The answer's route when a caller is answered: the served copy, or live. */
   via: "served_copy" | "live";
   /** Every answered row's `region` is one of the caller's REGIONS. */
   rowsInCallersRegions?: boolean;
}

type Givens = Record<string, string | string[]>;
type Loader = Awaited<ReturnType<typeof loadFixture>>;

const SERVED = { via: "served_copy" as const };
const SERVED_ROWS = { via: "served_copy" as const, rowsInCallersRegions: true };
const LIVE = { via: "live" as const };

/** One case per annotation, the same query on each. */
function both(
   name: string,
   query: (prefix: "mz" | "v1") => string,
   rest: Omit<Case, "name" | "malloy">,
): Case[] {
   return (["mz", "v1"] as const).map((prefix) => ({
      name: `${prefix === "mz" ? "#(materialize)" : "#@ persist"}: ${name}`,
      malloy: query(prefix),
      ...rest,
   }));
}

interface Tier {
   label: string;
   model: string;
   cases: Case[];
   /** Reads around the gate, each refused live and so served. */
   readAround: { name: string; malloy: string }[];
   /** The tier a served answer reports, where the spec pins one. */
   servedFrom?: string;
   verdicts: string[];
   /** Callers a lock refuses: answered with live's denial. */
   locked: string[];
   /** The cases the guard checks run. */
   guarded: (cases: Case[]) => Case[];
   /** The plan's own checks of what it built and refused. */
   checkPlan(fixture: LoadedFixture): void;
   /** Each stored table holds every row, whoever asks. */
   checkTables(fixture: LoadedFixture, loader: Loader): Promise<void>;
   /** The caller in the north region; the database model also reads STATUS. */
   north: Givens;
}

const DATABASE: Tier = {
   label: "database #(materialize)",
   model: G3_DATABASE_MODEL,
   cases: [
      {
         name: "the gated source",
         malloy: "run: gated -> { group_by: region; aggregate: total, n }",
         ...SERVED_ROWS,
      },
      {
         name: "an extension of it, its gate inherited",
         malloy:
            "run: gated_ext -> { group_by: region; aggregate: total, avg_amount }",
         ...SERVED_ROWS,
      },
      {
         name: "a materialized extension of it, read through the parent's table",
         malloy:
            "run: gated_ext_tbl -> { group_by: region, big; aggregate: n }",
         ...SERVED_ROWS,
      },
      {
         name: "a pair table under its own gate",
         malloy: "run: gated_pairs -> { group_by: region; aggregate: n, qty }",
         ...SERVED_ROWS,
      },
      {
         name: "an inlined join_one under its own gate",
         malloy:
            "run: gated_inline -> { group_by: c.segment, region; aggregate: n }",
         ...SERVED_ROWS,
      },
      {
         name: "a lock and a row filter together",
         malloy: "run: locked_rows -> { group_by: region; aggregate: n }",
         ...SERVED_ROWS,
      },
      {
         name: "a lock alone",
         malloy: "run: locked -> { group_by: region; aggregate: n }",
         ...SERVED,
      },
      // A source joining the gated one: Publisher does not enforce a joined
      // source's gate on the parent, live or served (the `join-bypass`
      // warning), so the served answer must be exactly live's.
      {
         name: "a source joining the gated one",
         malloy:
            "run: joiner -> { group_by: g.region; aggregate: n_customers, g.n }",
         ...SERVED,
      },
      {
         name: "a materialized source joining the gated one, refused itself",
         malloy:
            "run: mat_joiner -> { group_by: g.region; aggregate: n_customers, g.n }",
         ...SERVED,
      },
      {
         name: "a second table under its own gate",
         malloy: "run: gated_sto -> { group_by: region; aggregate: n }",
         ...SERVED_ROWS,
      },
      {
         name: "a gated source whose build reads a given, refused",
         malloy: "run: baked -> { group_by: region, status; aggregate: n }",
         ...LIVE,
      },
   ],
   readAround: [],
   north: { REGIONS: ["north"], ROLE: "admin", STATUS: "placed" },
   verdicts: [
      "gated:serves",
      "gated_inline:serves",
      "gated_pairs:serves",
      "locked:serves",
      "locked_rows:serves",
      "gated_sto:serves",
      // An inherited gate, a joined gate, a given the build would
      // substitute: refused.
      "gated_ext_tbl:live:refused",
      "mat_joiner:live:refused",
      "baked:live:refused",
   ],
   locked: ["run: locked_rows -> { group_by: region; aggregate: n }"],
   guarded: (cases) => [cases[0]],
   checkPlan(fixture) {
      expect(
         fixture.warnings
            .filter((w) => w.code === "materialize-not-built")
            .map((w) => w.subject)
            .sort(),
      ).toEqual(["baked", "gated_ext_tbl", "mat_joiner"]);
   },
   async checkTables(fixture) {
      const warehouse = (await fixture.pkg.getMalloyConnection("duckdb")) as {
         runSQL(sql: string): Promise<{ rows: Record<string, unknown>[] }>;
      };
      const count = async (table: string) => {
         const { rows } = await warehouse.runSQL(
            `SELECT COUNT(*) AS n, COUNT(DISTINCT region) AS regions FROM "${table}"`,
         );
         return [Number(rows[0].n), Number(rows[0].regions)];
      };
      // 48 orders over four regions (conformance/data.ts), whoever asks.
      for (const table of [
         "g3_gated",
         "g3_inline",
         "g3_lock",
         "g3_lock_rows",
      ]) {
         expect(await count(table)).toEqual([48, 4]);
      }
      // The pair table: one row per order and line pair, still every region.
      expect((await count("g3_pairs"))[1]).toBe(4);
      // The build SQL names no caller's region: the gate is not in it.
      const plan = fixture.pkg.getBuildPlan()?.sources ?? {};
      const gated = Object.values(plan).find((s) => s.name === "gated");
      expect(gated?.sql).toBeDefined();
      expect(gated?.sql).not.toMatch(/north|south|east|west/i);
   },
};

const PERSIST_GATED = [
   "mz_gated",
   "v1_gated",
   "mz_lock",
   "v1_lock",
   "mz_lock_rows",
   "v1_lock_rows",
   "mz_inh_lock",
   "v1_inh_lock",
];

const PERSIST: Tier = {
   label: "#(materialize) and #@ persist",
   model: G3_PERSIST_MODEL,
   cases: [
      ...both(
         "an #(access_filter) row filter",
         (p) => `run: ${p}_gated -> { group_by: region; aggregate: total, n }`,
         SERVED_ROWS,
      ),
      ...both(
         "an extension of it, its gate inherited",
         (p) =>
            `run: ${p}_ext -> { group_by: region; aggregate: total, avg_amount }`,
         SERVED_ROWS,
      ),
      ...both(
         "an #(authorize) lock",
         (p) => `run: ${p}_lock -> { group_by: region; aggregate: n }`,
         SERVED,
      ),
      ...both(
         "an #(authorize) lock with a row filter",
         (p) => `run: ${p}_lock_rows -> { group_by: region; aggregate: n }`,
         SERVED_ROWS,
      ),
      ...both(
         "an #(authorize) lock inherited from its base",
         (p) => `run: ${p}_inh_lock -> { group_by: region; aggregate: n }`,
         SERVED,
      ),
      ...both(
         "an answer that reads only the gated table, not the table it joins",
         (p) => `run: ${p}_mix -> { group_by: region; aggregate: n }`,
         SERVED_ROWS,
      ),
      // Refused: built nowhere, answered live.
      ...both(
         "a row filter inherited from its base, refused",
         (p) => `run: ${p}_inh_rows -> { group_by: region; aggregate: n }`,
         LIVE,
      ),
      ...both(
         "a gated source whose build reads a given, refused",
         (p) => `run: ${p}_baked -> { group_by: region; aggregate: n }`,
         LIVE,
      ),
      // Refused itself (a joined gate); a query on it is answered from the
      // joined gated table, exactly as live (the `join-bypass` warning).
      {
         name: "#(materialize): a source joining a gated one, refused itself",
         malloy:
            "run: mz_joiner -> { group_by: g.region; aggregate: n_customers, g.n }",
         via: "served_copy",
      },
      // A G3 table beside an ungated stored one: the answer is served.
      ...both(
         "an answer reading the gated table and an ungated stored table",
         (p) =>
            `run: ${p}_mix -> { group_by: c.segment, region; aggregate: n }`,
         SERVED_ROWS,
      ),
      // A caller join into a gated source: Publisher does not enforce a
      // joined source's gate on the parent, live or served (the
      // `join-bypass` warning), so the served answer must be exactly live's.
      ...both(
         "a caller join into it",
         (p) =>
            `run: customers_raw extend { join_many: g is ${p}_gated on g.customer_id = id } -> { group_by: g.region; aggregate: c is count() }`,
         LIVE,
      ),
   ],
   readAround: [
      ...(["mz", "v1"] as const).flatMap((p) => [
         {
            name: `a caller rename: of the gate column (${p})`,
            malloy: `run: ${p}_gated extend { rename: r is region } -> { group_by: r; aggregate: n }`,
         },
         {
            name: `a caller except: of the gate column (${p})`,
            malloy: `run: ${p}_gated extend { except: region } -> { aggregate: n }`,
         },
      ]),
      ...["g3s_mz", "g3s_v1"].flatMap((table) => [
         {
            name: `duckdb.table() on the stored table ${table}`,
            malloy: `run: duckdb.table('${table}') -> { group_by: region; aggregate: n is count() }`,
         },
         {
            name: `duckdb.sql() on the stored table ${table}`,
            malloy: `run: duckdb.sql("SELECT * FROM ${table}") -> { group_by: region; aggregate: n is count() }`,
         },
      ]),
   ],
   servedFrom: "database",
   north: { REGIONS: ["north"], ROLE: "admin" },
   verdicts: [
      "mz_gated:serves",
      "v1_gated:serves",
      // A v1 extension that only inherits `#@ persist` holds no table and has
      // no verdict: it is served through its base's table, its gate grafted
      // through the extension at read.
      "mz_lock:serves",
      "v1_lock:serves",
      "mz_lock_rows:serves",
      "v1_lock_rows:serves",
      "mz_inh_lock:serves",
      "v1_inh_lock:serves",
      "cust_sto:serves",
      "mz_mix:serves",
      "v1_mix:serves",
      // An inherited row filter, a joined gate, a given the build would
      // substitute: refused.
      "mz_inh_rows:live:refused",
      "v1_inh_rows:live:refused",
      "mz_joiner:live:refused",
      "mz_baked:live:refused",
      "v1_baked:live:refused",
   ],
   locked: PERSIST_GATED.filter((name) => /lock/.test(name)).map(
      (name) => `run: ${name} -> { group_by: region; aggregate: n }`,
   ),
   guarded: (cases) => cases.filter((c) => /_gated -> /.test(c.malloy)),
   checkPlan(fixture) {
      expect(
         fixture.built
            .filter((b) => b.tier === "database")
            .map((b) => b.name)
            .sort(),
      ).toEqual([...PERSIST_GATED, "cust_sto", "mz_mix", "v1_mix"].sort());
   },
   async checkTables(fixture) {
      const warehouse = (await fixture.pkg.getMalloyConnection("duckdb")) as {
         runSQL(sql: string): Promise<{ rows: Record<string, unknown>[] }>;
      };
      const count = async (table: string) => {
         const { rows } = await warehouse.runSQL(
            `SELECT COUNT(*) AS n, COUNT(DISTINCT region) AS regions FROM "${table}"`,
         );
         return [Number(rows[0].n), Number(rows[0].regions)];
      };
      const plan = fixture.pkg.getBuildPlan()?.sources ?? {};
      for (const name of PERSIST_GATED) {
         const source = Object.values(plan).find((s) => s.name === name);
         expect(source?.sql).toBeDefined();
         // The build SQL names no caller's region nor role: the gate is not
         // in it.
         expect(source?.sql).not.toMatch(/north|south|east|west|admin/i);
         const table = fixture.tables[source!.sourceEntityId];
         expect(table).toBeDefined();
         // 48 orders over four regions (conformance/data.ts), whoever asks.
         expect(await count(table)).toEqual([48, 4]);
      }
   },
};

const EAST_WEST = { REGIONS: ["east", "west"], ROLE: "viewer" };
const NO_GROUP = { REGIONS: [] as string[], ROLE: "admin" };
const NOBODY = {};

const key = (malloy: string, givens: object) =>
   `${malloy} ${JSON.stringify(givens)}`;

/** Rows equal to live's, or the same denial, for one caller. */
function expectAsLive(
   tier: Pick<Tier, "servedFrom">,
   kase: Case,
   givens: Givens,
   live: Outcome,
   served: Outcome,
): void {
   if ("error" in live) {
      expect("error" in served ? served.error : "answered").toBe(live.error);
      return;
   }
   if ("error" in served) throw new Error(served.error);
   expect(served.answer.via ?? served.answer.servedBy).toBe(kase.via);
   if (tier.servedFrom && kase.via === "served_copy") {
      expect(served.answer.servedFrom).toBe(tier.servedFrom);
   }
   expect(rowDifference(live.answer.rows, served.answer.rows)).toBeUndefined();
   if (kase.rowsInCallersRegions) {
      for (const row of served.answer.rows) {
         expect(givens.REGIONS as string[]).toContain(row.region as string);
      }
   }
}

/** Run `body` with `object[method]` replaced, restoring it after. */
async function patched(
   object: Record<string, unknown>,
   method: string,
   replace: (original: (...args: unknown[]) => unknown) => unknown,
   body: () => Promise<void>,
): Promise<void> {
   const original = object[method] as (...args: unknown[]) => unknown;
   object[method] = replace(original.bind(object));
   try {
      await body();
   } finally {
      object[method] = original;
   }
}

const filesOf = (model: string) => ({
   ...DATA_FILES,
   "raw.malloy": RAW_MODEL,
   "m.malloy": model,
});

for (const tier of [DATABASE, PERSIST]) {
   const NORTH = tier.north;
   const CALLERS = [NORTH, EAST_WEST, NO_GROUP, NOBODY];
   /** Interleaved, then repeated, so a graft or cache shared across callers shows. */
   const ORDER = [NORTH, EAST_WEST, NO_GROUP, NOBODY, EAST_WEST, NORTH, NOBODY];

   describe(`${tier.label} past its own row-level gate under G3`, () => {
      let restore: () => void = () => {};
      let loader: Loader;
      let fixture: LoadedFixture;
      const live = new Map<string, Outcome>();
      const governor = () =>
         (
            fixture.pkg.getModel("m.malloy") as unknown as {
               governor: Record<string, unknown>;
            }
         ).governor;

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         // The plan (and its eligibility) is computed in a load worker, which
         // reads its settings at spawn.
         await freshLoadPool();
         loader = await loadFixture(filesOf(tier.model));
         for (const malloy of [
            ...tier.cases.map((c) => c.malloy),
            ...tier.readAround.map((c) => c.malloy),
         ]) {
            for (const givens of CALLERS) {
               live.set(
                  key(malloy, givens),
                  await loader.run("m.malloy", malloy, givens as Givens),
               );
            }
         }
         fixture = await loader.bind();
      }, 180_000);
      afterAll(async () => {
         await fixture?.dispose();
         restore();
         await freshLoadPool();
      });

      it("builds and serves exactly the gates G3 admits, and refuses the rest", () => {
         expect(fixture.buildErrors).toEqual({});
         expect([...fixture.verdicts].sort()).toEqual(
            [...tier.verdicts].sort(),
         );
         tier.checkPlan(fixture);
      });

      for (const kase of tier.cases) {
         it(`${kase.name}: every caller, interleaved, gets live's rows or live's denial`, async () => {
            const answered: Record<string, Row[]> = {};
            for (const givens of ORDER) {
               const served = await fixture.run(
                  "m.malloy",
                  kase.malloy,
                  givens as Givens,
               );
               expectAsLive(
                  tier,
                  kase,
                  givens as Givens,
                  live.get(key(kase.malloy, givens))!,
                  served,
               );
               if (!("error" in served)) {
                  const k = JSON.stringify(givens);
                  // The same caller agrees with itself however calls
                  // interleave.
                  if (answered[k]) {
                     expect(
                        rowDifference(answered[k], served.answer.rows),
                     ).toBeUndefined();
                  }
                  answered[k] = served.answer.rows;
               }
            }
            if (kase.rowsInCallersRegions) {
               // Two callers' gates differ, so their answers do (or one is
               // denied).
               const regions = (g: object) =>
                  (answered[JSON.stringify(g)] ?? [])
                     .map((r) => r.region)
                     .sort();
               expect(regions(NORTH)).not.toEqual(regions(EAST_WEST));
            }
         });
      }

      it("denies a caller a lock refuses exactly as live does", async () => {
         for (const malloy of tier.locked) {
            const l = live.get(key(malloy, EAST_WEST))!;
            expect("error" in l).toBe(true);
            const served = await fixture.run(
               "m.malloy",
               malloy,
               EAST_WEST as Givens,
            );
            expect("error" in served && served.error).toBe(
               "error" in l && l.error,
            );
         }
      });

      for (const read of tier.readAround) {
         it(`answers ${read.name} exactly as live, for every caller`, async () => {
            for (const givens of CALLERS) {
               const l = live.get(key(read.malloy, givens))!;
               const served = await fixture.run(
                  "m.malloy",
                  read.malloy,
                  givens as Givens,
               );
               // Every read-around is refused live, and so served.
               expect("error" in l).toBe(true);
               expect("error" in served && served.error).toBe(
                  "error" in l && l.error,
               );
            }
         });
      }

      it("never bakes a caller's rows into a table: each holds every row, and no build names a gate value", async () => {
         await tier.checkTables(fixture, loader);
      });

      describe("each guard is load-bearing", () => {
         const guarded = tier.guarded(tier.cases);

         it("baseline: each caller's rows, from the served copy", async () => {
            for (const kase of guarded) {
               const served = await fixture.run(
                  "m.malloy",
                  kase.malloy,
                  NORTH as Givens,
               );
               expectAsLive(
                  tier,
                  kase,
                  NORTH as Givens,
                  live.get(key(kase.malloy, NORTH))!,
                  served,
               );
            }
         });

         it("with the gate's re-proof finding no gate, the served answer is never used: the query is governed and answered live", async () => {
            await patched(
               governor(),
               "probeEntryPointGates",
               // Only the routed compile's re-proof finds no gate; the live
               // retry's gates are collected and enforced as ever.
               (original) =>
                  async (...args: unknown[]) =>
                     (args[3] as { atRunTarget?: boolean } | undefined)
                        ?.atRunTarget
                        ? []
                        : original(...args),
               async () => {
                  for (const kase of guarded) {
                     const served = await fixture.run(
                        "m.malloy",
                        kase.malloy,
                        NORTH as Givens,
                     );
                     // Governance refused the served answer, so the query is answered
                     // live, under live's own governance.
                     if ("error" in served) throw new Error(served.error);
                     expect(served.answer.servedBy).toBe("live");
                     expect(served.answer.via).toBeUndefined();
                     // The live retry still enforces the gate: the caller's
                     // own rows, exactly as live answers them.
                     const l = live.get(key(kase.malloy, NORTH))!;
                     if ("error" in l) throw new Error(l.error);
                     expect(
                        rowDifference(l.answer.rows, served.answer.rows),
                     ).toBeUndefined();
                     if (kase.rowsInCallersRegions) {
                        for (const row of served.answer.rows) {
                           expect(NORTH.REGIONS as string[]).toContain(
                              row.region as string,
                           );
                        }
                     }
                  }
               },
            );
         });

         it("with the re-applied gate removed, the per-caller check fails: the table holds other callers' rows", async () => {
            // As if neither the graft nor its proof ran: what reaches the
            // stored table is the query alone.
            await patched(
               governor(),
               "govern",
               () =>
                  async (
                     _request: unknown,
                     compiled: { runnable: unknown },
                  ) => ({
                     runnable: compiled.runnable,
                     decision: { enforced: undefined, grafts: [] },
                  }),
               async () => {
                  for (const kase of guarded) {
                     const served = await fixture.run(
                        "m.malloy",
                        kase.malloy,
                        NORTH as Givens,
                     );
                     if ("error" in served) throw new Error(served.error);
                     expect(served.answer.via).toBe("served_copy");
                     expect(() =>
                        expectAsLive(
                           tier,
                           kase,
                           NORTH as Givens,
                           live.get(key(kase.malloy, NORTH))!,
                           served,
                        ),
                     ).toThrow();
                     expect(
                        new Set(served.answer.rows.map((r) => r.region)).size,
                     ).toBeGreaterThan(1);
                  }
               },
            );
         });
      });
   });
}

describe("a persisted view or query over a gated source", () => {
   // Neither is built. A persisted query that reaches a gate is never
   // planned (persisted_query.component.spec.ts): answered live.
   const VIEWS = `##! experimental { givens persistence }
import "raw.malloy"

given: REGIONS :: string[]

#(access_filter) region in $REGIONS
source: g_orders is orders_raw extend {
  measure: n is count()
  #(materialize) name="g3v_col"
  view: by_region_col is { group_by: region; aggregate: n }
}

#(materialize) name="g3q_col"
query: q_col is g_orders -> { group_by: region; aggregate: c is count() }
`;
   const QUERIES = ["run: g_orders -> by_region_col", "run: q_col"];
   const CALLERS_V: Givens[] = [
      { REGIONS: ["north"] },
      { REGIONS: ["east", "west"] },
   ];

   it("no view is built, and every caller gets live's rows", async () => {
      const restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      const loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": VIEWS,
      });
      try {
         const live = new Map<string, Outcome>();
         for (const q of QUERIES) {
            for (const [i, g] of CALLERS_V.entries()) {
               live.set(`${q}#${i}`, await loader.run("m.malloy", q, g));
            }
         }
         const fixture = await loader.bind();
         const built = fixture.built.map((b) => b.name).sort();
         expect(built).toEqual([]);
         const refusals = (fixture.pkg.getBuildPlan()?.refusedSources ??
            {}) as Record<
            string,
            { name: string; tier: string; reason?: string }
         >;
         expect(
            Object.values(refusals)
               .map((r) => `${r.name}:${r.tier}:${r.reason}`)
               .sort(),
         ).toEqual(
            [
               "g_orders__by_region_col__view:database:access_filter",
               "q_col__query:database:access_filter",
            ].sort(),
         );
         for (const q of QUERIES) {
            for (const [i, g] of CALLERS_V.entries()) {
               const l = live.get(`${q}#${i}`)!;
               const served = await fixture.run("m.malloy", q, g);
               if ("error" in l) throw new Error(l.error);
               if ("error" in served) throw new Error(served.error);
               expect(
                  rowDifference(l.answer.rows, served.answer.rows),
               ).toBeUndefined();
               expect([q, served.answer.servedBy]).toEqual([q, "live"]);
            }
         }
      } finally {
         await loader.dispose();
         restore();
         await freshLoadPool();
      }
   }, 180_000);
});
