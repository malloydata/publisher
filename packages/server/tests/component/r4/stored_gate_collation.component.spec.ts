// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table compares a string column as its source does. A gate or a
 * re-applied `where:` over a column that compares case-insensitively at the
 * source (here DuckDB's `NOCASE`) must answer as live does: live hides `East`
 * from `region != 'east'`, and admits `East` and `EAST` to
 * `region = 'east'`. Through the real package path, on the served copy
 * (`#(materialize)` and `#(materialize)`, gated and not) and the rollup leg.
 * Every caller equals live. A byte-exact column is served, in a database
 * where nothing is defined with a `COLLATE`; beside one, it is answered live.
 *
 * A composite source's own row filter is refused live for every caller; a
 * rollup of it is not built, so its queries are refused as live refuses them.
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

const rowsOf = (collate: string) => `duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, CAST(amount AS DOUBLE) AS amount, category,
         region${collate} AS region
  FROM (VALUES (1, 10.0, 'A', 'east'), (2, 20.0, 'A', 'East'), (3, 30.0, 'B', 'EAST'),
               (4, 5.0, 'B', 'west'), (5, 1.0, 'C', 'West')) AS t(id, amount, category, region)
""")`;
const CI = rowsOf(" COLLATE NOCASE");
const BIN = rowsOf("");

/** The model, its `ci_` sources over `ci`'s rows. */
const modelOver = (
   ci: string,
) => `##! experimental { givens persistence access_modifiers composite_sources }
given: REGION :: string
given: EXCL :: string
given: CAT :: string
given: AT :: timestamp

#(access_filter) region = $REGION
#(materialize)
source: ci_p_eq is ${ci} extend { primary_key: id }

#(access_filter) region = $REGION
#(materialize) name="ci_m_eq"
source: ci_m_eq is ${ci} extend { primary_key: id }

#(access_filter) category = $CAT
#(materialize) name="ci_m_ne"
source: ci_m_ne is ${ci} extend { primary_key: id; where: region != $EXCL }

#(access_filter) category = $CAT
#(materialize)
source: ci_p_ne is ${ci} extend { primary_key: id; where: region != $EXCL }

#(materialize) name="ci_open"
source: ci_open is ${ci} extend { primary_key: id; where: region != $EXCL }

source: ci_roll is ${ci} extend {
  where: region != $EXCL
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

// Controls: the same over a byte-exact column.
#(access_filter) category = $CAT
#(materialize) name="bin_m_ne"
source: bin_m_ne is ${BIN} extend { primary_key: id; where: region != $EXCL }

#(access_filter) region = $REGION
#(materialize) name="bin_m_eq"
source: bin_m_eq is ${BIN} extend { primary_key: id }

source: bin_roll is ${BIN} extend {
  where: region != $EXCL
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

// A gate column held with a zone.
#(access_filter) tsz = $AT
#(materialize) name="tz_m_eq"
source: tz_m_eq is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, CAST(ts AS TIMESTAMPTZ) AS tsz
  FROM (VALUES (1, '2026-01-04 04:00:00'), (2, '2026-01-05 06:00:00')) AS t(id, ts)
""") extend { primary_key: id }

// A composite with its own row filter: refused live for every caller.
source: plain is ${BIN} extend { primary_key: id }
#(access_filter) region = $REGION
source: comp_own is compose(plain, plain extend { dimension: x is 1 }) extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}

// A row filter declared on a composite, reached through an extension or a
// query-shaped source over it: refused live for every caller too.
#(access_filter) region = $REGION
source: gated_comp is compose(plain, plain extend { dimension: x is 1 })
source: ext_of_gated_comp is gated_comp extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}
source: q_of_gated_comp is gated_comp -> { select: id, amount, category, region } extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}
`;

const byRegion = (s: string) =>
   `run: ${s} -> { group_by: region; aggregate: n is count(); order_by: region }`;

interface Case {
   name: string;
   malloy: string;
   callers: Record<string, string>[];
   /**
    * Where the first caller is answered from: the stored copy, or live. A
    * stored string column's is where no definition has a `COLLATE`.
    */
   served?: "served_copy" | "rollup" | "live";
}

const CASES: Case[] = [
   {
      name: "a NOCASE gate, persist",
      malloy: byRegion("ci_p_eq"),
      callers: [{ REGION: "east" }, { REGION: "EAST" }, { REGION: "West" }],
      served: "live",
   },
   {
      name: "a NOCASE gate, materialize",
      malloy: byRegion("ci_m_eq"),
      callers: [{ REGION: "east" }, { REGION: "West" }],
      served: "live",
   },
   {
      name: "a NOCASE where: beside a gate, materialize",
      malloy: byRegion("ci_m_ne"),
      callers: [
         { CAT: "A", EXCL: "east" },
         { CAT: "B", EXCL: "east" },
      ],
      served: "live",
   },
   {
      name: "a NOCASE where: beside a gate, persist",
      malloy: byRegion("ci_p_ne"),
      callers: [
         { CAT: "A", EXCL: "east" },
         { CAT: "B", EXCL: "EAST" },
      ],
      served: "live",
   },
   {
      name: "a NOCASE where: on an ungated source",
      malloy: byRegion("ci_open"),
      callers: [{ EXCL: "east" }, { EXCL: "west" }],
      served: "live",
   },
   {
      name: "a NOCASE where: on an ungated source's rollup",
      malloy:
         "run: ci_roll -> { group_by: region; aggregate: total; order_by: region }",
      callers: [{ EXCL: "east" }, { EXCL: "WEST" }],
      served: "live",
   },
   {
      name: "a byte-exact where: beside a gate (control)",
      malloy: byRegion("bin_m_ne"),
      callers: [
         { CAT: "A", EXCL: "east" },
         { CAT: "B", EXCL: "east" },
      ],
      served: "served_copy",
   },
   {
      name: "a byte-exact gate (control)",
      malloy: byRegion("bin_m_eq"),
      callers: [{ REGION: "east" }, { REGION: "West" }],
      served: "served_copy",
   },
   {
      name: "a byte-exact where: on an ungated source's rollup (control)",
      malloy:
         "run: bin_roll -> { group_by: region; aggregate: total; order_by: region }",
      callers: [{ EXCL: "east" }, { EXCL: "West" }],
      served: "rollup",
   },
   {
      name: "a TIMESTAMPTZ gate column",
      malloy: "run: tz_m_eq -> { select: id; order_by: id }",
      callers: [{ AT: "2026-01-04 04:00:00" }, { AT: "2026-01-05 06:00:00" }],
      served: "served_copy",
   },
   {
      name: "an extension of a composite with a row filter",
      malloy:
         "run: ext_of_gated_comp -> { group_by: category; aggregate: total; order_by: category }",
      callers: [{ REGION: "east" }, { REGION: "west" }],
   },
   {
      name: "a query-shaped source over a composite with a row filter",
      malloy:
         "run: q_of_gated_comp -> { group_by: category; aggregate: total; order_by: category }",
      callers: [{ REGION: "east" }, { REGION: "west" }],
   },
   {
      name: "a composite with its own row filter",
      malloy:
         "run: comp_own -> { group_by: category; aggregate: total; order_by: category }",
      callers: [{ REGION: "east" }, { REGION: "west" }],
   },
];

function show(o: Outcome): string {
   return JSON.stringify(o, (_k, v) =>
      typeof v === "bigint" ? `${v}n` : (v as unknown),
   );
}

function difference(live: Outcome, served: Outcome): string | undefined {
   if ("error" in live || "error" in served) {
      return "error" in live && "error" in served && live.error === served.error
         ? undefined
         : `live ${show(live)} against served ${show(served)}`;
   }
   return rowDifference(live.answer.rows, served.answer.rows);
}

const control = (c: Case) => c.name.endsWith("(control)");

for (const [where, model, cases] of [
   [
      "beside a NOCASE column",
      modelOver(CI),
      CASES.map((c) => (control(c) ? { ...c, served: "live" as const } : c)),
   ],
   ["with no COLLATE defined", modelOver(BIN), CASES.filter(control)],
] as const)
   describe(`a stored copy compares a string column as its source does, ${where}`, () => {
      let restore: () => void;
      let loader: Awaited<ReturnType<typeof loadFixture>>;
      let fixture: LoadedFixture;
      const live = new Map<string, Outcome>();
      const served = new Map<string, Outcome[]>();
      const key = (c: Case, i: number) => `${c.name}\u0000${i}`;

      beforeAll(async () => {
         restore = installSettings({
            env: {},
         }).restore;
         await freshLoadPool();
         loader = await loadFixture(
            { "m.malloy": model },
            { rowsInFiles: ["bin_m_ne", "bin_m_eq", "tz_m_eq"] },
         );
         for (const c of cases) {
            for (const [i, givens] of c.callers.entries()) {
               live.set(
                  key(c, i),
                  await loader.run("m.malloy", c.malloy, givens),
               );
            }
         }
         fixture = await loader.bind({ includeRollups: true });
         for (const round of [0, 1]) {
            for (const c of cases) {
               const order = [...c.callers.keys()];
               for (const i of round === 0 ? order : order.reverse()) {
                  const outcomes = served.get(key(c, i)) ?? [];
                  outcomes.push(
                     await fixture.run("m.malloy", c.malloy, c.callers[i]),
                  );
                  served.set(key(c, i), outcomes);
               }
            }
         }
      }, 900_000);

      afterAll(async () => {
         await fixture?.dispose();
         await loader?.dispose().catch(() => {});
         restore?.();
         await freshLoadPool();
      });

      it("builds every stored table", () => {
         expect(fixture.buildErrors).toEqual({});
      });

      for (const c of cases) {
         it(`${c.name}: every caller gets live's answer`, () => {
            for (const i of c.callers.keys()) {
               for (const got of served.get(key(c, i)) ?? []) {
                  const diff = difference(live.get(key(c, i))!, got);
                  expect(
                     diff,
                     `${JSON.stringify(c.callers[i])}: ${diff}`,
                  ).toBeUndefined();
               }
            }
         });
         if (c.served !== undefined) {
            it(`${c.name}: is answered from ${c.served}`, () => {
               const got = served.get(key(c, 0))![0];
               expect("answer" in got, show(got)).toBe(true);
               if (!("answer" in got)) return;
               if (c.served === "served_copy") {
                  expect(got.answer.via).toBe("served_copy");
               } else if (c.served === "rollup") {
                  expect(got.answer.servedBy).toBe("rollup");
               } else {
                  expect(got.answer.servedBy).toBe("live");
               }
            });
         }
      }
   });

/**
 * The stored side: a table's gate column made case-insensitive after the
 * build (`ALTER … SET DATA TYPE VARCHAR COLLATE NOCASE` in the warehouse)
 * compares other rows than the byte-exact source. Read past its own gate
 * (G3), such a table answers live, and so does every other table of the
 * database, whose gates compare text too.
 */
const STORED_MODEL = `##! experimental { givens persistence access_modifiers }
given: REGION :: string

#(access_filter) region = $REGION
#(materialize) name="altered"
source: altered is ${BIN} extend { primary_key: id }

#(access_filter) region = $REGION
#(materialize) name="kept"
source: kept is ${BIN} extend { primary_key: id }
`;

describe("a stored table whose gate column the warehouse now compares case-insensitively answers live", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const query = (s: string) =>
      `run: ${s} -> { group_by: region; aggregate: n is count(); order_by: region }`;
   const callers = [{ REGION: "east" }, { REGION: "EAST" }, { REGION: "West" }];
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": STORED_MODEL });
      for (const s of ["altered", "kept"]) {
         for (const [i, g] of callers.entries()) {
            live.set(`${s}${i}`, await loader.run("m.malloy", query(s), g));
         }
      }
      fixture = await loader.bind();
      const warehouse = (await loader.pkg.getMalloyConnection(
         loader.origin,
      )) as unknown as { runSQL(sql: string): Promise<unknown> };
      await warehouse.runSQL(
         `ALTER TABLE "altered" ALTER COLUMN region SET DATA TYPE VARCHAR COLLATE NOCASE`,
      );
      await fixture.rebind();
   }, 900_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("answers every caller of the altered table as live does, from live", async () => {
      for (const [i, g] of callers.entries()) {
         const got = await fixture.run("m.malloy", query("altered"), g);
         expect(difference(live.get(`altered${i}`)!, got)).toBeUndefined();
         expect("answer" in got && got.answer.servedBy).toBe("live");
      }
   });

   it("answers every caller of the untouched table live too", async () => {
      for (const [i, g] of callers.entries()) {
         const got = await fixture.run("m.malloy", query("kept"), g);
         expect(difference(live.get(`kept${i}`)!, got)).toBeUndefined();
         expect("answer" in got && got.answer.servedBy).toBe("live");
      }
   });
});

/**
 * A collated table elsewhere in a DuckDB warehouse: DuckDB tells no column's
 * collation, so a query on an unrelated database rollup that compares text (its
 * own grouping, or a gate) is answered live. So is one that compares none, since
 * its source is its author's own SQL, which is not read.
 */
const UNRELATED_MODEL = `##! experimental { givens access_modifiers }
given: REGION :: string
given: ROLE :: string
source: orders_raw is ${BIN} extend { primary_key: id }
#(authorize) 'admin' = $ROLE
source: lock_plain is orders_raw extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
#(access_filter) region = $REGION
source: filt_plain is orders_raw extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}
source: orders_ci is ${CI} extend { primary_key: id }
source: open_ci is orders_ci extend {
  #(rollup) grain=["category", "region"]
  measure: total is amount.sum()
}
`;

describe("a collated table elsewhere in the warehouse, and an unrelated database rollup", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const givens = { REGION: "east", ROLE: "admin" };
   const QUERIES = {
      "a grouping by text": {
         malloy:
            "run: lock_plain -> { group_by: category; aggregate: total; order_by: category }",
         servedBy: "live",
      },
      "a gate on text": {
         malloy: "run: filt_plain -> { aggregate: total }",
         servedBy: "live",
      },
      "a number, past a lock": {
         malloy: "run: lock_plain -> { aggregate: total }",
         servedBy: "live",
      },
   };
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({
         env: {},
      }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": UNRELATED_MODEL });
      for (const { malloy } of Object.values(QUERIES)) {
         live.set(malloy, await loader.run("m.malloy", malloy, givens));
      }
      fixture = await loader.bind({ includeRollups: true });
   }, 900_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   for (const [name, { malloy, servedBy }] of Object.entries(QUERIES)) {
      it(`${name}: is answered from ${servedBy}, equal to live`, async () => {
         const got = await fixture.run("m.malloy", malloy, givens);
         expect(difference(live.get(malloy)!, got)).toBeUndefined();
         expect("answer" in got && got.answer.servedBy).toBe(servedBy);
      });
   }
});

/**
 * A warehouse whose session compares strings case-insensitively, configured
 * as an operator would: an environment DuckDB connection whose `setupSQL`
 * sets the collation before the lockdown locks its configuration (the
 * package sandbox takes no `setupSQL`, and refuses a `SET` once locked).
 */
const NOCASE_WAREHOUSE = {
   name: "wh",
   type: "duckdb",
   duckdbConnection: { setupSQL: "SET default_collation = 'nocase'" },
};

/** A model read from {@link NOCASE_WAREHOUSE} instead of the sandbox. */
function onNocaseWarehouse(model: string): string {
   return model.replaceAll("duckdb.sql(", "wh.sql(");
}

/**
 * A comparison that makes a string of something else (a cast, a `pick`)
 * compares under a collation too, though no field it reads is a string: a
 * NOCASE warehouse session changes what it admits. Every caller of a scope or
 * gate written that way, on the served copy and on a rollup, gets live's
 * answer.
 */
const CAST_MODEL = `##! experimental { givens access_modifiers persistence }
given: S :: string
given: CAT :: string
source: rows is duckdb.sql("""SELECT CAST(id AS BIGINT) AS id, CAST(amount AS DOUBLE) AS amount, category, CAST(active AS BOOLEAN) AS active
  FROM (VALUES (1, 10.0, 'A', true), (2, 20.0, 'A', false), (3, 30.0, 'B', true), (4, 5.0, 'B', false)) AS t(id, amount, category, active)""") extend { primary_key: id }
#(materialize) name="m_cast_eq"
source: m_cast_eq is rows extend { where: active::string = $S }
#(materialize) name="m_cast_ne"
source: m_cast_ne is rows extend { where: active::string != $S }
#(access_filter) category = $CAT
#(materialize) name="m_g_cast_eq"
source: m_g_cast_eq is rows extend { where: active::string = $S }
#(materialize) name="m_pick_ne"
source: m_pick_ne is rows extend { where: (pick 'yes' when active else 'no') != $S }
source: r_cast_eq is rows extend {
  where: active::string = $S
  #(rollup) grain=["category", "active"]
  measure: total is amount.sum()
}
source: r_cast_ne is rows extend {
  where: active::string != $S
  #(rollup) grain=["category", "active"]
  measure: total is amount.sum()
}
#(access_filter) category = $CAT
source: r_g_cast_eq is rows extend {
  where: active::string = $S
  #(rollup) grain=["category", "active"]
  measure: total is amount.sum()
}
`;

const CAST_CASES: [string, string][] = [
   ["m_cast_eq", "run: m_cast_eq -> { group_by: id; order_by: id }"],
   ["m_cast_ne", "run: m_cast_ne -> { group_by: id; order_by: id }"],
   ["m_g_cast_eq", "run: m_g_cast_eq -> { group_by: id; order_by: id }"],
   ["m_pick_ne", "run: m_pick_ne -> { group_by: id; order_by: id }"],
   [
      "r_cast_eq",
      "run: r_cast_eq -> { group_by: category; aggregate: total; order_by: category }",
   ],
   [
      "r_cast_ne",
      "run: r_cast_ne -> { group_by: category; aggregate: total; order_by: category }",
   ],
   [
      "r_g_cast_eq",
      "run: r_g_cast_eq -> { group_by: category; aggregate: total; order_by: category }",
   ],
];
const CAST_CALLERS: Record<string, string>[] = [
   { S: "TRUE", CAT: "A" },
   { S: "true", CAT: "A" },
   { S: "YES", CAT: "A" },
];

describe("a comparison that makes a string compares as live does, under a NOCASE warehouse", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({
         // The operator's opt-in to a connection's setupSQL.
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      loader = await loadFixture(
         { "m.malloy": onNocaseWarehouse(CAST_MODEL) },
         { connections: [NOCASE_WAREHOUSE] },
      );
      for (const [name, malloy] of CAST_CASES) {
         for (const [i, g] of CAST_CALLERS.entries()) {
            live.set(`${name}${i}`, await loader.run("m.malloy", malloy, g));
         }
      }
      fixture = await loader.bind({ includeRollups: true });
   }, 900_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   for (const [name, malloy] of CAST_CASES) {
      it(`${name}: every caller gets live's answer`, async () => {
         for (const [i, g] of CAST_CALLERS.entries()) {
            const got = await fixture.run("m.malloy", malloy, g);
            const diff = difference(live.get(`${name}${i}`)!, got);
            expect(diff, `${JSON.stringify(g)}: ${diff}`).toBeUndefined();
         }
      });
   }
});

/**
 * A given compared with a string literal (`$S = 'ADMIN'`, `$S ? 'ADMIN' |
 * 'OWNER'`) compares strings too, though it reads no string field: under a
 * NOCASE warehouse session, `'admin' = 'ADMIN'` holds. The served copy and
 * rollups, gated and not, answer every caller as live does. A lock
 * (`#(authorize) 'admin' = $ROLE`) is decided in Publisher, exactly, never by
 * the warehouse's collation, so a lock-only source stays served.
 */
const ROLE_MODEL = `##! experimental { givens access_modifiers persistence }
given: S :: string
given: G :: number
given: ROLE :: string
source: rows is duckdb.sql("""SELECT CAST(id AS BIGINT) AS id, CAST(amount AS DOUBLE) AS amount, category, CAST(active AS BOOLEAN) AS active, CAST(grp AS BIGINT) AS grp
  FROM (VALUES (1, 10.0, 'A', true, 1), (2, 20.0, 'A', false, 1), (3, 30.0, 'B', true, 0), (4, 5.0, 'B', false, 0)) AS t(id, amount, category, active, grp)""") extend { primary_key: id }
#(materialize) name="m_role"
source: m_role is rows extend { where: $S = 'ADMIN' or active = true }
#(access_filter) grp = $G
#(materialize) name="m_g_role"
source: m_g_role is rows extend { where: $S = 'ADMIN' or active = true }
#(access_filter) grp = $G
#(materialize) name="m_g_in"
source: m_g_in is rows extend { where: ($S ? 'ADMIN' | 'OWNER') or active = true }
source: r_role is rows extend {
  where: $S = 'ADMIN' or active = true
  #(rollup) grain=["category", "active", "grp"]
  measure: total is amount.sum()
}
#(access_filter) grp = $G
source: r_g_role is rows extend {
  where: $S = 'ADMIN' or active = true
  #(rollup) grain=["category", "active", "grp"]
  measure: total is amount.sum()
}
#(access_filter) grp = $G
source: r_g_in is rows extend {
  where: ($S ? 'ADMIN' | 'OWNER') or active = true
  #(rollup) grain=["category", "active", "grp"]
  measure: total is amount.sum()
}
#(authorize) 'admin' = $ROLE
#(materialize) name="m_lock"
source: m_lock is rows extend {}
`;

const sel = (s: string) => `run: ${s} -> { group_by: id; order_by: id }`;
const agg = (s: string) =>
   `run: ${s} -> { group_by: category; aggregate: total; order_by: category }`;
const ROLE_CASES: [string, string][] = [
   ["m_role", sel("m_role")],
   ["m_g_role", sel("m_g_role")],
   ["m_g_in", sel("m_g_in")],
   ["r_role", agg("r_role")],
   ["r_g_role", agg("r_g_role")],
   ["r_g_in", agg("r_g_in")],
   ["m_lock", sel("m_lock")],
];
const ROLE_CALLERS: Record<string, string | number>[] = [
   { S: "admin", G: 1, ROLE: "admin" },
   { S: "ADMIN", G: 0, ROLE: "admin" },
   { S: "admin", G: 0, ROLE: "ADMIN" },
   { S: "owner", G: 1, ROLE: "admin" },
];

describe("a given compared with a string literal compares as live does, under a NOCASE warehouse", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();

   beforeAll(async () => {
      restore = installSettings({
         // The operator's opt-in to a connection's setupSQL.
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      loader = await loadFixture(
         { "m.malloy": onNocaseWarehouse(ROLE_MODEL) },
         { connections: [NOCASE_WAREHOUSE] },
      );
      for (const [name, malloy] of ROLE_CASES) {
         for (const [i, g] of ROLE_CALLERS.entries()) {
            live.set(`${name}${i}`, await loader.run("m.malloy", malloy, g));
         }
      }
      fixture = await loader.bind({ includeRollups: true });
   }, 900_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   for (const [name, malloy] of ROLE_CASES) {
      it(`${name}: every caller gets live's answer`, async () => {
         for (const [i, g] of ROLE_CALLERS.entries()) {
            const got = await fixture.run("m.malloy", malloy, g);
            const diff = difference(live.get(`${name}${i}`)!, got);
            expect(diff, `${JSON.stringify(g)}: ${diff}`).toBeUndefined();
         }
      });
   }

   it("m_lock: a source that is its author's own SQL answers live, though a lock compares no text", async () => {
      const got = await fixture.run("m.malloy", sel("m_lock"), ROLE_CALLERS[0]);
      expect("answer" in got && got.answer.servedBy).toBe("live");
   });
});
