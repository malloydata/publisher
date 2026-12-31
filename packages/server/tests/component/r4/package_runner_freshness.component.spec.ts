// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package runner's build (package_runner.ts, `buildAll`) stamps each
 * table's anchor on its manifest entry as a run does (freshness_stamp.ts),
 * and the bind holds it to its declarations alone, so a fixture's table
 * lapses past its window and a freshness probe through the runner answers
 * as a server would: past the window, `fallback="live"` answers live and
 * `fallback="refuse"` keeps the table; a table that declares no window
 * never lapses.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import {
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";

const MODEL = `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT * FROM (VALUES ('a', 1.0), ('a', 2.0), ('b', 4.0)) AS t(cat, amt)
""")

#(materialize) name="db_live" freshness.window="1h" freshness.fallback="live"
source: db_live is raw -> { group_by: cat; aggregate: total is amt.sum() }

#(materialize) name="db_ok" freshness.window="1h" freshness.fallback="refuse"
source: db_ok is raw -> { group_by: cat; aggregate: total is amt.sum() }

#(materialize) name="mz_live" freshness.window="1h" freshness.fallback="live"
source: mz_live is raw -> {
  group_by: cat
  aggregate: total is amt.sum(), n is count()
}

#(materialize) name="plain"
source: plain is raw -> { group_by: cat; aggregate: total is amt.sum() }
`;

const SOURCES = ["db_live", "db_ok", "mz_live", "plain"] as const;
const query = (s: string) =>
   `run: ${s} -> { group_by: cat; aggregate: t is total.sum(); order_by: cat }`;

function servedBy(o: Outcome): string {
   if ("error" in o) throw new Error(o.error);
   return o.answer.servedBy;
}

describe("the package runner stamps declared freshness", () => {
   let fixture: LoadedFixture;
   let builtBefore: number;
   let builtAfter: number;

   beforeAll(async () => {
      await freshLoadPool();
      const loader = await loadFixture({ "m.malloy": MODEL });
      builtBefore = Date.now();
      fixture = await loader.bind();
      builtAfter = Date.now();
      expect(fixture.buildErrors).toEqual({});
   });

   afterAll(async () => {
      setSystemTime();
      await fixture?.dispose();
      await freshLoadPool();
   });

   it("stamps every entry with its anchor alone, whatever its table declares", () => {
      const byName = Object.fromEntries(
         Object.values(fixture.database).map((e) => [e.tableName, e]),
      );
      for (const key of ["freshnessWindowSeconds", "freshnessFallback"]) {
         expect(byName.db_ok).not.toHaveProperty(key);
      }
      const anchor = Date.parse(String(byName.db_ok.dataAsOf));
      expect(anchor).toBeGreaterThanOrEqual(builtBefore - 1000);
      expect(anchor).toBeLessThanOrEqual(builtAfter);
      expect(byName.plain).toBeDefined();
      // Every database entry carries the start of the run that built it.
      expect(Date.parse(String(byName.plain.dataAsOf))).toBe(anchor);
      for (const key of ["freshnessWindowSeconds", "freshnessFallback"]) {
         expect(byName.plain).not.toHaveProperty(key);
      }
   });

   it("answers every source from its table inside its window, and lapses each past it as its fallback says", async () => {
      for (const s of SOURCES) {
         expect({
            s,
            by: servedBy(await fixture.run("m.malloy", query(s))),
         }).toEqual({
            s,
            by: "materialized",
         });
      }
      // Past the window (1h), within the bound (2h): every table serves.
      setSystemTime(new Date(builtAfter + 1.5 * 3600_000));
      const within: Record<string, string> = {};
      for (const s of SOURCES) {
         within[s] = servedBy(await fixture.run("m.malloy", query(s)));
      }
      expect(within).toEqual({
         db_live: "materialized",
         db_ok: "materialized",
         mz_live: "materialized",
         plain: "materialized",
      });
      // Past the bound: live answers live, refuse refuses.
      setSystemTime(new Date(builtAfter + 2 * 3600_000 + 60_000));
      const past: Record<string, string> = {};
      for (const s of SOURCES) {
         const o = await fixture.run("m.malloy", query(s));
         past[s] =
            "error" in o
               ? /past its freshness bound/.test(o.error)
                  ? "refused"
                  : o.error
               : o.answer.servedBy;
      }
      expect(past).toEqual({
         db_live: "live",
         db_ok: "refused",
         mz_live: "live",
         plain: "materialized",
      });
   });
});
