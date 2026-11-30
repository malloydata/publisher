// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A number given the destination would read as a double, compared with an
 * exact stored number column, through the real package path (plan, bind,
 * router, `govern()`), on DuckDB alone.
 *
 * The destination reads an integer literal exactly and every other form (a
 * point, an exponent) as a double, and an exact column compared with a double
 * is compared as one (domain/number_given_literal.ts). So a `storage=` table
 * whose gate, or whose `where:`, compares an exact column with such a given
 * is not read: the query answers live. An integer given is still served from
 * the table. Every caller gets live's rows either way.
 *
 * The rule's other proof runs on a real Postgres warehouse
 * (storage_gate_exactness_postgres.integration.spec.ts), which pull requests
 * do not run; this one does.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   LAKE,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const MODEL = `##! experimental { givens persistence access_modifiers composite_sources }
given: ACCT :: number
source: accounts is duckdb.sql("""
  SELECT CAST(id AS BIGINT) AS id, CAST(acct AS DECIMAL(20,0)) AS acct, region
  FROM (VALUES
    (1, '7', 'east'),
    (2, '7', 'east'),
    (3, '8', 'west'),
    (4, '9007199254740992', 'north'),
    (5, '9007199254740993', 'south')
  ) AS t(id, acct, region)
""") extend { primary_key: id }

// A gate on the stored source itself, kept past its own gate.
#(access_filter) acct = $ACCT
#(materialize) name="acct_gated" storage="${LAKE}"
source: acct_gated is accounts -> { where: id > -1; select: * }

// An ungated stored base, scoped when read by a where: that reads the given.
#(materialize) name="acct_open" storage="${LAKE}"
source: acct_open is accounts -> { where: id > -2; select: * }
source: acct_scoped is acct_open extend { where: acct = $ACCT }
`;

const SOURCES = ["acct_gated", "acct_scoped"];

/** Each caller's ACCT, and whether the destination reads it exactly. */
const CALLERS: Record<string, { ACCT: unknown; exact: boolean }> = {
   "an integer": { ACCT: 7, exact: true },
   "an integer, as text": { ACCT: "8", exact: true },
   "a 64-bit integer, as text": { ACCT: "9007199254740993", exact: true },
   "a fraction": { ACCT: 7.5, exact: false },
   "an integer written with a point, as text": { ACCT: "7.0", exact: false },
   "an exponent, as text": { ACCT: "9.007199254740993e15", exact: false },
};

const query = (source: string) =>
   `run: ${source} -> { group_by: region; aggregate: c is count(); order_by: region }`;

describe("a number given read as a double is never compared on a stored exact column", () => {
   let restore: () => void;
   let loader: Awaited<ReturnType<typeof loadFixture>>;
   let fixture: LoadedFixture;
   const live = new Map<string, Outcome>();
   const served = new Map<string, Outcome>();
   const key = (source: string, caller: string) => `${source}\u0000${caller}`;
   const givens = (caller: string) =>
      ({ ACCT: CALLERS[caller].ACCT }) as Record<string, string>;

   beforeAll(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      loader = await loadFixture({ "m.malloy": MODEL });
      for (const source of SOURCES) {
         for (const caller of Object.keys(CALLERS)) {
            live.set(
               key(source, caller),
               await loader.run("m.malloy", query(source), givens(caller)),
            );
         }
      }
      fixture = await loader.bind();
      for (const source of SOURCES) {
         for (const caller of Object.keys(CALLERS)) {
            served.set(
               key(source, caller),
               await fixture.run("m.malloy", query(source), givens(caller)),
            );
         }
      }
   }, 600_000);

   afterAll(async () => {
      await fixture?.dispose();
      await loader?.dispose().catch(() => {});
      restore?.();
      await freshLoadPool();
   });

   it("builds both tables", () => {
      expect(fixture.buildErrors).toEqual({});
      const built = fixture.built.map((b) => `${b.name}:${b.tier}`);
      expect(built).toContain("acct_gated:storage");
      expect(built).toContain("acct_open:storage");
   });

   for (const source of SOURCES) {
      for (const [caller, { exact }] of Object.entries(CALLERS)) {
         it(`${source}, ${caller}: answers live's rows from ${exact ? "the table" : "live"}`, () => {
            const want = live.get(key(source, caller))!;
            const got = served.get(key(source, caller))!;
            expect("answer" in want, JSON.stringify(want)).toBe(true);
            expect("answer" in got, JSON.stringify(got)).toBe(true);
            if (!("answer" in want) || !("answer" in got)) return;
            expect(
               rowDifference(want.answer.rows, got.answer.rows),
            ).toBeUndefined();
            if (exact) {
               expect(got.answer.servedBy).not.toBe("live");
            } else {
               expect(got.answer.servedBy).toBe("live");
            }
         });
      }
   }
});
