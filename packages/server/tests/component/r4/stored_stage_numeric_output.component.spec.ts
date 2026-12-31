// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A later stage's filter on a number a persisted view's stored stage
 * computed from a string (`l is length(category)`, then `where: l = 5`)
 * reads the stored number, so over a source that compares bytes the query is
 * served from the view's table, equal to live.
 *
 * Over a DuckDB source whose column compares case-insensitively each query
 * whose view groups by the string, or by a value computed from it, answers
 * live: the column may have been altered since the view was built.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   type Answer,
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
   withSwitch,
} from "../../../src/test_helpers/conformance/package_runner";

/** A model each, so a database each: beside a `COLLATE`, text is answered live. */
const model = (
   name: string,
   collate: string,
) => `##! experimental { persistence }
source: ${name} is duckdb.sql("""
  SELECT id, category${collate} AS category FROM (VALUES (1, 'books'),
    (2, 'Toys'), (3, 'apple'), (4, 'toys'), (5, 'zebra'), (6, 'Books'))
    AS t(id, category)
""") extend {
  primary_key: id
  measure: c is count()
  #(materialize) name="ssn_len"
  view: by_len is { group_by: l is length(category); aggregate: c }
  #(materialize) name="ssn_both"
  view: by_both is { group_by: k is category, l is length(category); aggregate: c }
  #(materialize) name="ssn_cat"
  view: by_cat is { group_by: k is category; aggregate: c }
}
`;

interface Case {
   name: string;
   query: string;
   expected: "view" | "live";
}

const NUMBERS: Case[] = [
   {
      name: "an equality filter on a stored length",
      query: "run: raw_nocase -> by_len -> { where: l = 5; select: l, c; order_by: l }",
      expected: "view",
   },
   {
      name: "a range filter on a stored length",
      query: "run: raw_nocase -> by_len -> { where: l > 4; select: l, c; order_by: l }",
      expected: "view",
   },
   {
      name: "an equality filter on a stored length beside a stored string",
      query: "run: raw_nocase -> by_both -> { where: l = 5; select: k, l, c; order_by: c desc, l }",
      expected: "view",
   },
];

const CASES: Case[] = [
   ...NUMBERS.map((c) => ({
      ...c,
      name: `${c.name}, over bytes`,
      query: c.query.replace("raw_nocase", "raw_bytes"),
   })),
   ...NUMBERS.map((c): Case => ({ ...c, expected: "live" })),
   // A stored case-insensitive string grouped again: its source's collation
   // decides, as before.
   {
      name: "an equality filter on a stored length, grouping a stored string",
      query: "run: raw_nocase -> by_both -> { where: l = 5; group_by: k; aggregate: s is c.sum(); order_by: s desc, k }",
      expected: "live",
   },
   // A stored string compared by order: its source's collation decides.
   {
      name: "a range filter on a stored case-insensitive string",
      query: "run: raw_nocase -> by_cat -> { where: k > 'c'; select: k, c; order_by: c desc }",
      expected: "live",
   },
   // A number computed from the stored string when the table is read, then
   // compared: the stage that computes it is followed, as live computes it.
   {
      name: "a length computed from a stored string at read time",
      query: "run: raw_nocase -> by_cat -> { where: length(k) = 4; select: k, c; order_by: c desc }",
      expected: "live",
   },
   {
      name: "a later stage's length of a stored string, filtered one stage on",
      query: "run: raw_nocase -> by_cat -> { group_by: n is length(k); aggregate: s is c.sum() } -> { where: n = 4; select: n, s }",
      expected: "live",
   },
];

/**
 * Every value as a string, so a served row equals a live one only as text,
 * and the rows as a sorted multiset: rows tied on the cases' `order_by`
 * (`apple` and `zebra` share `c` and `l`) may come back in either order.
 */
const asText = (a: Answer) =>
   a.rows
      .map((r) =>
         JSON.stringify(
            Object.fromEntries(
               Object.entries(r).map(([k, v]) => [k, String(v)]),
            ),
         ),
      )
      .sort();

describe("a later stage's filter on a number a stored stage computed from a string", () => {
   let restore: (() => void) | undefined;
   // Each package's latest disposer: a bind returns one in place of the load's.
   const disposers = new Map<string, () => Promise<void>>();
   const live = new Map<string, Answer>();
   const served = new Map<string, Answer>();

   beforeAll(async () => {
      restore = withSwitch();
      await freshLoadPool();
      const answer = async (c: Case, run: LoadedFixture["run"]) => {
         const outcome = await run("m.malloy", c.query);
         if ("error" in outcome) throw new Error(`${c.name}: ${outcome.error}`);
         return outcome.answer;
      };
      for (const [name, collate] of [
         ["raw_bytes", ""],
         ["raw_nocase", " COLLATE NOCASE"],
      ] as const) {
         const cases = CASES.filter((c) => c.query.includes(name));
         const loaded = await loadFixture({ "m.malloy": model(name, collate) });
         disposers.set(name, loaded.dispose);
         for (const c of cases) live.set(c.name, await answer(c, loaded.run));
         const fixture = await loaded.bind();
         disposers.set(name, fixture.dispose);
         expect(fixture.buildErrors).toEqual({});
         for (const c of cases) {
            served.set(c.name, await answer(c, fixture.run));
         }
      }
   }, 120_000);

   afterAll(async () => {
      for (const dispose of disposers.values()) await dispose();
      restore?.();
      await freshLoadPool();
   });

   for (const c of CASES) {
      it(`${c.name}: ${c.expected === "view" ? "served from the view's table" : "answers live"}, equal to live`, () => {
         const before = live.get(c.name)!;
         const after = served.get(c.name)!;
         expect(before.servedBy).toBe("live");
         expect(before.rows.length).toBeGreaterThan(0);
         expect(asText(after)).toEqual(asText(before));
         expect(
            { servedBy: after.servedBy, skip: after.servedSkip?.detail },
            c.name,
         ).toMatchObject({ servedBy: c.expected });
      });
   }
});
