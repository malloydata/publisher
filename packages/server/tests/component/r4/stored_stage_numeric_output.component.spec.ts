// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A later stage's filter on a number a persisted view's stored stage
 * computed from a string (`l is length(category)`, then `where: l = 5`)
 * reads the stored number: its table holds the value, so the source's
 * string collation decides nothing when the table is read, and the query is
 * served from the view's table, equal to live.
 *
 * Before the fix the result walk followed `l` back across the stored stage
 * into `length(category)` and read `category` as ordered; over a source
 * whose column compares case-insensitively, that sent the query live for no
 * reason.
 *
 * Still judged: a later stage's grouping or comparison of a stored string,
 * and a later stage's value computed, when the table is read, from a stored
 * string. Over the case-insensitive source each stays live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   type Answer,
   freshLoadPool,
   loadFixture,
   type LoadedFixture,
   withSwitch,
} from "../../../src/test_helpers/conformance/package_runner";

const MODEL = `##! experimental { persistence }
source: raw_nocase is duckdb.sql("""
  SELECT id, category COLLATE NOCASE AS category FROM (VALUES (1, 'books'),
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

const CASES: Case[] = [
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
   let fixture: LoadedFixture | undefined;
   // The loaded package's own disposer, kept until the bind returns one, so
   // a setup query that throws still cleans up its connections and directory.
   let disposeLoaded: (() => Promise<void>) | undefined;
   const live = new Map<string, Answer>();
   const served = new Map<string, Answer>();

   beforeAll(async () => {
      restore = withSwitch();
      await freshLoadPool();
      const loaded = await loadFixture({ "m.malloy": MODEL });
      disposeLoaded = loaded.dispose;
      const answer = async (c: Case, run: LoadedFixture["run"]) => {
         const outcome = await run("m.malloy", c.query);
         if ("error" in outcome) throw new Error(`${c.name}: ${outcome.error}`);
         return outcome.answer;
      };
      for (const c of CASES) live.set(c.name, await answer(c, loaded.run));
      fixture = await loaded.bind();
      expect(fixture.buildErrors).toEqual({});
      for (const c of CASES) served.set(c.name, await answer(c, fixture.run));
   }, 120_000);

   afterAll(async () => {
      if (fixture) await fixture.dispose();
      else await disposeLoaded?.();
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
