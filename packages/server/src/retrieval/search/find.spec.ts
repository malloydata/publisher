// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildPerSourceIndexFixture,
   type PerSourceIndexFixture,
} from "../../test_helpers/per_source_index_fixture";
import { embedText } from "../../test_helpers/get_context_llm_harness";
import {
   fuseByRank,
   HITS_PER_TARGET,
   KINDS_BY_TARGET,
   search,
   type Target,
} from "./find";
import { toUnit } from "../index/vectors";
import type { CatalogNode } from "../model/catalog";

let f: PerSourceIndexFixture;
beforeAll(async () => {
   f = await buildPerSourceIndexFixture();
});
afterAll(async () => f.close());

const target = (index: number, type: Target["type"], text: string): Target => ({
   index,
   type,
   text,
   kinds: KINDS_BY_TARGET[type],
});

const queriesOf = (targets: Target[]) =>
   targets.map((t) => ({ target: t, vector: toUnit(embedText(t.text)) }));

const run = (
   targets: Target[],
   allow: (n: CatalogNode) => boolean = () => true,
) =>
   search({
      index: f.index,
      queries: queriesOf(targets),
      values: true,
      valueMeaning: false,
      allow,
   });

const top = (r: ReturnType<typeof run>[number], n: number) =>
   r.candidates.slice(0, n).map((c) => c.key);

describe("reciprocal rank fusion", () => {
   it("adds 1 / (60 + rank) per list and breaks ties by key", () => {
      const fused = fuseByRank([["a", "b"], ["b", "c"], []]);
      expect(
         fused.map((x) => [x.key, Number(x.score.toFixed(6)), x.ranks]),
      ).toEqual([
         ["b", Number((1 / 62 + 1 / 61).toFixed(6)), [2, 1, 0]],
         ["a", Number((1 / 61).toFixed(6)), [1, 0, 0]],
         ["c", Number((1 / 62).toFixed(6)), [0, 2, 0]],
      ]);
   });
});

describe("find", () => {
   it("searches only joins for a join target, the one its text names first", () => {
      const [r] = run([target(0, "join", "origin airport of the flight")]);
      expect(r.candidates.length).toBeGreaterThan(1);
      expect(r.candidates.every((c) => c.key.startsWith("join:"))).toBe(true);
      expect(r.candidates[0].key).toBe("join:flights@travel.malloy:origin");
   });

   it("nominates an untagged dimension for a value target by a word its doc holds, with no value matched", () => {
      // is_fulfilled has no #(index) and no stored value; its doc says the
      // order "has shipped". A value its doc names is found this way only.
      const [r] = run([target(0, "dimensional_value", "shipped")]);
      const hit = r.candidates.find(
         (c) => c.key === "dimension:orders@shop.malloy:is_fulfilled",
      );
      expect(hit).toBeDefined();
      expect(hit!.ranks.keyword).toBeDefined();
      expect(hit!.values).toBeUndefined();
   });

   it("finds all four start dates, which the index cannot rank apart", () => {
      const [r] = run([target(1, "dimension", "start date")]);
      // None has a doc, so each one's keyphrase is "start date" and its
      // keywords are its name: a tie. The
      // judge, which sees each source, tells them apart.
      expect(new Set(top(r, 4))).toEqual(
         new Set([
            "dimension:flights@travel.malloy:start_date",
            "dimension:races@reports.malloy:start_date",
            "dimension:orders@shop.malloy:start_date",
            "dimension:orders_public@shop.malloy:start_date",
         ]),
      );
      expect(r.candidates.length).toBe(30);
      expect(r.candidates[0].ranks).toEqual({ close: 1, keyword: 1 });
   });

   it("searches a value only for a dimensional_value target, never inside a dimension's text", () => {
      const [dim, value] = run([
         target(0, "dimension", "flights to Mile High"),
         target(1, "dimensional_value", "Mile High"),
      ]);
      expect(dim.valuePhrases).toEqual([]);
      expect(dim.lists.value).toBe(0);
      expect(dim.candidates.some((c) => c.ranks.value)).toBe(false);
      expect(value.valuePhrases).toEqual(["Mile High"]);
   });

   it("adds a meaning list for value phrases when given their vectors", () => {
      const meaningRun = (t: Target) =>
         search({
            index: f.index,
            queries: queriesOf([t]),
            valueMeaning: true,
            values: true,
            allow: () => true,
         })[0];
      const r = meaningRun(target(3, "dimensional_value", "Denver"));
      // The target's text is its own phrase; its vector is the query's.
      expect(r.meaningPhrases).toEqual(["Denver"]);
      // The stub embedder puts "Denver International (DIA)" at 0.58 from
      // "Denver": above the floor, but more than the margin below 1.
      expect(r.lists).toEqual({
         close: 0,
         keyword: 0,
         value: 2,
         valueMeaning: 1,
      });
      expect(r.candidates[0]).toMatchObject({
         key: "dimension:cities@travel.malloy:city",
         ranks: { value: 1, valueMeaning: 1 },
         valueMeaningScore: 1,
      });
      expect(r.candidates[0].score).toBeCloseTo(2 / 61, 10);
      // A dimension target asks the value index nothing.
      const plain = meaningRun(target(4, "dimension", "flights to Denver"));
      expect(plain.meaningPhrases).toEqual([]);
      expect(plain.lists.valueMeaning).toBe(0);
   });

   it("answers a dimensional_value target from values and keywords only", () => {
      const [r] = run([target(3, "dimensional_value", "Denver")]);
      expect(r.lists).toEqual({
         close: 0,
         keyword: 0,
         value: 2,
         valueMeaning: 0,
      });
      expect(top(r, 2)).toEqual([
         "dimension:cities@travel.malloy:city",
         "dimension:flights@travel.malloy:arrives_at",
      ]);
   });

   it("keeps a source imported into two files as one candidate", () => {
      const [r] = run([target(4, "measure", "total sales")]);
      const ids = r.candidates.map((c) => f.index.catalog.nodes.get(c.key)!.id);
      expect(ids.filter((id) => id === "measure:orders:sales")).toHaveLength(1);
      expect(new Set(ids).size).toBe(ids.length);
   });

   it("cuts at N and stays inside the scope", () => {
      const [r] = run(
         [target(1, "dimension", "start date")],
         (n) => n.source === "races",
      );
      expect(top(r, 2)).toEqual([
         "dimension:races@reports.malloy:start_date",
         "dimension:races@reports.malloy:city",
      ]);
      expect(r.candidates.every((c) => c.key.includes(":races@"))).toBe(true);
      const [all] = run([target(1, "dimension", "date")]);
      expect(all.candidates.length).toBeLessThanOrEqual(HITS_PER_TARGET);
   });

   it("ranks by keyword alone with no embedding provider", () => {
      const [r] = search({
         index: f.index,
         queries: [{ target: target(0, "measure", "number of flights") }],
         values: true,
         valueMeaning: false,
         allow: () => true,
      });
      expect(r.lists.close).toBe(0);
      expect(top(r, 1)).toEqual(["measure:flights@travel.malloy:flight_count"]);
   });
});

describe("find: a source target", () => {
   const MODEL = `
#(doc) One row per order placed in the web shop, with its amount.
source: orders is duckdb.sql("select 1 as id, 10.0 as amount") extend {
  measure: order_total is amount.sum()
}
source: logbook is duckdb.sql("select 1 as id, 5.0 as km") extend {
  #(doc) Kilometres each athlete ran in a training session.
  measure: training_distance is km.sum()
}
`;

   it("finds a source whose own doc is silent by the fields it holds, of any kind", async () => {
      const g = await buildPerSourceIndexFixture(undefined, {
         "m.malloy": MODEL,
      });
      try {
         const t = target(0, "source", "athlete training sessions");
         const [r] = search({
            index: g.index,
            queries: queriesOf([t]),
            values: true,
            valueMeaning: false,
            allow: () => true,
         });
         // Every hit is a source, scored by its best row: logbook's by its
         // measure's doc.
         expect(
            r.candidates.map((c) => g.index.catalog.nodes.get(c.key)!.kind),
         ).toEqual(["source", "source"]);
         expect(g.index.catalog.nodes.get(r.candidates[0].key)!.name).toBe(
            "logbook",
         );
         expect(r.candidates[0].ranks.close).toBe(1);
         expect(r.candidates[0].facet).toStartWith(
            "measure:logbook:training_distance#",
         );
      } finally {
         await g.close();
      }
   });
});

describe("find: a dimension target's example values", () => {
   it("searches each example as a value, so the dimension holding one ranks on the value list, each value naming its example", () => {
      const plain = target(0, "dimension", "where the flight lands");
      const withExamples: Target = {
         ...plain,
         exampleValues: ["Denver", "Chicago"],
      };
      const [before] = run([plain]);
      const [after] = run([withExamples]);
      const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
      expect(before.valuePhrases).toEqual([]);
      expect(before.candidates.find((c) => c.key === ARRIVES)?.values).toBe(
         undefined,
      );
      expect(after.valuePhrases).toEqual(["Denver", "Chicago"]);
      const hit = after.candidates.find((c) => c.key === ARRIVES)!;
      expect(hit.ranks.value).toBeGreaterThan(0);
      expect(hit.values!.map((v) => [v.value, v.phrase]).sort()).toEqual([
         ["Chicago O'Hare (ORD)", "Chicago"],
         ["Denver International (DIA)", "Denver"],
      ]);
   });
});
