// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import { KeywordIndex, terms } from "./keyword";

type Entry = { key: string; text: string };

/** BM25 as its definition reads, one document at a time. */
function byDefinition(
   entries: Entry[],
   query: string,
   allow: (key: string) => boolean,
) {
   const docs = entries.map(({ key, text }) => ({ key, words: terms(text) }));
   const count = (words: string[], t: string) =>
      words.filter((w) => w === t).length;
   const avg =
      docs.reduce((sum, d) => sum + d.words.length, 0) / (docs.length || 1);
   const asked = [...new Set(terms(query))].map((t) => {
      const df = docs.filter((d) => d.words.includes(t)).length;
      return {
         t,
         idf: Math.log(1 + (docs.length - df + 0.5) / (df + 0.5)),
      };
   });
   return docs
      .filter((d) => allow(d.key))
      .map(({ key, words }) => {
         let score = 0;
         for (const { t, idf } of asked) {
            const f = count(words, t);
            if (f === 0) continue;
            const norm = 1 - 0.75 + 0.75 * (avg > 0 ? words.length / avg : 1);
            score += idf * ((f * (1.2 + 1)) / (f + 1.2 * norm));
         }
         return { key, score };
      })
      .filter((hit) => hit.score > 0)
      .sort((a, b) => b.score - a.score || (a.key < b.key ? -1 : 1));
}

const WORDS = (
   "order orders cust_id totalSales shipped running status region the revenue " +
   "2024 constructor __proto__ toString größe prix_été 売上 заказ 🙂 - , ''"
).split(" ");

/** Numbers below `n`, the same ones on every run. */
function dice(seed: number): (n: number) => number {
   let state = seed;
   return (n) => {
      state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
      return Math.floor((state / 0x80000000) * n);
   };
}

describe("KeywordIndex", () => {
   it("gives the hits, scores and order of BM25 on random texts", () => {
      const roll = dice(7);
      // Repeated words, and none at all.
      const text = (most: number) =>
         Array.from(
            { length: roll(most) },
            () => WORDS[roll(WORDS.length)],
         ).join(" ");
      let hits = 0;
      for (let round = 0; round < 60; round++) {
         const entries = Array.from({ length: roll(80) }, (_, i) => ({
            key: `k${(i * 37) % 101}`,
            text: text(14),
         }));
         const index = new KeywordIndex(entries);
         expect(index.size).toBe(entries.length);
         for (let asked = 0; asked < 10; asked++) {
            const query = text(6);
            const left = roll(4);
            const allow = (key: string) => key.length % 4 !== left;
            const found = index.search(query, allow);
            expect(found).toEqual(byDefinition(entries, query, allow));
            hits += found.length;
         }
      }
      expect(hits).toBeGreaterThan(1000);
   });

   it("finds nothing in no documents, and nothing for no words", () => {
      expect(new KeywordIndex([]).search("order", () => true)).toEqual([]);
      const index = new KeywordIndex([{ key: "a", text: "orders" }]);
      expect(index.search("the 売上", () => true)).toEqual([]);
      expect(index.search("order", () => true).map((h) => h.key)).toEqual([
         "a",
      ]);
   });
});
