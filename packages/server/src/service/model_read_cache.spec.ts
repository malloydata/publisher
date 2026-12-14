// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { ModelReadCache, type ModelReadText } from "./model_read_cache";

/** A built text of `n` characters, all in `modelDef`. */
const textOf = (n: number, tag = "x"): ModelReadText => ({
   dataStyles: "",
   modelDef: tag.repeat(n),
   modelInfo: "",
   sourceInfos: undefined,
});

/** A cache with `budget`, and a build that counts its calls. */
function setup(budget: number) {
   const cache = new ModelReadCache(() => budget);
   let builds = 0;
   const build = (n: number, tag?: string) => () => {
      builds += 1;
      return textOf(n, tag);
   };
   return { cache, build, builds: () => builds };
}

describe("the model-read cache", () => {
   it("builds a slot's text once for one key, and answers later reads from it", () => {
      const { cache, build, builds } = setup(1000);
      const slot = {};
      const first = cache.read(slot, "k", build(10));
      const second = cache.read(slot, "k", build(10));
      expect(second).toBe(first);
      expect(builds()).toBe(1);
      expect(cache.hits).toBe(1);
   });

   it("builds again under another key, and keeps only the new text", () => {
      const { cache, build, builds } = setup(1000);
      const slot = {};
      cache.read(slot, "k1", build(10, "a"));
      const again = cache.read(slot, "k2", build(20, "b"));
      expect(again.modelDef).toBe("b".repeat(20));
      expect(builds()).toBe(2);
      expect([cache.size, cache.length]).toEqual([1, 20]);
      // The old key is gone with it.
      cache.read(slot, "k1", build(10, "a"));
      expect(builds()).toBe(3);
   });

   it("keeps each slot apart", () => {
      const { cache, build, builds } = setup(1000);
      const a = {};
      const b = {};
      cache.read(a, "k", build(10, "a"));
      expect(cache.read(b, "k", build(10, "b")).modelDef).toBe("b".repeat(10));
      expect(cache.read(a, "k", build(10, "a")).modelDef).toBe("a".repeat(10));
      expect(builds()).toBe(2);
   });

   it("drops the least recently read slot first when over its budget", () => {
      const { cache, build, builds } = setup(25);
      const [a, b, c] = [{}, {}, {}];
      cache.read(a, "k", build(10));
      cache.read(b, "k", build(10));
      cache.read(a, "k", build(10)); // a is now the most recent
      cache.read(c, "k", build(10)); // over 25: b goes
      expect([cache.size, cache.length]).toEqual([2, 20]);
      expect(builds()).toBe(3);
      cache.read(a, "k", build(10));
      cache.read(c, "k", build(10));
      expect(builds()).toBe(3);
      cache.read(b, "k", build(10));
      expect(builds()).toBe(4);
   });

   it("keeps no text larger than its whole budget, and leaves the rest", () => {
      const { cache, build, builds } = setup(25);
      const [small, large] = [{}, {}];
      cache.read(small, "k", build(10));
      cache.read(large, "k", build(30));
      cache.read(large, "k", build(30));
      expect(builds()).toBe(3);
      expect([cache.size, cache.length]).toEqual([1, 10]);
   });

   it("counts every part of the text against the budget", () => {
      const { cache } = setup(1000);
      cache.read({}, "k", () => ({
         dataStyles: "ab",
         modelDef: "cde",
         modelInfo: "f",
         sourceInfos: ["gh", "ijkl"],
      }));
      expect(cache.length).toBe(12);
   });

   it("keeps nothing at a budget of 0", () => {
      const { cache, build, builds } = setup(0);
      const slot = {};
      cache.read(slot, "k", build(10));
      cache.read(slot, "k", build(10));
      expect(builds()).toBe(2);
      expect(cache.size).toBe(0);
   });
});
