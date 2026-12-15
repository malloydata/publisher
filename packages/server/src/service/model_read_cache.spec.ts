// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   MODEL_READ_IDLE_MS,
   ModelReadCache,
   ModelReadSlot,
   type ModelReadText,
} from "./model_read_cache";

/** A built text of `n` characters, all in `modelDef`. */
const textOf = (n: number, tag = "x"): ModelReadText => ({
   dataStyles: "",
   modelDef: tag.repeat(n),
   modelInfo: "",
   sourceInfos: undefined,
});

/** A cache with `budget` per environment, and a build that counts its calls. */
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
      const slot = new ModelReadSlot();
      const first = cache.read(slot, "e", "k", build(10));
      const second = cache.read(slot, "e", "k", build(10));
      expect(second).toBe(first);
      expect(builds()).toBe(1);
      expect(cache.hits).toBe(1);
      cache.dropAll();
   });

   it("keeps the text on the slot, frozen", () => {
      const { cache } = setup(1000);
      const slot = new ModelReadSlot();
      const text = cache.read(slot, "e", "k", () => ({
         ...textOf(3),
         sourceInfos: ["a"],
      }));
      expect(slot.kept?.text).toBe(text);
      expect(Object.isFrozen(text)).toBe(true);
      expect(Object.isFrozen(text.sourceInfos)).toBe(true);
      cache.dropAll();
   });

   it("builds again under another key, and keeps only the new text", () => {
      const { cache, build, builds } = setup(1000);
      const slot = new ModelReadSlot();
      cache.read(slot, "e", "k1", build(10, "a"));
      const again = cache.read(slot, "e", "k2", build(20, "b"));
      expect(again.modelDef).toBe("b".repeat(20));
      expect([cache.size, cache.lengthOf("e")]).toEqual([1, 20]);
      cache.read(slot, "e", "k1", build(10, "a"));
      expect(builds()).toBe(3);
      cache.dropAll();
   });

   it("drops an environment's least recently read text first when over its budget", () => {
      const { cache, build, builds } = setup(25);
      const [a, b, c] = [
         new ModelReadSlot(),
         new ModelReadSlot(),
         new ModelReadSlot(),
      ];
      cache.read(a, "e", "k", build(10));
      cache.read(b, "e", "k", build(10));
      cache.read(a, "e", "k", build(10)); // a is now the most recent
      cache.read(c, "e", "k", build(10)); // over 25: b goes
      expect([cache.size, cache.lengthOf("e")]).toEqual([2, 20]);
      expect(b.kept).toBeUndefined();
      cache.read(a, "e", "k", build(10));
      cache.read(c, "e", "k", build(10));
      expect(builds()).toBe(3);
      cache.dropAll();
   });

   it("never drops one environment's text for another's reads", () => {
      const { cache, build } = setup(25);
      const mine = [new ModelReadSlot(), new ModelReadSlot()];
      const theirs = [
         new ModelReadSlot(),
         new ModelReadSlot(),
         new ModelReadSlot(),
      ];
      for (const slot of mine) cache.read(slot, "mine", "k", build(10));
      for (const slot of theirs) cache.read(slot, "theirs", "k", build(10));
      expect(mine.every((slot) => slot.kept !== undefined)).toBe(true);
      expect([cache.lengthOf("mine"), cache.lengthOf("theirs")]).toEqual([
         20, 20,
      ]);
      cache.dropAll();
   });

   it("keeps no text larger than its whole budget, and leaves the rest", () => {
      const { cache, build, builds } = setup(25);
      const [small, large] = [new ModelReadSlot(), new ModelReadSlot()];
      cache.read(small, "e", "k", build(10));
      cache.read(large, "e", "k", build(30));
      cache.read(large, "e", "k", build(30));
      expect(builds()).toBe(3);
      expect([cache.size, cache.lengthOf("e")]).toEqual([1, 10]);
      cache.dropAll();
   });

   it("counts every part of the text against the budget, in the bytes it takes", () => {
      const { cache } = setup(1000);
      cache.read(new ModelReadSlot(), "e", "k", () => ({
         dataStyles: "ab",
         modelDef: "cde",
         modelInfo: "f",
         sourceInfos: ["gh", "ijkl"],
      }));
      expect(cache.lengthOf("e")).toBe(12);
      // A string with a character beyond Latin-1 is held at two bytes a
      // character; one made only of Latin-1 characters (é included) at one.
      cache.read(new ModelReadSlot(), "f", "k", () => ({
         dataStyles: "é",
         modelDef: "名前",
         modelInfo: "",
         sourceInfos: undefined,
      }));
      expect(cache.lengthOf("f")).toBe(1 + 4);
      cache.dropAll();
   });

   it("builds and serves but keeps nothing while under memory pressure, and keeps again after", () => {
      let pressed = true;
      const cache = new ModelReadCache(
         () => 1000,
         () => pressed,
      );
      let builds = 0;
      const build = () => {
         builds += 1;
         return textOf(10);
      };
      const slot = new ModelReadSlot();
      expect(cache.read(slot, "e", "k", build).modelDef).toBe("x".repeat(10));
      cache.read(slot, "e", "k", build);
      expect([builds, cache.size]).toEqual([2, 0]);
      pressed = false;
      cache.read(slot, "e", "k", build);
      cache.read(slot, "e", "k", build);
      expect([builds, cache.size]).toEqual([3, 1]);
      cache.dropAll();
   });

   it("keeps nothing at a budget of 0", () => {
      const { cache, build, builds } = setup(0);
      const slot = new ModelReadSlot();
      cache.read(slot, "e", "k", build(10));
      cache.read(slot, "e", "k", build(10));
      expect(builds()).toBe(2);
      expect(cache.size).toBe(0);
   });

   it("drops text no read has used for the idle time, and keeps text read since", () => {
      const { cache, build } = setup(1000);
      const [idle, used] = [new ModelReadSlot(), new ModelReadSlot()];
      cache.read(idle, "e", "k", build(10), 0);
      cache.read(used, "e", "k", build(10), 0);
      cache.read(used, "e", "k", build(10), MODEL_READ_IDLE_MS - 1);
      expect(cache.dropIdle(MODEL_READ_IDLE_MS)).toBe(1);
      expect(idle.kept).toBeUndefined();
      expect(used.kept).toBeDefined();
      expect(cache.lengthOf("e")).toBe(10);
      cache.dropAll();
   });

   it("drops everything it keeps, in every environment, and says how much", () => {
      const { cache, build } = setup(1000);
      const slots = [
         new ModelReadSlot(),
         new ModelReadSlot(),
         new ModelReadSlot(),
      ];
      cache.read(slots[0], "a", "k", build(10));
      cache.read(slots[1], "a", "k", build(10));
      cache.read(slots[2], "b", "k", build(10));
      expect(cache.dropAll()).toBe(3);
      expect(slots.every((slot) => slot.kept === undefined)).toBe(true);
      expect([cache.size, cache.lengthOf("a"), cache.lengthOf("b")]).toEqual([
         0, 0, 0,
      ]);
   });

   it("throws on a hit that differs from the text built now, when told to check", () => {
      const { cache } = setup(1000);
      cache.setVerifyForTesting(true);
      const slot = new ModelReadSlot();
      let tag = "a";
      cache.read(slot, "e", "k", () => textOf(3, tag));
      expect(cache.read(slot, "e", "k", () => textOf(3, tag)).modelDef).toBe(
         "aaa",
      );
      tag = "b";
      expect(() => cache.read(slot, "e", "k", () => textOf(3, tag))).toThrow(
         "the key leaves out something the text depends on",
      );
      cache.dropAll();
   });
});
