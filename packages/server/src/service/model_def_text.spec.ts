import { describe, expect, it } from "bun:test";
import { MAX_SERVED_MODEL_DEF_CHARS, stringifyWithin } from "./model";

describe("stringifyWithin", () => {
   it("is JSON.stringify for a value under the limit", () => {
      const value = { a: [1, "two", null, { b: true }], c: "d" };
      expect(stringifyWithin(value, 1_000)).toBe(JSON.stringify(value));
   });

   it("is undefined for a value past the limit", () => {
      expect(stringifyWithin({ a: "x".repeat(100) }, 50)).toBeUndefined();
   });

   it("stops early on a shared base that expands past what a string can hold", () => {
      // A model's shape: one large base held whole inside every source built
      // on it. 40 sources over a 20 MB base serialize to about 800 MB, past
      // the runtime's string limit, where plain JSON.stringify throws
      // RangeError after building most of it.
      const base = {
         fields: Array.from({ length: 20 }, () => "y".repeat(1e6)),
      };
      const contents = Object.fromEntries(
         Array.from({ length: 40 }, (_, i) => [`s${i}`, { base }]),
      );
      const started = performance.now();
      expect(
         stringifyWithin({ contents }, MAX_SERVED_MODEL_DEF_CHARS),
      ).toBeUndefined();
      expect(performance.now() - started).toBeLessThan(2_000);
   });
});
