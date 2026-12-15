import { describe, expect, it } from "bun:test";
import { stringifyWithin } from "./model";

describe("stringifyWithin", () => {
   it("is JSON.stringify for a value under the limit", () => {
      const value = { a: [1, "two", null, { b: true }], c: "d" };
      expect(stringifyWithin(value, 1_000)).toBe(JSON.stringify(value));
   });

   it("is undefined for a value past the limit", () => {
      expect(stringifyWithin({ a: "x".repeat(100) }, 50)).toBeUndefined();
   });

   it("is undefined when escaping takes the text past the limit", () => {
      // 40 quotes count as 40 characters but serialize to 80.
      const value = { a: '"'.repeat(40) };
      expect(JSON.stringify(value).length).toBeGreaterThan(60);
      expect(stringifyWithin(value, 60)).toBeUndefined();
   });

   it("stops at the limit, without reading the rest of the value", () => {
      // A model's shape: one base held whole inside every source built on
      // it. The serializer must stop inside the sources past the limit,
      // never reaching the last one.
      const base = {
         fields: Array.from({ length: 10 }, () => "y".repeat(100)),
      };
      let reachedLast = false;
      const contents: Record<string, unknown> = Object.fromEntries(
         Array.from({ length: 40 }, (_, i) => [`s${i}`, { base }]),
      );
      contents.last = {
         get probe() {
            reachedLast = true;
            return 1;
         },
      };
      expect(JSON.stringify({ contents }).length).toBeGreaterThan(5_000);
      reachedLast = false;
      expect(stringifyWithin({ contents }, 5_000)).toBeUndefined();
      expect(reachedLast).toBe(false);
   });
});
