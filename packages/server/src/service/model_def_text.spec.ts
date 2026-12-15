import { describe, expect, it } from "bun:test";
import { stringifyOrUndefined } from "./model";

describe("stringifyOrUndefined", () => {
   it("is JSON.stringify for a value the runtime can write", () => {
      const value = { a: [1, "two", null, { b: true }], c: "d" };
      expect(stringifyOrUndefined(value)).toBe(JSON.stringify(value));
   });

   it("is undefined when the runtime cannot build the text", () => {
      // The error JSON.stringify raises past the string length limit.
      const tooLong = {
         toJSON() {
            throw new RangeError("Invalid string length");
         },
      };
      expect(
         stringifyOrUndefined({ contents: { s: tooLong } }),
      ).toBeUndefined();
   });

   it("throws any other error, as JSON.stringify does", () => {
      expect(() => stringifyOrUndefined({ n: 1n })).toThrow(TypeError);
   });
});
