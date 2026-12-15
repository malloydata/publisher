import { describe, expect, it } from "bun:test";
import { importsOf } from "./useModelSources";

describe("importsOf", () => {
   it("reads the model's imports list", () => {
      expect(importsOf({ imports: ["base.malloy"] })).toBe(true);
      expect(importsOf({ imports: [] })).toBe(false);
   });

   it("prefers the imports list to modelDef", () => {
      const modelDef = JSON.stringify({ imports: [{ importURL: "x" }] });
      expect(importsOf({ imports: [], modelDef })).toBe(false);
   });

   it("falls back to modelDef from a server older than the imports list", () => {
      const withImports = JSON.stringify({ imports: [{ importURL: "x" }] });
      expect(importsOf({ modelDef: withImports })).toBe(true);
      expect(importsOf({ modelDef: JSON.stringify({ imports: [] }) })).toBe(
         false,
      );
      expect(importsOf({ modelDef: "not json" })).toBe(false);
   });

   it("is false when the response carries neither", () => {
      expect(importsOf({})).toBe(false);
      expect(importsOf(undefined)).toBe(false);
   });
});
