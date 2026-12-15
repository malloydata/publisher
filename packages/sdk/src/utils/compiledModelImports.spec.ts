// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { compiledModelHasImports } from "./compiledModelImports";

describe("compiledModelHasImports", () => {
   it("reads a server's imports", () => {
      expect(
         compiledModelHasImports({ imports: ["lib/airports.malloy"] }),
      ).toBe(true);
      expect(compiledModelHasImports({ imports: [] })).toBe(false);
   });

   it("trusts imports over a modelDef that disagrees", () => {
      expect(
         compiledModelHasImports({
            imports: [],
            modelDef: JSON.stringify({ imports: [{ importURL: "x" }] }),
         }),
      ).toBe(false);
   });

   it("falls back to the modelDef an older server returns", () => {
      expect(
         compiledModelHasImports({
            modelDef: JSON.stringify({
               imports: [{ importURL: "lib/airports.malloy" }],
            }),
         }),
      ).toBe(true);
      expect(
         compiledModelHasImports({ modelDef: JSON.stringify({ imports: [] }) }),
      ).toBe(false);
   });

   it("says no for a response with neither, or a modelDef that is not JSON", () => {
      expect(compiledModelHasImports({})).toBe(false);
      expect(compiledModelHasImports(undefined)).toBe(false);
      expect(compiledModelHasImports({ modelDef: "{" })).toBe(false);
   });
});
