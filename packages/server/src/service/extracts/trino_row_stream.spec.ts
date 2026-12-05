// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { namedValue } from "./trino_row_stream";

describe("the Trino row stream's values", () => {
   const sig = (
      rawType: string,
      args: { kind: string; value: unknown }[] = [],
   ) => ({
      rawType,
      arguments: args,
   });
   const field = (name: string | undefined, typeSignature: unknown) => ({
      kind: "NAMED_TYPE",
      value: {
         ...(name !== undefined ? { fieldName: { name } } : {}),
         typeSignature,
      },
   });

   it("names a row's fields from its type signature, at any depth, whatever the names hold", () => {
      const item = sig("row", [
         field("a, b", sig("varchar")),
         field("tags", sig("array", [{ kind: "TYPE", value: sig("bigint") }])),
      ]);
      const list = sig("array", [{ kind: "TYPE", value: item }]);
      expect(namedValue([["x", ["9223372036854775807"]], null], list)).toEqual([
         { "a, b": "x", tags: ["9223372036854775807"] },
         null,
      ]);
      expect(namedValue(null, item)).toBeNull();
      expect(namedValue("2026-01-01", sig("date"))).toBe("2026-01-01");
   });

   it("refuses a row field with no name", () => {
      expect(() =>
         namedValue([1], sig("row", [field(undefined, sig("integer"))])),
      ).toThrow("no name");
   });
});
