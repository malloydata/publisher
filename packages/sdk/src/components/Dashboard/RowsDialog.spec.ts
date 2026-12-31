// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { rowsQuery, sourceOf, stepsOf } from "./RowsDialog";

describe("the rows query", () => {
   it("filters the source by the tile's filters and each dimension of the row", () => {
      const target = {
         source: "overview",
         filters: ["region ~ $REGION", "is_online = true"],
      };
      expect(
         rowsQuery({
            target,
            field: "name",
            rawValue: "x",
            label: "x",
            dimensions: [
               {
                  code: "products.name",
                  value: { kind: "string_literal", string_value: "O'Brien" },
               },
               { code: "region", value: { kind: "null_literal" } },
               {
                  code: "sold_at.hour",
                  value: {
                     kind: "timestamp_literal",
                     timestamp_value: "2026-02-03T23:00:00Z",
                     granularity: "hour",
                  },
               },
            ],
            timezone: "Asia/Tokyo",
         }),
      ).toBe(
         "run: overview -> { timezone: 'Asia/Tokyo'; where: region ~ $REGION, is_online = true, products.name = 'O\\'Brien', region is null, sold_at.hour = @2026-02-04 08:00:00; select: *; limit: 200 }",
      );
   });

   it("back-quotes a reserved name and matches a raw timestamp to its millisecond (#2043)", () => {
      const query = rowsQuery({
         target: { source: "orders", filters: [] },
         field: "timestamp",
         rawValue: "x",
         label: "x",
         dimensions: [
            {
               code: "timestamp",
               value: {
                  kind: "timestamp_literal",
                  timestamp_value: "2026-11-10T22:01:22.100Z",
               },
            },
            {
               code: "`has_discount`",
               value: { kind: "boolean_literal", boolean_value: true },
            },
         ],
      });
      // The warehouse may hold `22:01:22.100438`, which `=` would miss.
      expect(query).toBe(
         "run: orders -> { where: `timestamp` ? @2026-11-10 22:01:22.1 to @2026-11-10 22:01:22.101, `has_discount` = true; select: *; limit: 200 }",
      );
   });

   it("keeps a constant group-by's literal code verbatim, whatever its value", () => {
      const query = rowsQuery({
         target: { source: "orders", filters: [] },
         field: "flag",
         rawValue: "x",
         label: "x",
         dimensions: [
            {
               code: "true",
               value: { kind: "boolean_literal", boolean_value: true },
            },
            {
               code: "FALSE",
               value: { kind: "boolean_literal", boolean_value: false },
            },
            { code: "null", value: { kind: "null_literal" } },
         ],
      });
      expect(query).toBe(
         "run: orders -> { where: true = true, FALSE = false, null is null; select: *; limit: 200 }",
      );
   });

   it("writes no query for a bare `now`, a constant or an older server's column", () => {
      // A constant `t is now` and, from a server before #2043's quoting, a
      // column named `now` both arrive as bare `now`; neither is guessed.
      const now = {
         code: "now",
         value: {
            kind: "timestamp_literal",
            timestamp_value: "2021-01-01T00:00:00.000Z",
         },
      } as const;
      const target = { source: "orders", filters: ["region = 'West'"] };
      expect(
         rowsQuery({
            target,
            field: "t",
            rawValue: "x",
            label: "x",
            dimensions: [
               now,
               {
                  code: "id",
                  value: { kind: "number_literal", number_value: 2 },
               },
            ],
         }),
      ).toBeUndefined();
      expect(
         rowsQuery({
            target,
            field: "now",
            rawValue: "2021-01-01T00:00:00.000Z",
            label: "x",
            code: "NOW",
         }),
      ).toBeUndefined();
      // The server's back-quoted column is a field, filtered by its value.
      expect(
         rowsQuery({
            target,
            field: "now",
            rawValue: "x",
            label: "x",
            dimensions: [{ ...now, code: "`now`" }],
         }),
      ).toBe(
         "run: orders -> { where: region = 'West', `now` ? @2021-01-01 00:00:00 to @2021-01-01 00:00:00.001; select: *; limit: 200 }",
      );
   });

   it("keeps a column named like a keyword as the server back-quotes it", () => {
      const query = rowsQuery({
         target: { source: "orders", filters: [] },
         field: "now",
         rawValue: "x",
         label: "x",
         dimensions: [
            {
               code: "`now`",
               value: { kind: "string_literal", string_value: "a" },
            },
            {
               code: "`true`",
               value: { kind: "boolean_literal", boolean_value: true },
            },
            { code: "`null`", value: { kind: "null_literal" } },
         ],
      });
      expect(query).toBe(
         "run: orders -> { where: `now` = 'a', `true` = true, `null` is null; select: *; limit: 200 }",
      );
   });

   it("writes a click with no row by its own value, and nothing it cannot spell", () => {
      const target = { source: "overview", filters: [] };
      expect(
         rowsQuery({
            target,
            field: "name",
            rawValue: "Loft Insulated Jacket",
            label: "Loft Insulated Jacket",
            code: "products.name",
         }),
      ).toBe(
         "run: overview -> { where: products.name = 'Loft Insulated Jacket'; select: *; limit: 200 }",
      );
      expect(
         rowsQuery({ target, field: "f", rawValue: {}, label: "", code: "f" }),
      ).toBeUndefined();
   });

   it("reads the source and view off a tile expression, and nothing off any other shape", () => {
      expect(stepsOf("overview -> revenue_trend")).toEqual({
         source: "overview",
         view: "revenue_trend",
      });
      expect(sourceOf("overview->kpis")).toBe("overview");
      expect(stepsOf("{ group_by: x } -> y")).toBeUndefined();
      expect(stepsOf("a -> b -> c")).toBeUndefined();
      expect(stepsOf("a -> b + { limit: 2 }")).toBeUndefined();
      expect(stepsOf(undefined)).toBeUndefined();
   });
});
