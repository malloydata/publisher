// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { criteriaOf } from "./criteria";
import type { TestPlacement } from "../core/annotations/test_keys";
import { readTestNote } from "./test_note";

const criteriaWithMeasure = (
   note: string,
   placement: TestPlacement,
   subject: string,
) => criteriaOf(readTestNote(note, placement, subject).tests[0]);

const criteria = (note: string, placement: TestPlacement, subject: string) => {
   const { measure: _measure, ...rest } = criteriaWithMeasure(
      note,
      placement,
      subject,
   );
   return rest;
};

describe("criteriaOf", () => {
   it("says what expected and actual hold", () => {
      const m = (note: string, placement: TestPlacement = "source") =>
         criteriaWithMeasure(note, placement, placement === "query" ? "q" : "o")
            .measure;
      expect(m("#(test) rows.min=1")).toBe("value");
      expect(m("#(test) rows.min=1 max_failures=1")).toBe("failures");
      expect(m('#(test) recency.field="loaded_at" recency.max_age="24h"')).toBe(
         "value",
      );
      expect(m('#(test) not_null=["id"]')).toBe("failures");
      expect(m('#(test) expect.refused="denied_lock"', "query")).toBe(
         "outcome",
      );
   });

   it("adds nothing the test's name already says", () => {
      expect(
         criteria("#(test) unique", "dimension", "orders.order_id"),
      ).toEqual({ details: [], expected: "0" });
      expect(criteria("#(test) rows.min=1", "source", "o")).toEqual({
         details: [],
         expected: "≥ 1",
      });
      expect(criteria("#(test) expect.empty", "query", "q")).toEqual({
         details: [],
         expected: "0",
      });
      expect(
         criteria('#(test) expect.refused="denied_lock"', "query", "q"),
      ).toEqual({ details: [], expected: "refused (denied_lock)" });
   });

   it("names the columns, values, bounds and field a name leaves out", () => {
      expect(criteria('#(test) not_null=["id", "amt"]', "source", "o")).toEqual(
         { details: [{ label: "Columns", value: "id, amt" }], expected: "0" },
      );
      expect(
         criteria(
            '#(test) accepted_values=["amer", "emea"] max_failures=5',
            "dimension",
            "orders.region",
         ),
      ).toEqual({
         details: [{ label: "Allowed", value: "amer, emea" }],
         expected: "≤ 5",
      });
      expect(criteria("#(test) range.min=0", "measure", "o.revenue")).toEqual({
         details: [{ label: "Range", value: "≥ 0" }],
         expected: "0",
      });
      expect(
         criteria(
            '#(test) recency.field="loaded_at" recency.max_age="24h"',
            "source",
            "o",
         ),
      ).toEqual({
         details: [{ label: "Field", value: "loaded_at" }],
         expected: "≤ 24h",
      });
   });

   it("with max_failures=, a row bound is a setting and failures are compared", () => {
      expect(
         criteria("#(test) rows.min=10 max_failures=1", "source", "o"),
      ).toEqual({
         details: [{ label: "Rows", value: "≥ 10" }],
         expected: "≤ 1",
      });
   });

   it("names the view a custom-named use= test runs", () => {
      expect(
         criteria(
            '#(test) name="customer check" use="negative_totals"',
            "source",
            "o",
         ),
      ).toEqual({
         details: [{ label: "View", value: "negative_totals" }],
         expected: "0",
      });
      expect(criteria('#(test) use="negative_totals"', "source", "o")).toEqual({
         details: [],
         expected: "0",
      });
   });
});

describe("criteriaOf, a custom name on a field", () => {
   it("names the field a custom name leaves out", () => {
      expect(
         criteria(
            '#(test) name="presence check" not_null',
            "dimension",
            "orders.region",
         ).details,
      ).toEqual([{ label: "Field", value: "region" }]);
      expect(
         criteria("#(test) not_null", "dimension", "orders.region").details,
      ).toEqual([]);
   });
});
