// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { measureOf } from "./criteria";
import type { TestPlacement } from "./test_keys";
import { readTestNote } from "./test_note";

const measure = (note: string, placement: TestPlacement, subject: string) =>
   measureOf(readTestNote(note, placement, subject).tests[0]);

describe("measureOf", () => {
   it("names what each check counts, with the value it allows", () => {
      expect(measure("#(test) unique", "dimension", "orders.order_id")).toEqual(
         {
            label: "Repeated order_id",
            expected: "0",
         },
      );
      expect(measure('#(test) not_null=["id", "amt"]', "source", "o")).toEqual({
         label: "Empty id, amt",
         expected: "0",
      });
      expect(
         measure(
            '#(test) accepted_values=["amer", "emea"] max_failures=5',
            "dimension",
            "orders.region",
         ),
      ).toEqual({ label: "Values outside amer, emea", expected: "≤ 5" });
      expect(measure("#(test) range.min=0", "measure", "o.revenue")).toEqual({
         label: "revenue below 0",
         expected: "0",
      });
      expect(measure("#(test) rows.min=1", "source", "o")).toEqual({
         label: "Row count",
         expected: "≥ 1",
      });
      expect(
         measure(
            '#(test) recency.field="loaded_at" recency.max_age="24h"',
            "source",
            "o",
         ),
      ).toEqual({ label: "Age of newest loaded_at", expected: "≤ 24h" });
      expect(measure("#(test) expect.empty", "query", "q")).toEqual({
         label: "Rows returned",
         expected: "0",
      });
      expect(
         measure('#(test) expect.refused="denied_lock"', "query", "q"),
      ).toEqual({ label: "Outcome", expected: "refused (denied_lock)" });
   });
});
