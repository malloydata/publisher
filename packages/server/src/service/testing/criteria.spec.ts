// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { actualOf, expectedOf } from "./criteria";
import type { TestPlacement } from "./test_keys";
import { readTestNote } from "./test_note";

const expected = (note: string, placement: TestPlacement, subject: string) =>
   expectedOf(readTestNote(note, placement, subject).tests[0]);

describe("expectedOf", () => {
   it("words each check from its declaration", () => {
      expect(expected("#(test) unique", "dimension", "orders.order_id")).toBe(
         "no repeated order_id",
      );
      expect(
         expected('#(test) not_null=["id", "amt"]', "source", "orders"),
      ).toBe("no empty id, amt");
      expect(
         expected(
            '#(test) accepted_values=["amer", "emea"] max_failures=5',
            "dimension",
            "orders.region",
         ),
      ).toBe("only amer, emea, up to 5 allowed");
      expect(expected("#(test) range.min=0", "dimension", "orders.total")).toBe(
         "total at least 0",
      );
      expect(expected("#(test) rows.min=1 rows.max=9", "source", "o")).toBe(
         "between 1 and 9 rows",
      );
      expect(
         expected(
            '#(test) recency.field="loaded_at" recency.max_age="24h"',
            "source",
            "o",
         ),
      ).toBe("newest loaded_at within 24h");
      expect(expected("#(test) rows.min=1", "source", "o")).toBe(
         "at least 1 row",
      );
      expect(expected("#(test) expect.empty", "query", "q")).toBe("no rows");
      expect(
         expected('#(test) expect.refused="denied_lock"', "query", "q"),
      ).toBe("refused (denied_lock)");
   });

   it("words a failure count", () => {
      expect(actualOf(0)).toBe("no failing rows");
      expect(actualOf(1)).toBe("1 row failing");
   });
});
