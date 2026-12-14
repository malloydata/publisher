// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { type ColumnFold, columnNamed, diffColumns } from "./column_diff";

const cols = (...names: string[]) => names.map((name) => ({ name }));

/** The observed name each captured column matched under `fold`, or `gone`. */
function matched(
   captured: string[],
   observed: string[],
   fold: ColumnFold,
): string[] {
   return diffColumns(
      cols(...captured),
      cols(...observed),
      (_, o) => o.name,
      fold,
   ).map((e) => (e.kind === "gone" ? "gone" : e.kind));
}

describe("columnNamed", () => {
   it("takes the exact name over a fold, and a fold only when unique", () => {
      expect(columnNamed(cols("ID", "id"), "id")?.name).toBe("id");
      expect(columnNamed(cols("ID"), "id")?.name).toBe("ID");
      expect(columnNamed(cols("ID", "Id"), "id")).toBeUndefined();
   });
});

describe("diffColumns folds", () => {
   it("exact: never folds", () => {
      expect(matched(["a", "B"], ["a", "b"], "exact")).toEqual(["a", "gone"]);
   });

   it("observed: folds when one observed column matches", () => {
      expect(matched(["a"], ["A"], "observed")).toEqual(["A"]);
      expect(matched(["a"], ["A", "Aa"], "observed")).toEqual(["A"]);
      expect(matched(["x"], ["X", "X"], "observed")).toEqual(["gone"]);
   });

   it("observed: may fold onto a column another captured column names", () => {
      expect(matched(["a", "A"], ["a"], "observed")).toEqual(["a", "a"]);
   });

   it("unmatched: never folds onto a column another captured column names", () => {
      expect(matched(["a", "A"], ["a"], "unmatched")).toEqual(["a", "gone"]);
   });

   it("unmatched: folds only when one unmatched captured column folds to the name", () => {
      expect(matched(["a"], ["A"], "unmatched")).toEqual(["A"]);
      // Two unmatched captured columns fold to "id": neither takes it.
      expect(matched(["Id", "iD"], ["id"], "unmatched")).toEqual([
         "gone",
         "gone",
      ]);
   });
});
