// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `ownWhereNames`, the names a rollup read lets through when no stored table
 * holds a scope column. A name there only suppresses a refusal, so the walk
 * behind it may yield fewer names than the walk it replaced, never more: each
 * case below holds the new names to a subset of the old walk's.
 */

import { describe, expect, it } from "bun:test";
import { ownWhereNames } from "./admission_lookup";

/** The walk `fieldPathsIn` was before the array-query re-rooting, verbatim. */
function previousFieldPathsIn(
   e: unknown,
   out: string[][] = [],
   depth = 0,
): string[][] {
   if (depth > 64 || e === null || typeof e !== "object") return out;
   if (Array.isArray(e)) {
      for (const x of e) previousFieldPathsIn(x, out, depth + 1);
      return out;
   }
   const n = e as { node?: unknown; path?: unknown };
   if (
      n.node === "field" &&
      Array.isArray(n.path) &&
      n.path.every((p) => typeof p === "string")
   ) {
      out.push(n.path as string[]);
   }
   for (const v of Object.values(e)) previousFieldPathsIn(v, out, depth + 1);
   return out;
}

const field = (...path: string[]) => ({ node: "field", path });
const where = (e: unknown) => ({ node: "filterCondition", e });

function names(filterList: unknown): {
   now: string[];
   before: string[];
} {
   return {
      now: [...ownWhereNames(filterList)].sort(),
      before: [...new Set(previousFieldPathsIn(filterList).flat())].sort(),
   };
}

function expectSubset(now: string[], before: string[]): void {
   for (const n of now) expect(before).toContain(n);
}

describe("ownWhereNames lets through no name the previous walk did not", () => {
   it("a record path flattens to each of its segments, as before", () => {
      const { now, before } = names([
         where({
            node: "=",
            kids: { left: field("delivery", "city"), right: field("region") },
         }),
      ]);
      expect(now).toEqual(["city", "delivery", "region"]);
      expect(now).toEqual(before);
   });

   it("an array query's re-rooted path flattens to the same segments", () => {
      // `items -> { where: price > 0 }`: the walk now reads ["items","price"]
      // where it read ["items"] and ["price"]; flattened, they are one set.
      const { now, before } = names([
         where({
            node: "arrayQuery",
            kids: { array: field("items") },
            pipeline: [
               {
                  filterList: [
                     where({
                        node: ">",
                        kids: {
                           left: field("price"),
                           right: { node: "numberLiteral" },
                        },
                     }),
                  ],
               },
            ],
         }),
      ]);
      expect(now).toEqual(["items", "price"]);
      expect(now).toEqual(before);
   });

   it("drops a name the elements' query declares, a later stage's and a location's", () => {
      const { now, before } = names([
         where({
            node: "arrayQuery",
            kids: { array: field("items") },
            pipeline: [
               {
                  extendSource: [{ name: "net", e: field("price") }],
                  filterList: [where(field("net"))],
               },
               { filterList: [where(field("total"))] },
            ],
         }),
         { ...where(field("region")), location: field("ghost") },
      ]);
      expect(now).toEqual(["items", "price", "region"]);
      expect(before).toEqual([
         "ghost",
         "items",
         "net",
         "price",
         "region",
         "total",
      ]);
      expectSubset(now, before);
   });
});
