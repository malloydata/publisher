// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { answeredElsewhere } from "./answered_elsewhere";

// Malloy names every table read for the path its reader asked
// (`<connection>:<path>`), whatever path the connection answers it at, so
// only the connection's extract addresses tell an extract's target from a
// table the connection reads elsewhere.
describe("a table answered at another path than the one asked", () => {
   it("is an extract's target only at one of the connection's extract addresses", () => {
      const target = {
         name: "lake:orders",
         tablePath: "Dest.Extracts.orders__x0123456789abcdef",
      };
      expect(
         answeredElsewhere(
            { k: "orders" },
            { k: target },
            new Set(["dest.extracts.orders__x0123456789abcdef"]),
         ),
      ).toEqual([
         {
            asked: "orders",
            answered: target.tablePath,
            schema: target,
            extractTarget: true,
         },
      ]);
   });

   it("is an input like any other when a DuckLake connection reads it under its catalog", () => {
      const inCatalog = { name: "lake:orders", tablePath: "lake.orders" };
      expect(
         answeredElsewhere(
            { k: "orders" },
            { k: inCatalog },
            new Set(["dest.extracts.orders__x0123456789abcdef"]),
         ),
      ).toEqual([
         {
            asked: "orders",
            answered: "lake.orders",
            schema: inCatalog,
            extractTarget: false,
         },
      ]);
   });

   it("is not noted when answered at the path asked", () => {
      expect(
         answeredElsewhere(
            { k: "lake.orders" },
            { k: { name: "lake:lake.orders", tablePath: "lake.orders" } },
            new Set(),
         ),
      ).toEqual([]);
   });
});
