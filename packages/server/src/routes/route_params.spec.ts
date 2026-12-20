// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { BadRequestError } from "../errors";
import { includeParam } from "./route_params";

/** A request carrying `query`, as Express parses it. */
function req(query: Record<string, unknown>) {
   return { query, path: "/t", method: "GET" } as never;
}

describe("includeParam", () => {
   const allowed = ["collations"] as const;

   it("reads absent as the empty set", () => {
      expect([...includeParam(req({}), allowed)]).toEqual([]);
   });

   it("reads a listed part, and a comma-separated list of them", () => {
      expect([
         ...includeParam(req({ include: "collations" }), allowed),
      ]).toEqual(["collations"]);
      expect([
         ...includeParam(req({ include: "collations, collations" }), allowed),
      ]).toEqual(["collations"]);
   });

   it("refuses an unknown part, an empty one, or a repeated parameter", () => {
      for (const include of [
         "collation",
         "COLLATIONS",
         "",
         "collations,",
         ["collations", "collations"],
      ]) {
         expect(() => includeParam(req({ include }), allowed)).toThrow(
            BadRequestError,
         );
      }
   });
});
