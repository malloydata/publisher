// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { nameTargetsAsDeclared, savedTargetPath } from "./saved_target";

describe("nameTargetsAsDeclared", () => {
   const targets = [
      { connection: "lake", table: "orders", declared: "lake.Orders" },
   ];
   const named = (definition: unknown) => {
      nameTargetsAsDeclared(definition, targets);
      return definition;
   };
   const orders = savedTargetPath("orders");

   it("names a target's table, however deep", () => {
      expect(
         named({ a: { fields: [{ connection: "lake", tablePath: orders }] } }),
      ).toEqual({
         a: { fields: [{ connection: "lake", tablePath: "lake.Orders" }] },
      });
   });

   it("leaves a table that is no target: another connection's, or another name", () => {
      for (const node of [
         { connection: "pg", tablePath: orders },
         { connection: "lake", tablePath: savedTargetPath("orders_old") },
         { tablePath: orders },
      ]) {
         expect(named({ ...node })).toEqual(node);
      }
   });
});
