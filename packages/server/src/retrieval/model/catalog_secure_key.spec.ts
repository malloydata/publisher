// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { partitionKeyOf } from "./catalog";

describe("partitionKeyOf and a secure given", () => {
   const gated = (annotations: string[]) =>
      partitionKeyOf({
         accessFilter: [
            { expression: "region = $REGION", given_names: ["REGION"] },
         ],
         givens: [{ name: "REGION", type: "string", annotations }],
      } as Parameters<typeof partitionKeyOf>[0]);

   it("keys nothing when the given is secure in any spelling, a near miss included", () => {
      for (const note of [
         "#(secure)",
         "#(secure)x",
         "#[secure]",
         "#(SECURE)",
         "#(Secure)",
         "#( secure )",
      ]) {
         expect({ note, key: gated([note]) }).toEqual({ note, key: undefined });
      }
   });

   it("keys by the given when it is not secure", () => {
      expect(gated(["#(doc) the region"])).toEqual([
         { column: "region", given: "REGION", type: "string" },
      ]);
   });
});
