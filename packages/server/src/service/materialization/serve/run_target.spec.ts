// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { testSourceID } from "../../../test_helpers/test_file_url";
import { runTargetName } from "./run_target";

const SOURCE_ID = testSourceID("flights", "p", "flights.malloy");

describe("runTargetName", () => {
   const model = { contents: { flights: { sourceID: SOURCE_ID } } };

   it("reads a bare name as written", () => {
      expect(runTargetName("flights", model, "flights")).toBe("flights");
   });

   it("reads a source imported from its declaring file under its declared name", () => {
      // Malloy inlines an imported run target, with its own sourceID.
      expect(
         runTargetName(
            { as: "flights", name: "sql://x", sourceID: SOURCE_ID },
            model,
            "flights",
         ),
      ).toBe("flights");
   });

   it("names no inline extension, which carries no sourceID", () => {
      expect(
         runTargetName({ as: "flights", name: "sql://x" }, model, "flights"),
      ).toBeUndefined();
   });

   it("names no import alias, nor a struct the model's name does not hold", () => {
      expect(
         runTargetName(
            { as: "ff", name: "sql://x", sourceID: SOURCE_ID },
            { contents: { ff: { sourceID: SOURCE_ID } } },
            "flights",
         ),
      ).toBeUndefined();
      expect(
         runTargetName(
            {
               as: "flights",
               name: "sql://x",
               sourceID: testSourceID("flights", "p", "other.malloy"),
            },
            model,
            "flights",
         ),
      ).toBeUndefined();
   });
   it("without a declared name, reads an imported source under the name the model gives it", () => {
      expect(
         runTargetName(
            { as: "ff", name: "sql://x", sourceID: SOURCE_ID },
            { contents: { ff: { sourceID: SOURCE_ID } } },
         ),
      ).toBe("ff");
   });

   it("names no struct whose fields or filters differ from the model's source", () => {
      const named = { sourceID: SOURCE_ID, fields: [{ name: "a" }] };
      expect(
         runTargetName(
            { as: "flights", sourceID: SOURCE_ID, fields: [{ name: "b" }] },
            { contents: { flights: named } },
         ),
      ).toBeUndefined();
      expect(
         runTargetName(
            {
               as: "flights",
               sourceID: SOURCE_ID,
               fields: [{ name: "a" }],
               filterList: [{ e: "x" }],
            },
            { contents: { flights: named } },
         ),
      ).toBeUndefined();
   });
});
