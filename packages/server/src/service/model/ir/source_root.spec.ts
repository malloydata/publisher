// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { classifies, uncarriedOf } from "./source_root";

const noted = (text: string) => ({ notes: [{ text }] });

describe("classifies", () => {
   it("reads every spelling the registry reads, and a near miss by spacing or case, failing closed", () => {
      for (const [text, read] of [
         ['#(classification) "phi.x"', true],
         ['#[classification] "phi.x"', true],
         ['#<classification> "phi.x"', true],
         ['#|(classification) "phi.x"', true],
         ['#(classification)"phi.x"', true],
         ['#(carries) ["none"]', true],
         ['#{carries} ["none"]', true],
         ['#( carries ) ["none"]', true],
         ['# (classification) "phi.x"', true],
         ['#( classification ) "phi.x"', true],
         ['#(Classification) "phi.x"', true],
         ['#(classifications) "phi.x"', false],
         ["#(doc) see #(classification)", false],
      ] as const) {
         expect({ text, read: classifies(noted(text)) }).toEqual({
            text,
            read,
         });
      }
   });
});

describe("uncarriedOf", () => {
   it("names a classified field and a source's access note in a bracket or block spelling", () => {
      const head = {
         fields: [
            {
               name: "ssn2",
               type: "string",
               annotations: noted('#[classification] "phi.direct_identifier"'),
            },
         ],
         annotations: noted('#|(carries) ["none"]'),
      };
      expect(uncarriedOf(head)).toEqual([
         { kind: "classified fields", name: "ssn2" },
         { kind: "access annotations", name: "#(carries)" },
      ]);
   });
});
