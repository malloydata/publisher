// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type * as Malloy from "@malloydata/malloy-interfaces";
import { isFieldIndexed } from "./modelGivens";

const field = (...notes: string[]) =>
   ({
      kind: "dimension",
      name: "d",
      type: { kind: "string_type" },
      annotations: notes.map((value) => ({ value })),
   }) as Malloy.FieldInfo;

describe("isFieldIndexed", () => {
   it("reads `#(index)`, spelled exactly, as the server does", () => {
      for (const note of [
         "#(index)\n",
         '#(index) refresh="full"\n',
         '  #(index) freshness.window="6h"',
      ]) {
         expect([note, isFieldIndexed(field(note))]).toEqual([note, true]);
      }
   });

   it("reads no other spelling, each of which fails the server's load", () => {
      for (const note of [
         "#(index_values) n=200\n",
         "#( index_values n=200 )\n",
         "#(index)n=1\n",
         "# (index) n=1\n",
         "#(indexed)\n",
         "##(index)\n",
      ]) {
         expect([note, isFieldIndexed(field(note))]).toEqual([note, false]);
      }
   });
});
