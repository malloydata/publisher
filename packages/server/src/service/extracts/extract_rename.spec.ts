// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Renaming an extract's address in a statement to the generation bound for
 * it, at its snapshot: only under the extract schema, never inside a string.
 */

import { describe, expect, it } from "bun:test";
import { renameIdentifiers } from "./extract_binding";

describe("renaming an address in a statement", () => {
   const names = new Map([
      [
         "orders__x0123456789abcdef",
         { table: "orders__x0123456789abcdef__g1", snapshot: 7 },
      ],
   ]);

   it("renames it under the extract schema, read at its snapshot", () => {
      expect(
         renameIdentifiers(
            'SELECT 1 FROM "lake"."extracts"."orders__x0123456789abcdef" as base',
            names,
            "extracts",
         ),
      ).toBe(
         'SELECT 1 FROM (SELECT * FROM "lake"."extracts"."orders__x0123456789abcdef__g1" AT (VERSION => 7)) as base',
      );
   });

   it("never renames inside a dollar-quoted string", () => {
      for (const sql of [
         "SELECT $$ lake.extracts.orders__x0123456789abcdef $$ AS s",
         "SELECT $t$ lake.extracts.orders__x0123456789abcdef $t$ AS s",
         "SELECT $$ it's lake.extracts.orders__x0123456789abcdef $$ AS s",
      ]) {
         expect(renameIdentifiers(sql, names, "extracts")).toBe(sql);
      }
   });
});
