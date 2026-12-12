// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { gateColumnTypeExact } from "./gate_policy";
import {
   exprHasDoubleLiteral,
   gateTextHasDoubleLiteral,
} from "./number_given_literal";

describe("a stored copy of a fixed-width character column", () => {
   it("is never a gate-exact column, whatever its stored type", () => {
      for (const nativeType of [
         "character(6)",
         "char(6)",
         "bpchar",
         "nchar(4)",
         "CHARACTER(10)",
      ]) {
         expect(
            gateColumnTypeExact("VARCHAR", { dialect: "postgres", nativeType }),
            nativeType,
         ).toBe(false);
      }
   });

   it("a varying one still is", () => {
      for (const nativeType of [
         "character varying(6)",
         "varchar(6)",
         "text",
         "char varying",
         "nvarchar(4)",
      ]) {
         expect(
            gateColumnTypeExact("VARCHAR", { dialect: "postgres", nativeType }),
            nativeType,
         ).toBe(true);
      }
   });
});

describe("an author's number literal not every engine reads exactly", () => {
   it("in a gate's text", () => {
      for (const text of [
         "rnum = 0.1",
         "x > 1e3",
         "id = 9223372036854775808",
         "a = .5",
      ]) {
         expect(gateTextHasDoubleLiteral(text), text).toBe(true);
      }
      for (const text of [
         "id = 7",
         "region = $REGION",
         "x2 = 3",
         "tier in ('a', 'b')",
      ]) {
         expect(gateTextHasDoubleLiteral(text), text).toBe(false);
      }
   });

   it("in a compiled where: term", () => {
      const term = (literal: string) => ({
         node: "=",
         kids: {
            left: { node: "field", path: ["rnum"] },
            right: { node: "numberLiteral", literal },
         },
      });
      expect(exprHasDoubleLiteral(term("0.1"))).toBe(true);
      expect(exprHasDoubleLiteral(term("12345678901234567890"))).toBe(true);
      expect(exprHasDoubleLiteral(term("7"))).toBe(false);
      expect(
         exprHasDoubleLiteral({ node: "stringLiteral", literal: "0.1" }),
      ).toBe(false);
   });
});
