// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { lexAll } from "./malloy_lexer_core";

const words = (s: string) =>
   lexAll(s)
      ?.filter((t) => t.kind === "word")
      .map((t) => t.text);

describe("lexAll reads keywords in any case, as Malloy does", () => {
   it("lower-cases a bare keyword wherever it stands", () => {
      expect(
         words(`IMPORT { users } FROM "a.malloy"\nEXPORT { users }`),
      ).toEqual(["import", "users", "from", "export", "users"]);
      expect(words("x IS y.TABLE('t') Extend { }")).toEqual([
         "x",
         "is",
         "y",
         "table",
         "extend",
      ]);
   });

   it("lower-cases a statement keyword where a lone `:` follows it", () => {
      expect(words("SOURCE: s is t\nGiven : A :: string")).toEqual([
         "source",
         "s",
         "is",
         "t",
         "given",
         "A",
         "string",
      ]);
   });

   it("keeps a name's case, a statement keyword's spelling used as a name included", () => {
      expect(words("Users Measure Type :: string, `IMPORT`")).toEqual([
         "Users",
         "Measure",
         "Type",
         "string",
      ]);
   });

   it("keeps a name with a non-ASCII letter that lower-cases to a keyword's spelling", () => {
      // U+212A KELVIN SIGN lower-cases to an ASCII `k`.
      const kelvin = "PRIMARY_KEY";
      expect(kelvin.toLowerCase()).toBe("primary_key");
      expect(words(`${kelvin}: id`)).toEqual([kelvin, "id"]);
      expect(words("PRIMARY_KEY: id")).toEqual(["primary_key", "id"]);
   });

   it("keeps every offset where it is in the text", () => {
      const text = "SOURCE: s IS t";
      for (const t of lexAll(text) ?? []) {
         expect(text.slice(t.start, t.end).toLowerCase()).toBe(
            t.text.toLowerCase(),
         );
      }
   });
});
