// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { afterModelHeader } from "./declaration_text";

describe("afterModelHeader", () => {
   it("stops at the first statement, past model notes, blanks and comments", () => {
      const text =
         "##! experimental.givens\n\n-- c\n// d\n#(doc) x\nsource: a is b\n";
      expect(text.slice(afterModelHeader(text))).toBe(
         "#(doc) x\nsource: a is b\n",
      );
   });

   it("skips a model doc block whole, so nothing lands in its body", () => {
      const text =
         "##|(doc)\n  Orders model.\n  source: not code\n|##\nsource: a is b\n";
      expect(text.slice(afterModelHeader(text))).toBe("source: a is b\n");
   });

   it("skips an indented model block and a CRLF line note", () => {
      const text = "##! x\r\n  ##|(doc)\n    Orders.\n  |##\nsource: a is b\n";
      expect(text.slice(afterModelHeader(text))).toBe("source: a is b\n");
   });

   it("is the end of a file that is all header", () => {
      expect(afterModelHeader("##! x\n")).toBe(6);
      expect(afterModelHeader("##! x")).toBe(5);
      expect(afterModelHeader("")).toBe(0);
   });
});
