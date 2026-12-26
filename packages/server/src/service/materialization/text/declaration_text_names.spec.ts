// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { namesWritten, writtenBaseName } from "./declaration_text";

describe("a quoted name", () => {
   const QUOTED: [string, string][] = [
      ["`orders`", "orders"],
      ["`my orders`", "my orders"],
      ["`\\orders`", "orders"],
      ["`\\u006frders`", "orders"],
      ["`a\\`b`", "a`b"],
   ];
   for (const [written, name] of QUOTED) {
      it(`${written} is ${name}, wherever it is read`, () => {
         expect(namesWritten(`run: ${written} -> { select: * }`)).toContain(
            name,
         );
         const text = `mine is ${written} extend { where: x > 0 }`;
         expect(
            writtenBaseName(text, {
               start: { line: 0, character: 0 },
               end: { line: 0, character: text.length },
            }),
         ).toBe(name);
      });
   }
});
