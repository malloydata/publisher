// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   declaredBaseName,
   declaredStageBaseName,
   namesWritten,
   writtenBaseName,
} from "./declaration_text";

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

describe("the name a declaration is written over, when Malloy gives no end", () => {
   /** `declaration` below 300 emojis: Malloy then ends it at the end of the file. */
   const below = (before: string, declaration: string, after: string) => {
      const head = `// ${"\u{1F600}".repeat(300)}\n${before}`;
      const text = `${head}${declaration}${after}`;
      const lines = text.split("\n");
      const line = head.split("\n").length - 1;
      return [
         text,
         {
            start: { line, character: head.split("\n")[line].length },
            end: { line: lines.length - 1, character: lines.at(-1)!.length },
         },
      ] as const;
   };
   const NEXT = "\nsource: other is raw extend { where: id > 0 }\n";

   it("is read for an extension, a renaming, and a query over one", () => {
      for (const rest of [
         "extend { except: x }",
         "include { public: * }",
         "",
      ]) {
         for (const after of ["\n", NEXT]) {
            const at = below("source: ", `mine is orders ${rest}`, after);
            expect(writtenBaseName(...at)).toBe("orders");
            // `include { … }` is not the shape this one reads.
            expect(declaredBaseName(...at)).toBe(
               rest.startsWith("include") ? undefined : "orders",
            );
         }
      }
      const stage = "mine is orders extend { except: x } -> { select: * }";
      expect(declaredStageBaseName(...below("source: ", stage, NEXT))).toBe(
         "orders",
      );
   });

   it("is read for a join inside another declaration", () => {
      expect(
         writtenBaseName(
            ...below(
               "source: more is raw extend { join_one: ",
               "s is orders extend { except: x } on id = s.id",
               ` }${NEXT}`,
            ),
         ),
      ).toBe("orders");
   });
});
