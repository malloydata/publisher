// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The pre-compile name scan ({@link collectIdentifierNames}) against Malloy's
 * own lexer, over text built from comment and literal delimiters. Every name
 * the lexer reads as code must be one the scan reads, or a comment or a
 * literal could hide a name from the scan that the compiler still reads; and
 * a name the lexer reads only inside a comment must not be one the scan
 * reads, or the scan refuses text over a name that is not there.
 */

import { describe, expect, it } from "bun:test";
import { malloyParserFactory } from "./authorize";
import { collectIdentifierNames } from "../core/query_text";

interface LexedToken {
   type: number;
   text: string;
   channel: number;
}

/** Each token Malloy's lexer reads in `text`, by its symbolic name. */
function malloyTokens(
   text: string,
): { name: string; text: string; channel: number }[] {
   const factory = malloyParserFactory();
   if (!factory) throw new Error("the Malloy parser did not load");
   const quiet = { syntaxError() {} };
   const { tokenStream, parser } = factory(text, {
      lexerErrorListener: quiet,
      parserErrorListener: quiet,
   } as never);
   parser.malloyDocument();
   const vocabulary = tokenStream.tokenSource?.vocabulary;
   const symbolic = vocabulary?.getSymbolicName;
   if (typeof symbolic !== "function") throw new Error("no token names");
   return (tokenStream.getTokens() as unknown as LexedToken[]).map((t) => ({
      name: symbolic.call(vocabulary, t.type) ?? "",
      text: t.text,
      channel: t.channel,
   }));
}

/** Every `wN` marker in `text`. */
const markers = (text: string): string[] => text.match(/w\d+/g) ?? [];

function expectAgrees(text: string): void {
   const tokens = malloyTokens(text);
   const scanned = collectIdentifierNames(text);
   const code = new Set(
      tokens.filter((t) => t.name === "IDENTIFIER").map((t) => t.text),
   );
   for (const name of code) {
      expect({ text, name, scanned: scanned.has(name) }).toEqual({
         text,
         name,
         scanned: true,
      });
   }
   const commented = new Set(
      tokens
         .filter(
            (t) => t.name === "BLOCK_COMMENT" || t.name === "COMMENT_TO_EOL",
         )
         .flatMap((t) => markers(t.text)),
   );
   for (const name of commented) {
      if (code.has(name)) continue;
      expect({ text, name, scanned: scanned.has(name) }).toEqual({
         text,
         name,
         scanned: false,
      });
   }
}

describe("the pre-compile name scan reads names as Malloy's lexer does", () => {
   it("around comments and literals, written out", () => {
      for (const text of [
         "run: w0 -> { select: * } /* w1",
         "run: w0 -> { select: * } /*w1",
         "run: w0 -> { select: * } /* w1 */ w2",
         "run: w0 /* w1 /* w2 */ w3",
         "run: w0 /* w1 */ /* w2",
         "run: w0 // w1 /* w2\nw3 */ w4",
         "run: w0 -- w1 */ w2\nw3",
         "run: w0 -> { where: n = 'w1 /* w2' } w3",
         'run: w0 -> { where: n = "w1 */" } /* w2 */ w3',
         "run: w0 /* 'w1 */ w2'",
         "run: w0 -> { where: n = '/*' } w1 */ w2",
         "run: w0 /*/ w1",
         "run: w0 /**/ w1",
         "run: w0 /***/ w1 /* w2 **/ w3",
         "run: w0 -> { select: * }\n/* w1\n -> { select: * }",
         "run: w0 /* `w1` */ `w2` /* `w3",
      ]) {
         expectAgrees(text);
      }
   });

   it("over text built at random from the same delimiters", () => {
      const pieces = [
         "/*",
         "*/",
         "//",
         "--",
         "'",
         '"',
         "`",
         "\n",
         " ",
         "*",
         "/",
         "-",
         "{",
         "}",
      ];
      // xorshift32 from a fixed seed, in 32-bit integers throughout, so a
      // failure names its text and replays.
      let seed = 0x2a;
      const next = (n: number): number => {
         seed ^= seed << 13;
         seed ^= seed >>> 17;
         seed ^= seed << 5;
         return (seed >>> 0) % n;
      };
      const texts = new Set<string>();
      const lengths = new Set<number>();
      for (let k = 0; k < 2000; k++) {
         let text = "run: w0 ";
         let word = 1;
         const length = 2 + next(8);
         lengths.add(length);
         for (let p = 0; p < length; p++) {
            text += pieces[next(pieces.length)];
            if (next(2) === 0) text += ` w${word++} `;
         }
         texts.add(text);
         expectAgrees(text);
      }
      // The corpus is varied: every length, and nearly every text distinct.
      expect([...lengths].sort((a, b) => a - b)).toEqual([
         2, 3, 4, 5, 6, 7, 8, 9,
      ]);
      expect(texts.size).toBeGreaterThan(1500);
   });
});
