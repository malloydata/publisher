// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The size bound on each annotation in Malloy text a caller submits: a query,
 * a `/compile` source or `files` overlay, a report write.
 *
 * MALLOY-GAP: the MOTLY tag parser's cost grows with the square of one
 * annotation's length, and Malloy and Publisher parse a caller's annotations
 * on the main thread. Until the parser is linear, text with an annotation
 * over {@link MAX_ANNOTATION_CHARS} is refused before anything parses it.
 *
 * The boundaries are Malloy's own lexer tokens (a line note to its newline, a
 * `#|` block from its opener through its closer), never a pattern of ours:
 * a block's closer is column-sensitive, so a line-based guess can be split
 * into pieces that each pass. Lexing is linear and runs no parser rule.
 * Prose notes (`#(doc)`, `#(markdown)`, `#"`) are read as text, never as
 * MOTLY, so they are not bounded.
 */

import { BadRequestError } from "../errors";
import { PUBLISHER_ROUTES, routeOfNote } from "./annotation_reader";
import { malloyParserFactory } from "./authorize";
import { MAX_ANNOTATION_CHARS } from "./motly";

const LINE_NOTES = new Set(["ANNOTATION", "DOC_ANNOTATION"]);
const BLOCK_OPENERS = new Set([
   "BLOCK_ANNOTATION_BEGIN",
   "DOC_BLOCK_ANNOTATION_BEGIN",
]);
const BLOCK_PARTS = new Set(["BLOCK_ANNOTATION_TEXT", "BLOCK_ANNOTATION_END"]);

/** A route's prefix is short; reading only this much keeps routing linear. */
const PREFIX_CHARS = 256;

function isProse(notePrefix: string): boolean {
   const route = routeOfNote(notePrefix);
   return route === '"' || PUBLISHER_ROUTES[route ?? ""]?.payload === "prose";
}

/** Whether every annotation in `text` that is not prose is at most {@link MAX_ANNOTATION_CHARS} long. */
export function annotationsWithinLimit(text: string): boolean {
   if (text.length <= MAX_ANNOTATION_CHARS || !text.includes("#")) return true;
   return longestAnnotation(text) <= MAX_ANNOTATION_CHARS;
}

/** Refuse `text` (a 400) when one of its annotations is longer than {@link MAX_ANNOTATION_CHARS}. */
export function assertAnnotationsWithinLimit(text: string): void {
   if (!annotationsWithinLimit(text)) {
      throw new BadRequestError(
         `An annotation in the submitted Malloy text is longer than ` +
            `${MAX_ANNOTATION_CHARS} characters, the most one may hold. ` +
            `Fix: split it into shorter annotations.`,
      );
   }
}

/** The length of the longest annotation in `text` that is not prose. */
function longestAnnotation(text: string): number {
   const factory = malloyParserFactory();
   if (!factory) return conservativeLongest(text);
   const ignore = { errors: 0, syntaxError() {} };
   const { tokenStream } = factory(text, {
      lexerErrorListener: ignore,
      parserErrorListener: ignore,
   });
   tokenStream.fill();
   const vocabulary = tokenStream.tokenSource?.vocabulary;
   if (typeof vocabulary?.getSymbolicName !== "function") {
      return conservativeLongest(text);
   }
   // Token indexes count code points; `text` is indexed by UTF-16 units.
   const offsetOf = utf16Offsets(text);
   let longest = 0;
   let block: { length: number; prose: boolean } | undefined;
   for (const token of tokenStream.getTokens()) {
      const name = vocabulary.getSymbolicName(token.type) ?? "";
      const length = token.stopIndex - token.startIndex + 1;
      if (block && BLOCK_PARTS.has(name)) {
         block.length += length;
         if (!block.prose) longest = Math.max(longest, block.length);
         continue;
      }
      block = undefined;
      if (!LINE_NOTES.has(name) && !BLOCK_OPENERS.has(name)) continue;
      const start = offsetOf(token.startIndex);
      const prose = isProse(text.slice(start, start + PREFIX_CHARS));
      if (BLOCK_OPENERS.has(name)) block = { length, prose };
      if (!prose) longest = Math.max(longest, length);
   }
   return longest;
}

/** Maps a code point index in `text` to its UTF-16 offset. */
function utf16Offsets(text: string): (index: number) => number {
   if (!/[\uD800-\uDFFF]/.test(text)) return (index) => index;
   const offsets: number[] = [];
   for (let i = 0; i < text.length; ) {
      offsets.push(i);
      i += (text.codePointAt(i) as number) > 0xffff ? 2 : 1;
   }
   return (index) => offsets[index] ?? text.length;
}

/**
 * Without Malloy's lexer: each `#` to the end of its line, and a block
 * opener to the end of the text, since its closer cannot be told apart.
 * Longer than any annotation the lexer would find, never shorter.
 */
function conservativeLongest(text: string): number {
   let longest = 0;
   let lineStart = 0;
   while (lineStart <= text.length) {
      const newline = text.indexOf("\n", lineStart);
      const lineEnd = newline === -1 ? text.length : newline;
      const hash = text.indexOf("#", lineStart);
      if (hash !== -1 && hash < lineEnd) {
         const opensBlock = /##?\|/.test(text.slice(hash, lineEnd));
         longest = Math.max(
            longest,
            (opensBlock ? text.length : lineEnd) - hash,
         );
         if (opensBlock) return longest;
      }
      lineStart = lineEnd + 1;
   }
   return longest;
}
