// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The bounds on the annotations in Malloy text a caller submits: a query, a
 * `/compile` source and `files` overlay, a report write.
 *
 * MALLOY-GAP: Malloy and Publisher parse a caller's annotations on the main
 * thread, and Malloy places no bound on them. Until it does, a request is
 * refused before anything parses it when one tag is longer than
 * {@link MAX_ANNOTATION_CHARS} or nests deeper than
 * {@link MAX_ANNOTATION_DEPTH}, when its tags add up to more than
 * {@link MAX_ANNOTATION_CHARS_TOTAL}, or when one prose note is longer than
 * {@link MAX_PROSE_NOTE_CHARS}.
 *
 * The boundaries are Malloy's own lexer tokens (a line note to its newline, a
 * `#|` block from its opener through its closer), never a pattern of ours,
 * so they agree with how Malloy reads the text. Lexing is linear and runs no parser rule.
 * Prose notes (`#(doc)`, `#(markdown)`, `#"`) are read as text, never as
 * MOTLY, so they have their own, larger bound.
 */

import { BadRequestError } from "../../errors";
import {
   PUBLISHER_ROUTES,
   routeOfNote,
} from "../core/annotations/annotation_reader";
import { malloyParserFactory } from "../governance/authorize";
import { MAX_ANNOTATION_CHARS } from "../core/annotations/motly";

const LINE_NOTES = new Set(["ANNOTATION", "DOC_ANNOTATION"]);
const BLOCK_OPENERS = new Set([
   "BLOCK_ANNOTATION_BEGIN",
   "DOC_BLOCK_ANNOTATION_BEGIN",
]);
const BLOCK_PARTS = new Set(["BLOCK_ANNOTATION_TEXT", "BLOCK_ANNOTATION_END"]);

/**
 * Generous multiples of real use: the largest package in the repository
 * carries 5 KB of tags in all, and the deepest nests 3; the same total
 * bounds an `append` document's annotations.
 */
export const MAX_ANNOTATION_CHARS_TOTAL = 65_536;
export const MAX_ANNOTATION_DEPTH = 16;
/** Prose is not parsed as a tag; its longest in the repository is 224 characters. */
export const MAX_PROSE_NOTE_CHARS = 262_144;

/** A route's prefix is short; reading only this much keeps routing linear. */
const PREFIX_CHARS = 256;

function isProse(notePrefix: string): boolean {
   const route = routeOfNote(notePrefix);
   return route === '"' || PUBLISHER_ROUTES[route ?? ""]?.payload === "prose";
}

/** One annotation: its UTF-16 span in the text, and whether it is prose. */
interface Note {
   start: number;
   end: number;
   prose: boolean;
}

/** Why `texts` (one request's caller text) is refused, or undefined when every bound holds. */
export function annotationLimitProblem(
   texts: readonly string[],
): string | undefined {
   let total = 0;
   for (const text of texts) {
      if (!text.includes("#")) continue;
      for (const { start, end, prose } of notesOf(text)) {
         const length = end - start;
         if (prose) {
            if (length > MAX_PROSE_NOTE_CHARS)
               return `a prose annotation is longer than ${MAX_PROSE_NOTE_CHARS} characters`;
            continue;
         }
         if (length > MAX_ANNOTATION_CHARS)
            return `an annotation is longer than ${MAX_ANNOTATION_CHARS} characters`;
         total += length;
         if (total > MAX_ANNOTATION_CHARS_TOTAL)
            return `its annotations add up to more than ${MAX_ANNOTATION_CHARS_TOTAL} characters`;
         if (depthOf(text, start, end) > MAX_ANNOTATION_DEPTH)
            return `an annotation nests braces or brackets more than ${MAX_ANNOTATION_DEPTH} deep`;
      }
   }
   return undefined;
}

/** Refuse `texts` (a 400) when {@link annotationLimitProblem} finds a problem. */
export function assertAnnotationsWithinLimits(texts: readonly string[]): void {
   const problem = annotationLimitProblem(texts);
   if (problem) {
      throw new BadRequestError(
         `The submitted Malloy text was not parsed: ${problem}, the most a ` +
            `request may carry. Fix: shorten or split the annotation.`,
      );
   }
}

/**
 * The deepest run of `{` and `[` in the span, quotes not considered, so it
 * is never shallower than the parser reads it.
 */
function depthOf(text: string, start: number, end: number): number {
   let depth = 0;
   let deepest = 0;
   for (let i = start; i < end; i++) {
      const c = text.charCodeAt(i);
      if (c === 123 || c === 91) deepest = Math.max(deepest, ++depth);
      else if ((c === 125 || c === 93) && depth > 0) depth--;
   }
   return deepest;
}

/** The annotations in `text`, from Malloy's lexer. */
function notesOf(text: string): Note[] {
   // MALLOY-GAP: Malloy exports no lexer, so this reads the token stream of
   // its internal parser factory (the one the caller-authorize guard loads),
   // and falls back to an over-measure when that cannot load.
   const factory = malloyParserFactory();
   if (!factory) return conservativeNotes(text);
   const ignore = { errors: 0, syntaxError() {} };
   const { tokenStream } = factory(text, {
      lexerErrorListener: ignore,
      parserErrorListener: ignore,
   });
   tokenStream.fill();
   const vocabulary = tokenStream.tokenSource?.vocabulary;
   if (typeof vocabulary?.getSymbolicName !== "function") {
      return conservativeNotes(text);
   }
   // Token indexes count code points; `text` is indexed by UTF-16 units.
   const offsetOf = utf16Offsets(text);
   const notes: Note[] = [];
   let block: Note | undefined;
   for (const token of tokenStream.getTokens()) {
      const name = vocabulary.getSymbolicName(token.type) ?? "";
      const end = offsetOf(token.stopIndex + 1);
      if (block && BLOCK_PARTS.has(name)) {
         block.end = end;
         continue;
      }
      block = undefined;
      if (!LINE_NOTES.has(name) && !BLOCK_OPENERS.has(name)) continue;
      const start = offsetOf(token.startIndex);
      const note = {
         start,
         end,
         prose: isProse(text.slice(start, start + PREFIX_CHARS)),
      };
      notes.push(note);
      if (BLOCK_OPENERS.has(name)) block = note;
   }
   return notes;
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
 * opener to the end of the text, since its closer cannot be told apart, all
 * measured as tags. Never shorter, shallower or fewer than the lexer's.
 */
function conservativeNotes(text: string): Note[] {
   // One forward pass: from each line's first `#` to its end, then on to the
   // next `#` after that line.
   const notes: Note[] = [];
   let hash = text.indexOf("#");
   while (hash !== -1) {
      const newline = text.indexOf("\n", hash);
      const lineEnd = newline === -1 ? text.length : newline;
      if (/##?\|/.test(text.slice(hash, lineEnd))) {
         notes.push({ start: hash, end: text.length, prose: false });
         return notes;
      }
      notes.push({ start: hash, end: lineEnd, prose: false });
      hash = newline === -1 ? -1 : text.indexOf("#", newline + 1);
   }
   return notes;
}
