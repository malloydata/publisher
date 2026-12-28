// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a position the Malloy compiler reports is in the text it compiled:
 * the only reader of a location's columns as places in a string.
 *
 * MALLOY-GAP: Malloy counts a character outside Unicode's basic plane (an
 * emoji) as one where a string counts two, in two ways:
 * - a `start` counts the characters before it on its own line;
 * - an `end` is short by one for every such character before it in the whole
 *   text, so it can name an earlier line than the one it is on.
 * `src/malloy_behaviour/n11_location_of_wide_characters.spec.ts` says when
 * this module can go.
 *
 * Pure.
 */

/** A zero-based line and column, as Malloy reports one. */
export interface TextPosition {
   line: number;
   character: number;
}

/** A compiled object's location in its file, end exclusive, as Malloy reports it. */
export interface TextRange {
   start: TextPosition;
   end: TextPosition;
}

const WIDE = /[\u{10000}-\u{10FFFF}]/u;

/** The offset at which `line` starts; undefined past the text. */
function lineStart(text: string, line: number): number | undefined {
   let at = 0;
   for (let k = 0; k < line; k++) {
      const newline = text.indexOf("\n", at);
      if (newline < 0) return undefined;
      at = newline + 1;
   }
   return line < 0 ? undefined : at;
}

/** The offset `count` characters after `from`, an emoji being one; undefined past the text. */
function afterCharacters(
   text: string,
   from: number,
   count: number,
): number | undefined {
   if (count < 0 || from + count > text.length) return undefined;
   if (!WIDE.test(text.slice(from, from + 2 * count))) return from + count;
   let at = from;
   for (let k = 0; k < count; k++) {
      if (at >= text.length) return undefined;
      at += (text.codePointAt(at) as number) > 0xffff ? 2 : 1;
   }
   return at;
}

/**
 * The offset in `text` of a range's `start`; undefined off its line. Never
 * for an `end`, which Malloy counts another way: read that with
 * {@link textSpan}.
 */
export function textOffset(
   text: string,
   start: TextPosition,
): number | undefined {
   const from = lineStart(text, start.line);
   if (from === undefined) return undefined;
   const at = afterCharacters(text, from, start.character);
   const newline = text.indexOf("\n", from);
   return at === undefined || (newline >= 0 && at > newline) ? undefined : at;
}

/**
 * The offsets in `text` that `range` spans, or undefined when it does not fit
 * the text. A range Malloy could not place, which it ends at the end of the
 * file (one shorter than the number of emojis before it), is undefined too.
 */
export function textSpan(
   text: string,
   range: TextRange,
): { start: number; end: number } | undefined {
   const start = textOffset(text, range.start);
   const endLine = lineStart(text, range.end.line);
   if (start === undefined || endLine === undefined) return undefined;
   const newline = text.indexOf("\n", endLine);
   const length = (newline < 0 ? text.length : newline + 1) - endLine;
   if (range.end.character > length) return undefined;
   const end = afterCharacters(text, 0, endLine + range.end.character);
   return end === undefined || end < start ? undefined : { start, end };
}

/** The text `range` spans in `text` ({@link textSpan}). */
export function textAt(text: string, range: TextRange): string | undefined {
   const span = textSpan(text, range);
   return span && text.slice(span.start, span.end);
}

/** The line and column of an offset, both as a string counts them. */
function positionOf(text: string, offset: number): TextPosition {
   let line = 0;
   let from = 0;
   for (;;) {
      const newline = text.indexOf("\n", from);
      if (newline < 0 || newline >= offset) break;
      from = newline + 1;
      line++;
   }
   return { line, character: offset - from };
}

/** What a compile problem says of its place. */
interface Located {
   at?: { url: string; range: TextRange };
}

/**
 * Gives a problem its columns as a string (and an editor) counts them in
 * `text`, for a message a caller reads; the problem as it was when `text`
 * holds no emoji or does not hold the range. One converted must not be
 * converted again.
 */
export function problemInText(
   text: string,
): <T extends Located>(problem: T) => T {
   if (!WIDE.test(text)) return (problem) => problem;
   return (problem) => {
      const at = problem.at;
      const from = at && textOffset(text, at.range.start);
      if (!at || from === undefined) return problem;
      const start = positionOf(text, from);
      // A place, not a span, has its one position as both.
      const isPlace =
         at.range.end.line === at.range.start.line &&
         at.range.end.character === at.range.start.character;
      const to = isPlace ? undefined : textSpan(text, at.range)?.end;
      const end = to === undefined ? start : positionOf(text, to);
      return { ...problem, at: { ...at, range: { start, end } } };
   };
}

/** Each of `problems` by {@link problemInText}, in the text of the file it names. */
export async function problemsInText<T extends Located>(
   problems: readonly T[],
   readText: (url: string) => Promise<string | undefined>,
): Promise<T[]> {
   const converters = new Map<string, <P extends Located>(problem: P) => P>();
   const out: T[] = [];
   for (const problem of problems) {
      const url = problem.at?.url;
      if (url === undefined) {
         out.push(problem);
         continue;
      }
      let convert = converters.get(url);
      if (!convert) {
         convert = problemInText((await readText(url)) ?? "");
         converters.set(url, convert);
      }
      out.push(convert(problem));
   }
   return out;
}
