// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The author's files with every SOURCE-level `#@` note blanked, for a
 * generated companion that must read the rows a live query reads, never a
 * source's own stored table: a `#@ persist` view's build and serve variant
 * and a `#(rollup)` rollup's both compile over it.
 *
 * The spans are the compiler's own (each note's `at.range`), never a text
 * search. Each is checked before it is blanked: it lies on one line, it holds
 * its note's text, and the file lexes to the same tokens once it is blanked
 * (`malloy_lexer.ts`), so only annotation text was removed and every position
 * is kept. A note with no span, a file that cannot be read, or a span that
 * fails a check gives `undefined`: nothing is blanked by guess, and the caller
 * builds or serves nothing rather than read a stored base it meant to leave
 * out.
 *
 * Neutral ground for the materialization legs (plan/ and serve/ both import
 * it); keep its imports to the lexer, the source map and the overlay key.
 *
 * Pure: the caller hands it the file reader.
 */

import { routeOfNote } from "../../core/annotations/annotation_reader";
import { overlayKey } from "../../core/overlay_key";
import { ParseUtil } from "@malloydata/malloy-tag";
import { lexAll } from "../../core/malloy_lexer_core";
import { offsetOf } from "./malloy_lexer";
import { SourceMap } from "./source_map";

/** A zero-based range, as a note's `at.range` carries it. */
interface NoteRange {
   start: { line: number; character: number };
   end: { line: number; character: number };
}

/** One note to blank: its text and the compiler's span for it. */
export interface NoteSpan {
   text: string;
   range: NoteRange;
}

interface NoteLike {
   text: string;
   at?: { url: string; range: NoteRange };
}

/** Every source-level note on an annotation chain, inherited levels included. */
function sourceNotes(annotations: unknown, depth = 0): NoteLike[] {
   if (!annotations || typeof annotations !== "object" || depth > 64) return [];
   const a = annotations as {
      notes?: NoteLike[];
      blockNotes?: NoteLike[];
      inherits?: unknown;
   };
   return [
      ...(a.blockNotes ?? []),
      ...(a.notes ?? []),
      ...sourceNotes(a.inherits, depth + 1),
   ];
}

/** One note's identity: the file it was parsed in and where it starts. */
export function noteSpanKey(url: string, range: NoteRange): string {
   return `${url}#${range.start.line}:${range.start.character}`;
}

/**
 * The source-level `#@` notes of every source `modelDef` reaches, by the URL
 * of the file each was parsed in. Undefined when a note carries no span.
 */
function persistNoteSpans(
   modelDef: unknown,
   keep?: ReadonlySet<string>,
): Map<string, NoteSpan[]> | undefined {
   const byFile = new Map<string, NoteSpan[]>();
   const seen = new Set<string>();
   for (const node of SourceMap.of(modelDef).nodes()) {
      const annotations = (node.def as { annotations?: unknown }).annotations;
      for (const note of sourceNotes(annotations)) {
         if (routeOfNote(note.text) !== "@") continue;
         if (!note.at) return undefined;
         const r = note.at.range;
         const key = noteSpanKey(note.at.url, r);
         if (seen.has(key)) continue;
         seen.add(key);
         if (keep?.has(key)) continue;
         const spans = byFile.get(note.at.url) ?? [];
         spans.push({ text: note.text, range: r });
         byFile.set(note.at.url, spans);
      }
   }
   return byFile;
}

/**
 * `text` with each note's span replaced by spaces (line breaks and every
 * position kept), or undefined when a span does not hold its note (see the
 * module doc).
 */
export function blankNoteSpans(
   text: string,
   notes: readonly NoteSpan[],
): string | undefined {
   const before = lexAll(text);
   if (!before) return undefined;
   let out = text;
   for (const { text: note, range: r } of notes) {
      // A source-level note is one line: `#@ …` to the end of its line.
      if (r.start.line !== r.end.line) return undefined;
      const lineStart = offsetOf(out, { line: r.start.line, character: 0 });
      if (lineStart < 0) return undefined;
      const newline = out.indexOf("\n", lineStart);
      const lineEnd = newline < 0 ? out.length : newline;
      const from = lineStart + r.start.character;
      const to = Math.min(lineStart + r.end.character, lineEnd);
      if (from > lineEnd || from > to) return undefined;
      const held = out.slice(from, to);
      if (!held.startsWith("#@") || held.trimEnd() !== note.trimEnd()) {
         return undefined;
      }
      out = out.slice(0, from) + " ".repeat(to - from) + out.slice(to);
   }
   const after = lexAll(out);
   if (
      !after ||
      after.length !== before.length ||
      after.some(
         (t, k) => t.text !== before[k].text || t.start !== before[k].start,
      )
   ) {
      return undefined;
   }
   return out;
}

/**
 * The author's files with every source-level `#@` note blanked, keyed for an
 * overlay, for each file of `modelDef` that carries one: empty when none
 * does, the common case. A note in `keep` is left as written (a rollup built
 * over its base's stored table keeps the base's own `#@ persist`). `readText` reads a file by URL (the reader the
 * companion compiles with). Undefined when a file cannot be read or a span
 * does not hold its note.
 */
export async function persistBlankedFiles(
   modelDef: unknown,
   readText: (url: string) => string | undefined | Promise<string | undefined>,
   /** Notes left as written, by {@link noteSpanKey}. */
   keep?: ReadonlySet<string>,
): Promise<Map<string, string> | undefined> {
   const spans = persistNoteSpans(modelDef, keep);
   if (!spans) return undefined;
   const out = new Map<string, string>();
   for (const [url, notes] of spans) {
      const text = await readText(url);
      const blanked =
         text === undefined ? undefined : blankNoteSpans(text, notes);
      if (blanked === undefined) return undefined;
      out.set(overlayKey(url), blanked);
   }
   return out;
}

/**
 * `text`, the file at `url` that `modelDef` reads, with its source-level
 * `#@` notes blanked, as a `#(materialize)` build copy reads it: a
 * `#@ persist` on a source is `#(materialize)`'s synonym, which no copy
 * declares to Malloy. `text` as it is when the file writes none, or when a
 * note cannot be blanked safely (the copy's leak check then refuses what it
 * would plan twice).
 */
export function persistBlankedText(
   modelDef: unknown,
   url: string,
   text: string,
): string {
   const notes = persistNoteSpans(modelDef)?.get(url);
   if (!notes?.length) return text;
   return blankNoteSpans(text, notes) ?? text;
}

/**
 * The names `text`'s top-level `export { … }` lists name, or `null` when it
 * has none (it exports everything); undefined when it does not lex.
 */
export function exportListedNames(
   text: string,
): Set<string> | null | undefined {
   const tokens = lexAll(text);
   if (!tokens) return undefined;
   let listed: Set<string> | null = null;
   for (let k = 0; k < tokens.length; k++) {
      const t = tokens[k];
      if (t.kind !== "word" || t.text !== "export" || t.depth !== 0) continue;
      if (tokens[k + 1]?.text !== "{") continue;
      listed ??= new Set<string>();
      let close = k + 2;
      for (; close < tokens.length && tokens[close].text !== "}"; close++) {
         const name = tokens[close];
         if (name.kind === "word") listed.add(name.text);
         else if (name.text.startsWith("`"))
            listed.add(unquotedName(name.text));
      }
      if (close >= tokens.length) return undefined;
      k = close;
   }
   return listed;
}

/**
 * A backtick-quoted identifier's name, its escapes read as Malloy reads
 * them (`` `\u006frders` `` is `orders`).
 */
function unquotedName(quoted: string): string {
   try {
      return ParseUtil.parseString(quoted, "`");
   } catch {
      return quoted.slice(1, -1);
   }
}
