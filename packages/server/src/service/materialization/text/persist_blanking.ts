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

import { routeOfNote } from "../../annotation_reader";
import { overlayKey } from "../../overlay_key";
import { ParseUtil } from "@malloydata/malloy-tag";
import { lexAll } from "../../malloy_lexer_core";
import { identifier } from "../../malloy_text";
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
 * `text` with the names of `planned` that its top-level `export { … }`
 * lists leave out exported too, so a generated companion that imports the
 * file reaches every source it plans, as a `#@ persist` source's companion
 * did, which compiled in the file's own scope. Only those names are added,
 * in one `export` statement after the file's last line, so every position
 * before it is kept and an importer of the file binds no other name it did
 * not bind before. Unchanged when the file has no export list (it exports
 * everything) or its lists already name every one; undefined when it does
 * not lex.
 */
export function exportListsWith(
   text: string,
   planned: Iterable<string>,
): string | undefined {
   const tokens = lexAll(text);
   if (!tokens) return undefined;
   const listed = new Set<string>();
   let lists = 0;
   for (let k = 0; k < tokens.length; k++) {
      const t = tokens[k];
      if (t.kind !== "word" || t.text !== "export" || t.depth !== 0) continue;
      if (tokens[k + 1]?.text !== "{") continue;
      lists++;
      let close = k + 2;
      for (; close < tokens.length && tokens[close].text !== "}"; close++) {
         const name = tokens[close];
         if (name.kind === "word") listed.add(name.text);
         else if (name.text.startsWith("`")) listed.add(quotedName(name.text));
      }
      if (close >= tokens.length) return undefined;
      k = close;
   }
   if (lists === 0) return text;
   const missing = [...new Set(planned)].filter((name) => !listed.has(name));
   if (missing.length === 0) return text;
   const names = missing.map(identifier);
   return `${text}${text.endsWith("\n") ? "" : "\n"}${EXPORTS_ADDED}\nexport { ${names.join(", ")} }\n`;
}

/** The comment that marks the `export` statement {@link exportListsWith} adds. */
const EXPORTS_ADDED = "// exported for Publisher's generated build only";

/**
 * The names {@link exportListsWith} added to `text`'s exports: the stored
 * sources its export lists hide, which only a generated build imports.
 */
export function exportsAddedTo(text: string): string[] {
   const at = text.lastIndexOf(`${EXPORTS_ADDED}\nexport {`);
   if (at < 0) return [];
   const tokens = lexAll(text.slice(at + EXPORTS_ADDED.length));
   if (!tokens) return [];
   return tokens.flatMap((t) =>
      t.kind === "word" && t.text !== "export"
         ? [t.text]
         : t.text.startsWith("`")
           ? [quotedName(t.text)]
           : [],
   );
}

/**
 * A backtick-quoted identifier's name, its escapes read as Malloy reads
 * them (`` `\u006frders` `` is `orders`).
 */
function quotedName(quoted: string): string {
   try {
      return ParseUtil.parseString(quoted, "`");
   } catch {
      return quoted.slice(1, -1);
   }
}
