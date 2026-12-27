// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What search shows of the text that a model's sources are declared in: the code of
 * each view, and which notes are a source's own. A source, view or note may stand in
 * a file that the model imports, so this needs the texts of all of them. It is worked
 * out where they are at hand, when the model is saved, and kept with the model.
 */

import type { ModelDef } from "@malloydata/malloy";

/** Of one source, by its name in the model. */
export interface DeclaredTexts {
   source: string;
   /** The code of each of its views by the view's name, hidden ones too. */
   views: [view: string, code: string][];
   /** The notes that are its own, not its parent's. Absent: it has none of either. */
   ownNotes?: string[];
}

interface IrRange {
   start: { line: number; character: number };
   end: { line: number; character: number };
}
interface IrLocation {
   url?: string;
   range?: IrRange;
}
interface NoteWithLocation {
   text?: string;
   at?: IrLocation;
}
interface CompiledSource {
   name?: string;
   as?: string;
   location?: IrLocation;
   annotations?: { blockNotes?: NoteWithLocation[] };
   fields?: {
      name?: string;
      as?: string;
      type?: string;
      location?: IrLocation;
   }[];
}

/** The texts of each source of `model`. `textOf`: the text that the file at a URL was compiled from. */
export function declaredTextsOf(
   model: Pick<ModelDef, "contents">,
   textOf: (url: string) => string | undefined,
): DeclaredTexts[] {
   const contents = Object.values(model.contents) as CompiledSource[];
   return contents.flatMap((def) => {
      const source = activeName(def);
      if (!source || !def.fields) return [];
      const views = def.fields.flatMap((field): DeclaredTexts["views"] => {
         const name = activeName(field);
         const { url, range } = field.location ?? {};
         // A physical column's location points at the source's table() expression.
         if (field.type !== "turtle" || !name || !url || !range) return [];
         const code = sliceRange(textOf(url) ?? "", range);
         return code ? [[name, code]] : [];
      });
      const ownNotes = ownNotesOf(def, contents, textOf);
      return [{ source, views, ...(ownNotes && { ownNotes }) }];
   });
}

/**
 * The ACTIVE name of a compiled entry: `as` when a rename set one, else
 * `name`. This is what `to_stable` puts in SourceInfo, so it is what joining
 * IR onto SourceInfo must match on (`rename: b is a` compiles to
 * `{name: "a", as: "b"}`).
 */
export function activeName(v: {
   name?: string;
   as?: string;
}): string | undefined {
   return v.as ?? v.name;
}

/**
 * The text a `DocumentLocation` range covers, or undefined if the range does
 * not fit the file. Ranges are zero-based, end-exclusive on the character.
 */
export function sliceRange(
   text: string,
   range: {
      start: { line: number; character: number };
      end: { line: number; character: number };
   },
): string | undefined {
   const lines = text.split("\n");
   const { start, end } = range;
   if (start.line < 0 || end.line >= lines.length || end.line < start.line) {
      return undefined;
   }
   if (start.line === end.line) {
      return lines[start.line].slice(start.character, end.character);
   }
   return [
      lines[start.line].slice(start.character),
      ...lines.slice(start.line + 1, end.line),
      lines[end.line].slice(0, end.character),
   ].join("\n");
}

/**
 * A source's OWN documentation, excluding anything inherited by extending
 * another source. Undefined when it has no notes at all.
 *
 * `extend` exists to CHANGE a source, so the parent's description is not the
 * child's. When the child is annotated, the IR keeps them apart
 * (`annotations.blockNotes` vs `annotations.inherits.blockNotes`), while
 * `to_stable` flattens them with the inherited notes first. When it is not,
 * the IR copies the parent's notes into the child's own `blockNotes` (#1497),
 * so a note is the child's only when it is written above the child's own
 * declaration (see isOwnNote). A source that extends without documenting
 * itself reports no doc, which is true and fixable.
 *
 * Field docs are untouched: an inherited field IS the parent's field.
 */
function ownNotesOf(
   def: CompiledSource,
   contents: readonly CompiledSource[],
   textOf: (url: string) => string | undefined,
): string[] | undefined {
   if (!def.annotations) return undefined;
   const others = contents.filter((candidate) => candidate !== def);
   return (def.annotations.blockNotes ?? [])
      .filter((note) => isOwnNote(note, def, others, textOf))
      .map((note) => note.text ?? "")
      .filter(Boolean);
}

function positionAtOrBefore(
   a: { line: number; character: number },
   b: { line: number; character: number },
): boolean {
   return a.line < b.line || (a.line === b.line && a.character <= b.character);
}

/**
 * Whether a note on `def` was written on `def`'s own statement. A note is
 * written above the statement it annotates, so a note in another file, after
 * the declaration, or above an earlier statement that defines another source
 * (the parent, when `def` copied the parent's notes) is inherited. A
 * statement may define several sources (`source: a is … b is …`), and its
 * note is each one's own: the note is `def`'s when no gap between the
 * definitions written from the note to `def` holds more than comments and
 * annotations, which would be the start of another statement. Kept when either
 * location is missing, as before.
 */
function isOwnNote(
   note: NoteWithLocation,
   def: CompiledSource,
   others: readonly CompiledSource[],
   textOf: (url: string) => string | undefined,
): boolean {
   const at = note.at;
   const own = def.location;
   if (!at?.range || !own?.range || !at.url || !own.url) return true;
   if (at.url !== own.url) return false;
   const noteEnd = at.range.end;
   const ownStart = own.range.start;
   if (!positionAtOrBefore(noteEnd, ownStart)) return false;
   // The definitions written between the note and `def`, in order.
   const between = others
      .map((other) => other.location)
      .filter(
         (location): location is { url: string; range: IrRange } =>
            location !== undefined &&
            location.url === own.url &&
            location.range !== undefined &&
            positionAtOrBefore(noteEnd, location.range.start) &&
            positionAtOrBefore(location.range.end, ownStart),
      )
      .map((location) => location.range)
      .sort((a, b) => (positionAtOrBefore(a.start, b.start) ? -1 : 1));
   if (between.length === 0) return true;
   const text = textOf(own.url);
   // Without the text, any definition between is taken as another
   // statement's.
   if (text === undefined) return false;
   // The note is `def`'s own when every gap from the first definition after
   // it to `def` stays inside one statement: `source: a is … b is … c is …`
   // gives its note to all three, though `b` sits between `a` and `c`.
   const starts = [...between.slice(1).map((range) => range.start), ownStart];
   return between.every((range, i) => {
      const gap = sliceRange(text, { start: range.end, end: starts[i] });
      return gap !== undefined && !startsAnotherStatement(gap);
   });
}

/**
 * Whether the text between two definitions holds anything but whitespace,
 * comments, annotations and the comma that may separate two definitions of
 * one statement: a keyword (`source:`) that starts another statement. Read
 * token by token, so a comment opener inside another comment or an
 * annotation (`// /*`) is part of it, not the start of a block.
 */
// MALLOY-GAP(unfiled): each statement's range in the compiled model's IR
function startsAnotherStatement(between: string): boolean {
   let i = 0;
   while (i < between.length) {
      const pair = between.slice(i, i + 2);
      if (/[\s,]/.test(between[i])) {
         i += 1;
      } else if (pair === "//" || pair === "--" || between[i] === "#") {
         const eol = between.indexOf("\n", i);
         if (eol < 0) return false;
         i = eol + 1;
      } else if (pair === "/*") {
         const close = between.indexOf("*/", i + 2);
         if (close < 0) return false;
         i = close + 2;
      } else {
         return true;
      }
   }
   return false;
}
