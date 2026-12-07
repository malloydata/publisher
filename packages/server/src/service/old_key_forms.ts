// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Old key forms: spellings of a Publisher annotation key or value that the
 * key/value style rule replaced, each of which fails the load with its exact
 * rewrite. The rule: snake_case keys; strings and enums quoted; a number
 * unquoted; a list written `["a","b"]` (a scalar still stands for a one-item
 * list); a bare flag means true and `@false` means false; one home per key;
 * durations in letter units (`"30m"`, `"6h"`, `"2d"`).
 *
 * Read from the note's text with MOTLY's own statement parser, because the
 * tag the readers see cannot tell `layout=grid` from `layout="grid"`, nor
 * `lookback=100` from `lookback="100"`: only the text says whether a value
 * was quoted. Text only, with no compiled model, so the standalone scanner
 * that checks stored packages runs the same rules.
 *
 * Author-chosen names are exempt: a given's name under `givens { }` and a
 * `query_metadata.<name>` property are the author's, not Publisher's keys.
 */

// A deep import: the statement parser, which keeps whether a value was
// quoted, is not on the package's public index. package.json pins the
// version exactly, so an upgrade that moves the file is a deliberate change
// that old_key_forms.spec.ts checks.
import { parse } from "@malloydata/motly-ts-parser/build/parser/src/parser";
import type {
   Statement,
   TagValue,
} from "@malloydata/motly-ts-parser/build/parser/src/ast";

/** The code every old key form fails the load with. */
export const ANNOTATION_OLD_KEY_FORM_CODE = "annotation-old-key-form";

/** Where a note was written, as far as the old-form rules care. */
export type OldFormPlacement = "model" | "given" | "field";

/** One old form in a note: what was written, and what to write instead. */
export interface OldKeyForm {
   /** The old form, as `key=value`. */
   written: string;
   /** The fix: `write \`…\`` or `remove \`…\``. */
   rewrite: string;
   /** The 0-based line within the note's payload. */
   line: number;
}

/** A value as written: whether a string was quoted is the point. */
type Written =
   | { kind: "string"; text: string; quoted: boolean }
   | { kind: "number"; text: string }
   | { kind: "boolean"; value: boolean }
   | { kind: "list"; items: Written[] }
   | { kind: "other" };

/** One `key=value` of a note, by its full dotted path; `[]` marks a list entry's properties. */
interface Assignment {
   path: string[];
   value: Written;
   line: number;
}

/** A note's assignments and its flags (`persist`, `preaggregate`, `break`). */
interface ReadNote {
   assignments: Assignment[];
   flags: Set<string>;
}

const NUMBER_TEXT = /^-?\d+(?:\.\d+)?$/;

/** Word units of a duration, and the letter each is written as. */
const WORD_UNITS: Readonly<Record<string, string>> = {
   second: "s",
   seconds: "s",
   minute: "m",
   minutes: "m",
   hour: "h",
   hours: "h",
   day: "d",
   days: "d",
   week: "w",
   weeks: "w",
};

/** Whether the value written at `offset` of `text` (after any `=` and space) opens with a quote. */
function quotedAt(text: string, offset: number): boolean {
   const char = text[offset];
   return char === '"' || char === "'" || text.startsWith("<<<", offset);
}

/** The offset of the value of a `path=value` statement starting at `offset`. */
function valueOffset(text: string, offset: number): number {
   let at = text.indexOf("=", offset);
   if (at < 0) return offset;
   at += 1;
   while (/\s/.test(text[at] ?? "")) at += 1;
   return at;
}

function readValue(value: TagValue, text: string, offset: number): Written {
   if (value.kind === "array") {
      return {
         kind: "list",
         items: value.elements.map((element) =>
            element.value
               ? readValue(element.value, text, element.span.begin.offset)
               : { kind: "other" },
         ),
      };
   }
   const scalar = value.value;
   switch (scalar.kind) {
      case "string":
         return {
            kind: "string",
            text: scalar.value,
            quoted: quotedAt(text, offset),
         };
      case "number":
         return { kind: "number", text: String(scalar.value) };
      case "boolean":
         return { kind: "boolean", value: scalar.value };
      default:
         return { kind: "other" };
   }
}

function walk(
   statements: readonly Statement[],
   prefix: string[],
   text: string,
   out: ReadNote,
): void {
   for (const statement of statements) {
      if (statement.kind === "clearAll") continue;
      const path = [...prefix, ...statement.path];
      if (statement.kind === "define") {
         if (!statement.deleted) out.flags.add(path.join("."));
         continue;
      }
      if (statement.kind === "setEq" || statement.kind === "assignBoth") {
         const offset = valueOffset(text, statement.span.begin.offset);
         out.assignments.push({
            path,
            value: readValue(statement.value, text, offset),
            line: statement.span.begin.line,
         });
         if (statement.value.kind === "array") {
            for (const element of statement.value.elements) {
               if (element.properties) {
                  walk(element.properties, [...path, "[]"], text, out);
               }
            }
         }
      }
      if (statement.properties) walk(statement.properties, path, text, out);
   }
}

/**
 * A starting given's filter literal (`REGION=f'West'`), which MOTLY does not
 * parse, with its `f` blanked: the same length, so every offset still points
 * at the text as written. Givens are the author's, and never checked.
 */
function blankFilterLiterals(payload: string): string {
   return payload.replace(/([=[,]\s*)f(['"])/g, "$1 $2");
}

/** A note's payload read into assignments, or undefined when it does not parse (another check reports that). */
function readNote(note: string): ReadNote | undefined {
   // A block note's payload keeps its closing `|##`.
   const payload = note.replace(/\|##?\s*$/, "");
   for (const text of [payload, blankFilterLiterals(payload)]) {
      try {
         const out: ReadNote = { assignments: [], flags: new Set() };
         walk(parse(text), [], text, out);
         return out;
      } catch {
         // Try the filter-literal rescue the readers use, then give up.
      }
   }
   return undefined;
}

/** A value written back as MOTLY. */
function shown(value: Written): string {
   switch (value.kind) {
      case "string":
         return value.quoted ? JSON.stringify(value.text) : value.text;
      case "number":
         return value.text;
      case "boolean":
         return value.value ? "@true" : "@false";
      case "list":
         return `[${value.items.map(shown).join(", ")}]`;
      default:
         return "…";
   }
}

/** A list of names written as the rule writes it: `["a","b"]`. */
function listOf(names: readonly string[]): string {
   return `[${names.map((n) => JSON.stringify(n)).join(",")}]`;
}

function commaNames(text: string): string[] {
   return text
      .split(",")
      .map((n) => n.trim())
      .filter((n) => n.length > 0);
}

/** `"2 days"` in letter units (`"2d"`), or undefined when it is not a word-unit duration. */
function letterDuration(text: string): string | undefined {
   const match = /^\s*(\d+)\s*([a-z]+)\s*$/.exec(text);
   if (!match || !Object.hasOwn(WORD_UNITS, match[2])) return undefined;
   return `${match[1]}${WORD_UNITS[match[2]]}`;
}

const key = (a: Assignment) => a.path.join(".");
const last = (a: Assignment) => a.path[a.path.length - 1];
const written = (a: Assignment) => `${key(a)}=${shown(a.value)}`;
/** As written inside its block: `layout=grid` within `artifact { }`. */
const leaf = (a: Assignment) => `${last(a)}=${shown(a.value)}`;
const isBare = (v: Written): v is Written & { kind: "string" } =>
   v.kind === "string" && !v.quoted;
const isQuotedNumber = (v: Written) =>
   v.kind === "string" && v.quoted && NUMBER_TEXT.test(v.text);

/**
 * The old forms shared by the materialization routes: a comma-string merge
 * key and a lookback's spelling. `numericLookback` is `#(extract)`'s: there a
 * lookback over a numeric watermark is a number of column units, so
 * `lookback="100"` is a quoted number. Elsewhere a lookback is a duration,
 * which `lookback=100` is not.
 */
function incrementalForms(
   a: Assignment,
   at: string[],
   numericLookback = false,
): OldKeyForm | undefined {
   const name = last(a);
   const head = a.path.slice(0, -1);
   const path = [...at, ...head, name].join(".");
   if (name === "merge_key" && a.value.kind === "string") {
      const names = commaNames(a.value.text);
      if (a.value.text.includes(",")) {
         return {
            written: written(a),
            rewrite: `write \`${path}=${listOf(names)}\``,
            line: a.line,
         };
      }
   }
   if (name === "lookback" && a.value.kind === "string") {
      if (numericLookback && isQuotedNumber(a.value)) {
         return {
            written: written(a),
            rewrite: `write \`${path}=${a.value.text}\``,
            line: a.line,
         };
      }
      const letters = letterDuration(a.value.text);
      if (letters !== undefined) {
         return {
            written: written(a),
            rewrite: `write \`${path}="${letters}"\``,
            line: a.line,
         };
      }
   }
   return undefined;
}

/** `queryMetadata.<name>` (and its block form) spelled in snake_case. */
function queryMetadataForm(a: Assignment, at: number): OldKeyForm | undefined {
   if (a.path[at] !== "queryMetadata") return undefined;
   const path = [
      ...a.path.slice(0, at),
      "query_metadata",
      ...a.path.slice(at + 1),
   ];
   return {
      written: written(a),
      rewrite: `write \`${path.join(".")}=${shown(a.value)}\``,
      line: a.line,
   };
}

/**
 * `#@`: the persistence route. Publisher's keys on `#@ persist` move to
 * `#(materialize)`, so an old form there is rewritten straight to it.
 */
function persistForms(note: ReadNote): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   const preaggregate = note.flags.has("preaggregate");
   for (const a of note.assignments) {
      if (
         preaggregate &&
         key(a) === "grain" &&
         a.value.kind === "string" &&
         a.value.text.includes(",")
      ) {
         out.push({
            written: written(a),
            rewrite: `write \`#(rollup) grain=${listOf(commaNames(a.value.text))}\``,
            line: a.line,
         });
         continue;
      }
      const nested = a.path[0] === "persist" && a.path.length > 1;
      const inner = nested ? a.path.slice(1) : a.path;
      const metadata = inner[0] === "queryMetadata";
      const fixedValue = incrementalForms({ ...a, path: [last(a)] }, []);
      if (!nested && !metadata && !fixedValue) continue;
      const path = metadata ? ["query_metadata", ...inner.slice(1)] : inner;
      const value = fixedValue
         ? /=(.*)`$/.exec(fixedValue.rewrite)![1]
         : shown(a.value);
      out.push({
         written: nested
            ? `persist { ${inner.join(".")}=${shown(a.value)} }`
            : written(a),
         rewrite: `write \`#(materialize) ${path.join(".")}=${value}\``,
         line: a.line,
      });
   }
   return out;
}

/** `#(materialize)` and `#(extract)`. */
function materializeForms(note: ReadNote, extract: boolean): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const metadata = queryMetadataForm(a, 0);
      if (metadata) {
         out.push(metadata);
         continue;
      }
      const incremental = incrementalForms(a, [], extract);
      if (incremental) out.push(incremental);
   }
   return out;
}

/** A bare string where the rule wants it quoted. */
function quoted(a: Assignment): OldKeyForm {
   const value = a.value as { text: string };
   return {
      written: leaf(a),
      rewrite: `write \`${last(a)}=${JSON.stringify(value.text)}\``,
      line: a.line,
   };
}

/** A number written as a string. */
function unquotedNumber(a: Assignment): OldKeyForm {
   const value = a.value as { text: string };
   return {
      written: leaf(a),
      rewrite: `write \`${last(a)}=${value.text}\``,
      line: a.line,
   };
}

/** The properties a tile entry's layout is written with. */
const ENTRY_NUMBERS: ReadonlySet<string> = new Set([
   "colspan",
   "rowspan",
   "row",
   "col",
]);

/** A model's `##` notes: the artifact tag, its sibling grid width, and the model-level materialization knobs. */
function modelForms(note: ReadNote): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const [head, second] = a.path;
      const k = key(a);
      if (head === "queryMetadata") {
         out.push(queryMetadataForm(a, 0)!);
         continue;
      }
      if (head === "materialization" && second === "queryMetadata") {
         out.push({
            written: written(a),
            rewrite: `write \`${["query_metadata", ...a.path.slice(2)].join(".")}=${shown(a.value)}\``,
            line: a.line,
         });
         continue;
      }
      if (k === "autorun" || k === "artifact.autorun") {
         if (a.value.kind === "string") {
            out.push({
               written: leaf(a),
               rewrite:
                  a.value.text === "false"
                     ? "write `autorun=@false`"
                     : "write `autorun`",
               line: a.line,
            });
         }
         continue;
      }
      if (k === "dashboard.columns" && isQuotedNumber(a.value)) {
         out.push(unquotedNumber(a));
         continue;
      }
      if (head !== "artifact" || second === "givens") continue;
      if (
         (k === "artifact.layout" || k === "artifact.title") &&
         isBare(a.value)
      ) {
         out.push(quoted(a));
         continue;
      }
      if (k === "artifact.tiles" && a.value.kind === "list") {
         for (const item of a.value.items) {
            if (!isBare(item)) continue;
            out.push({
               written: `tiles=[… ${item.text} …]`,
               rewrite: `write the entry as \`${JSON.stringify(item.text)}\``,
               line: a.line,
            });
         }
         continue;
      }
      if (second === "tiles" && a.path[2] === "[]" && a.path.length === 4) {
         const property = a.path[3];
         const entry = `tiles=[… { ${property}=${shown(a.value)} } …]`;
         if (property === "kind" && isBare(a.value)) {
            out.push({
               written: entry,
               rewrite: `write \`kind=${JSON.stringify(a.value.text)}\``,
               line: a.line,
            });
         } else if (property === "break" && a.value.kind === "string") {
            out.push({
               written: entry,
               rewrite:
                  a.value.text === "false"
                     ? "remove `break`: an entry with no `break` starts no new row"
                     : "write `break`",
               line: a.line,
            });
         } else if (ENTRY_NUMBERS.has(property) && isQuotedNumber(a.value)) {
            out.push({
               written: entry,
               rewrite: `write \`${property}=${(a.value as { text: string }).text}\``,
               line: a.line,
            });
         }
      }
   }
   return out;
}

/** The properties a given's control is declared with. */
const GIVEN_STRINGS: ReadonlySet<string> = new Set([
   "control",
   "label",
   "description",
   "suggest.query",
   "suggest.source",
   "suggest.dimension",
]);

/** A field's, view's or given's `#` notes: `# drill`, a renderer `# break`, a given's control. */
function fieldForms(note: ReadNote, given: boolean): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const k = key(a);
      if (k === "drill.given" && isBare(a.value)) {
         out.push(quoted(a));
      } else if (k === "drill.to") {
         if (isBare(a.value)) {
            out.push(quoted(a));
         } else if (a.value.kind === "list") {
            const items = a.value.items;
            if (items.some(isBare)) {
               out.push({
                  written: leaf(a),
                  rewrite: `write \`to=${listOf(items.map((i) => (i as { text?: string }).text ?? shown(i)))}\``,
                  line: a.line,
               });
            }
         }
      } else if (k === "break") {
         const off =
            (a.value.kind === "boolean" && !a.value.value) ||
            (a.value.kind === "string" && a.value.text === "false");
         if (off) {
            out.push({
               written: leaf(a),
               rewrite: "remove `# break`; the renderer reads it as on",
               line: a.line,
            });
         }
      } else if (k === "colspan" && isQuotedNumber(a.value)) {
         out.push(unquotedNumber(a));
      } else if (
         given &&
         (k === "range_min" || k === "range_max") &&
         isQuotedNumber(a.value)
      ) {
         out.push(unquotedNumber(a));
      } else if (given && GIVEN_STRINGS.has(k) && isBare(a.value)) {
         out.push(quoted(a));
      }
   }
   return out;
}

/**
 * The old key forms in one note, given its route (`"@"`, `"materialize"`,
 * `""` for a MOTLY tag) and its payload. `placement` says where a MOTLY tag
 * was written; unknown, a `#` note is checked as a field's, and as a given's
 * when it declares a control.
 */
export function oldKeyForms(note: {
   route: string;
   payload: string;
   placement?: OldFormPlacement;
}): OldKeyForm[] {
   if (!["@", "materialize", "extract", ""].includes(note.route)) return [];
   const read = readNote(note.payload);
   if (!read) return [];
   switch (note.route) {
      case "@":
         return persistForms(read);
      case "materialize":
      case "extract":
         return materializeForms(read, note.route === "extract");
      default:
         if (note.placement === "model") return modelForms(read);
         return fieldForms(
            read,
            note.placement === "given" ||
               (note.placement === undefined &&
                  read.assignments.some((a) =>
                     ["control", "suggest"].includes(a.path[0]),
                  )),
         );
   }
}

/** One old form as a load failure's message. */
export function oldKeyFormMessage(form: OldKeyForm): string {
   return `\`${form.written}\` is an old key form, which no longer loads`;
}
