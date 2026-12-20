// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Old key forms: spellings of a Publisher annotation key or value that the
 * key/value style rule replaced, each of which fails the load with its exact
 * rewrite: a comma string where a list goes, the camelCase `queryMetadata`,
 * a key inside `#@ persist { }`, a number written as a string, and a
 * duration in word units; and a `## query_metadata` or `#@ query_metadata`
 * property that is not a plain name with a string value.
 *
 * Read from the note's text with MOTLY's own statement parser, because the
 * tag the readers see cannot tell `lookback=100` from `lookback="100"`: only
 * the text says whether a value was quoted. Text only, with no compiled model, so the standalone scanner
 * that checks stored packages runs the same rules.
 *
 * Author-chosen names are exempt: a given's name under `givens { }` and a
 * `query_metadata.<name>` property are the author's, not Publisher's keys.
 */

import {
   PLAIN_PROPERTY,
   QUERY_METADATA_BAD_VALUE_CODE,
   queryMetadataValueProblem,
} from "../../materialization/domain/query_metadata_group";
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
interface OldKeyForm {
   /** The old form, as `key=value`. */
   written: string;
   /** The fix: `write \`…\`` or `remove \`…\``. */
   rewrite: string;
   /** The 0-based line within the note's payload. */
   line: number;
   /**
    * The code and message it fails the load with, when not an old form's
    * own: a value the key's grammar refuses (`annotation-bad-value`).
    */
   code?: string;
   message?: string;
}

/** A value as written: whether a string was quoted is the point. */
type Written =
   | { kind: "string"; text: string; quoted: boolean }
   | { kind: "number"; text: string; raw: string }
   | { kind: "boolean"; value: boolean; raw: string }
   | { kind: "date"; raw: string }
   | { kind: "list"; items: Written[] }
   | { kind: "other" };

/** One `key=value` of a note, by its full dotted path; `[]` marks a list entry's properties. */
interface Assignment {
   path: string[];
   value: Written;
   line: number;
}

/** A note's assignments. */
interface ReadNote {
   assignments: Assignment[];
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

/** A scalar's text exactly as written, from `offset` to the end of its token. */
function rawAt(text: string, offset: number): string {
   return /^[^\s{}[\],]*/.exec(text.slice(offset))![0];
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
         return {
            kind: "number",
            text: String(scalar.value),
            raw: rawAt(text, offset),
         };
      case "boolean":
         return {
            kind: "boolean",
            value: scalar.value,
            raw: rawAt(text, offset),
         };
      case "date":
         return { kind: "date", raw: rawAt(text, offset) };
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
      if (statement.kind === "define") continue;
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
         const out: ReadNote = { assignments: [] };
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
      case "date":
         return value.raw;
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
/** As written inside its block: `columns="12"` within `dashboard { }`. */
const leaf = (a: Assignment) => `${last(a)}=${shown(a.value)}`;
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
 * A `query_metadata.<name>` that is not a plain name with a string value:
 * a name that is not plain (`cost-center`, `1abc`) or nested (`a.b`), a
 * list, or a number, a boolean or a date, as on `#(materialize)` and
 * `#(extract)`. A scalar is rewritten quoted as written (`0042` stays
 * `"0042"`, a long id keeps every digit a number would round away), a
 * boolean as its word.
 */
function invalidQueryMetadata(a: Assignment): OldKeyForm | undefined {
   if (a.path[0] !== "query_metadata" || a.path.length < 2) return undefined;
   const name = a.path[1];
   const invalid = (rewrite: string, written = shownAssignment(a)) => ({
      written,
      rewrite,
      line: a.line,
      code: QUERY_METADATA_BAD_VALUE_CODE,
      message: queryMetadataValueProblem(name),
   });
   if (a.path.length > 2 || !PLAIN_PROPERTY.test(name)) {
      return invalid(
         "rename it to a plain name: a letter or underscore, then letters, digits and underscores",
      );
   }
   const v = a.value;
   if (v.kind === "list") return invalid("write one string value");
   if (v.kind !== "number" && v.kind !== "boolean" && v.kind !== "date") {
      return undefined;
   }
   const text = v.kind === "boolean" ? String(v.value) : v.raw;
   const path = a.path.join(".");
   return invalid(
      `write \`${path}=${JSON.stringify(text)}\``,
      `${path}=${v.raw}`,
   );
}

/** `path=value` as written, for a finding. */
function shownAssignment(a: Assignment): string {
   return `${a.path.join(".")}=${shown(a.value)}`;
}

/**
 * `#@`: the persistence route. Publisher's keys on `#@ persist` move to
 * `#(materialize)`, so an old form there is rewritten straight to it.
 */
function persistForms(note: ReadNote): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const typed = invalidQueryMetadata(a);
      if (typed) {
         out.push(typed);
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
      const typed = invalidQueryMetadata(a);
      if (typed) {
         out.push(typed);
         continue;
      }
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

/**
 * A model's `##` notes: query metadata's old spellings, and a number written
 * as a string in the grid width or a tile entry's layout.
 */
function modelForms(note: ReadNote): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const [head, second] = a.path;
      const typed = invalidQueryMetadata(a);
      if (typed) {
         out.push(typed);
      } else if (head === "queryMetadata") {
         out.push(queryMetadataForm(a, 0)!);
      } else if (head === "materialization" && second === "queryMetadata") {
         out.push({
            written: written(a),
            rewrite: `write \`${["query_metadata", ...a.path.slice(2)].join(".")}=${shown(a.value)}\``,
            line: a.line,
         });
      } else if (key(a) === "dashboard.columns" && isQuotedNumber(a.value)) {
         out.push(unquotedNumber(a));
      } else if (
         head === "artifact" &&
         second === "tiles" &&
         a.path[2] === "[]" &&
         a.path.length === 4 &&
         ENTRY_NUMBERS.has(a.path[3]) &&
         isQuotedNumber(a.value)
      ) {
         out.push({
            written: `tiles=[… { ${a.path[3]}=${shown(a.value)} } …]`,
            rewrite: `write \`${a.path[3]}=${(a.value as { text: string }).text}\``,
            line: a.line,
         });
      }
   }
   return out;
}

/** A field's, view's or given's `#` notes: a number written as a string. */
function fieldForms(note: ReadNote, given: boolean): OldKeyForm[] {
   const out: OldKeyForm[] = [];
   for (const a of note.assignments) {
      const k = key(a);
      if (!isQuotedNumber(a.value)) continue;
      if (
         k === "colspan" ||
         (given && (k === "range_min" || k === "range_max"))
      ) {
         out.push(unquotedNumber(a));
      }
   }
   return out;
}

/**
 * The old key forms in one note, given its route (`"@"`, `"materialize"`,
 * `""` for a MOTLY tag) and its payload. `placement` says where a MOTLY tag
 * was written; unknown, a `#` note is checked as a field's, and as a given's
 * when it declares a control or a range.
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
                     ["control", "suggest", "range_min", "range_max"].includes(
                        a.path[0],
                     ),
                  )),
         );
   }
}

/**
 * The note, of `payloads` in order, that last writes
 * `query_metadata.<property>` (as MOTLY reads each one: the dotted, spaced
 * and block forms alike), with the typed-value form it writes there, if any
 * (its line within that note, and the value to write). Undefined when no
 * note writes it.
 */
export function lastQueryMetadataWrite(
   payloads: readonly string[],
   property: string,
): { index: number; form?: OldKeyForm } | undefined {
   for (let index = payloads.length - 1; index >= 0; index--) {
      const read = readNote(payloads[index]);
      const writes = read?.assignments.filter(
         (a) => a.path[0] === "query_metadata" && a.path[1] === property,
      );
      if (!writes?.length) continue;
      const last = writes[writes.length - 1];
      const form = invalidQueryMetadata(last);
      return { index, ...(form ? { form } : {}) };
   }
   return undefined;
}

/** One old form as a load failure's message. */
export function oldKeyFormMessage(form: OldKeyForm): string {
   return `\`${form.written}\` is an old key form, which no longer loads`;
}
