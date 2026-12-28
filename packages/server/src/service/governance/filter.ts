// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Filter annotation parsing and query filter injection.
 *
 * Annotation format on a Malloy source:
 *   #(filter) [name=NAME] dimension=DIMENSION_NAME type=[equal|in|like|greater_than|less_than] [implicit] [required]
 *
 * At query time, Publisher injects `+ {where: <clause>}` into the Malloy query
 * based on the provided filter values and the declared filter definitions.
 */

import type { DocumentLocation } from "@malloydata/malloy";
import {
   editDistance,
   payloadsOnRoute,
   type AnnotationFinding,
   type Placement,
} from "../core/annotations/annotation_reader";
import { escapeString, quotedIdentifier } from "../core/malloy_text";
import { parseBounded } from "../core/annotations/motly";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

type FilterType = "equal" | "in" | "like" | "greater_than" | "less_than";

const VALID_FILTER_TYPES = new Set<FilterType>([
   "equal",
   "in",
   "like",
   "greater_than",
   "less_than",
]);

export interface FilterDefinition {
   /** Display name for the filter. Defaults to the dimension name. */
   name: string;
   dimension: string;
   type: FilterType;
   /** Hidden from user/agent summaries; set by infrastructure (e.g. row-level security). */
   implicit: boolean;
   /** Must be provided for every query (or error). */
   required: boolean;
   /**
    * Set on a `required` or `implicit` note that does not parse: why it does
    * not. Such a filter cannot be applied, so the source answers no query
    * until the note is fixed ({@link buildFilterClause} refuses), rather than
    * serving the rows the filter was declared to restrict. An `implicit`
    * filter is set by infrastructure (row-level security), whose value would
    * otherwise match no filter and restrict nothing.
    */
   invalid?: string;
}

/** A `#(filter)` note that does not parse, dropped on its own. */
export interface InvalidFilterNote {
   /** The note as written. */
   annotation: string;
   /** Why it does not parse. */
   message: string;
   /** Whether the note means to be `required` ({@link meansFlag}). */
   required: boolean;
   /** Whether the note means to be `implicit` ({@link meansFlag}). */
   implicit: boolean;
   /** Its `name=`, else its `dimension=`, when the note gives one. */
   name?: string;
}

/**
 * Whether a malformed note makes its source refuse every query: a `required`
 * note, or an `implicit` one (infrastructure sets its value, so dropping it
 * would let a restricting value restrict nothing).
 */
export function refusesSource(note: InvalidFilterNote): boolean {
   return note.required || note.implicit;
}

/** A source's `#(filter)` notes, the well-formed ones and the rest. */
interface ParsedFilterNotes {
   filters: FilterDefinition[];
   invalid: InvalidFilterNote[];
}

/** Filter values provided at query time, keyed by filter name. */
export type FilterParams = Record<string, string | string[]>;

// ---------------------------------------------------------------------------
// Annotation Parsing
// ---------------------------------------------------------------------------

const FILTER_ANNOTATION_PREFIX = "#(filter)";

/**
 * Parse a single `#(filter)` annotation string into a definition.
 * Returns `null` if the string is not a filter annotation.
 * Throws on malformed annotations (missing required fields, bad type).
 */
export function parseFilterAnnotation(
   annotation: string,
): FilterDefinition | null {
   const trimmed = annotation.trim();
   if (!trimmed.startsWith(FILTER_ANNOTATION_PREFIX)) {
      return null;
   }

   const body = trimmed.slice(FILTER_ANNOTATION_PREFIX.length).trim();
   const tokens = tokenize(body);

   let name: string | undefined;
   let dimension: string | undefined;
   let type: FilterType | undefined;
   let implicit = false;
   let required = false;

   for (const token of tokens) {
      if (token.includes("=")) {
         const eqIndex = token.indexOf("=");
         const key = token.slice(0, eqIndex).toLowerCase();
         const value = token.slice(eqIndex + 1);
         switch (key) {
            case "name":
               name = value;
               break;
            case "dimension":
               dimension = value;
               break;
            case "type":
               if (!VALID_FILTER_TYPES.has(value as FilterType)) {
                  throw new Error(
                     `Invalid filter type "${value}". Must be one of: ${[...VALID_FILTER_TYPES].join(", ")}`,
                  );
               }
               type = value as FilterType;
               break;
            default:
               throw new Error(`Unknown filter parameter "${key}"`);
         }
      } else {
         const flag = token.toLowerCase();
         if (flag === "implicit") {
            implicit = true;
         } else if (flag === "required") {
            required = true;
         } else {
            throw new Error(`Unknown filter flag "${token}"`);
         }
      }
   }

   if (!dimension) {
      throw new Error(
         "filter annotation missing required 'dimension' parameter",
      );
   }
   if (!type) {
      throw new Error("filter annotation missing required 'type' parameter");
   }

   return {
      name: name ?? dimension,
      dimension,
      type,
      implicit,
      required,
   };
}

/** The route a filter is declared on: `#(filter)`. */
export const FILTER_ROUTE = "filter";

/**
 * Whether a note declares a filter the query path reads: written
 * `#(filter)`, exactly. What a note means is this module's tokenizer's
 * answer, never another parser's; the registry decides only where a note may
 * sit and what its findings are coded.
 */
export function isFilterNote(text: string): boolean {
   return text.trim().startsWith(FILTER_ANNOTATION_PREFIX);
}

/** A `#(filter)` note whose payload the tag parser cannot read. */
const FILTER_UNPARSEABLE_CODE = "filter-unparseable";
/** A key `#(filter)` does not read. */
const FILTER_UNKNOWN_KEY_CODE = "filter-unknown-key";
/** A `#(filter)` note with a missing or bad value, or where nothing reads it. */
const FILTER_INVALID_CODE = "filter-invalid";

/** Why a `#(filter)` note cannot be read, coded by the registry's codes. */
interface FilterNoteProblem {
   code: typeof FILTER_UNKNOWN_KEY_CODE | typeof FILTER_INVALID_CODE;
   message: string;
}

/**
 * The problem {@link parseFilterAnnotation} finds in a note, coded: an
 * unknown parameter or flag is `filter-unknown-key`, anything else
 * `filter-invalid`. `undefined` for a note it reads, or one on another
 * route.
 */
function filterNoteProblem(annotation: string): FilterNoteProblem | undefined {
   try {
      parseFilterAnnotation(annotation);
      return undefined;
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return {
         code: /^Unknown filter (parameter|flag)/.test(message)
            ? FILTER_UNKNOWN_KEY_CODE
            : FILTER_INVALID_CODE,
         message,
      };
   }
}

/** How a placement is named in a filter finding. */
const PLACED_ON: Readonly<Record<Placement, string>> = {
   model: "the model file",
   source: "a source",
   query: "a named query",
   given: "a given",
   dimension: "a field",
   measure: "a field",
   view: "a view",
   join: "a join",
};

/**
 * The registry's findings on one `#(filter)` note: written anywhere but a
 * source, `filter-invalid` (the JSON form on a field named as the notebook
 * filter-bar setting it is); on a source, the problem
 * {@link filterNoteProblem} finds, `filter-unknown-key` or `filter-invalid`,
 * or, for a note read as written that the tag parser cannot read,
 * `filter-unparseable`. Each fails the load (annotation decision D1) but the
 * JSON filter-bar setting and `filter-unparseable`, which warn.
 */
export function filterNoteFindings(
   text: string,
   placement: Placement | undefined,
   at?: DocumentLocation,
): AnnotationFinding[] {
   const trimmed = text.trim();
   const written = trimmed.split(/\r?\n/, 1)[0] ?? "";
   const where = at ? { at } : {};
   if (placement !== undefined && placement !== "source") {
      const [payload = ""] = payloadsOnRoute([trimmed], FILTER_ROUTE);
      const filterBar = payload.trim().startsWith("{");
      return [
         {
            route: FILTER_ROUTE,
            // The JSON notebook filter-bar setting warns until `#(filter)` is
            // removed at 1.0; any other misplaced note fails the load (D1).
            outcome: filterBar ? "deprecated" : "malformed",
            code: FILTER_INVALID_CODE,
            message: filterBar
               ? `\`${written}\` on ${PLACED_ON[placement]} is a notebook filter-bar setting, which Publisher does not read`
               : `\`${written}\` is on ${PLACED_ON[placement]}, where nothing reads it: a filter is declared above a \`source:\` statement`,
            rewrite: filterBar
               ? "convert the notebook to a report, with a `given:` for each filter bound on the report's tiles (docs/reports.md, docs/givens.md)"
               : "declare a `given:` instead (docs/givens.md), or move the note above the `source:` statement",
            ...where,
         },
      ];
   }
   // On the route, but in a spelling the query path does not read (a block
   // `#|(filter) … |#`, `#[filter]`): nothing applies it.
   if (!isFilterNote(trimmed)) {
      return [
         {
            route: FILTER_ROUTE,
            outcome: "malformed",
            code: FILTER_INVALID_CODE,
            message: `\`${written}\` is not read: only a \`#(filter)\` line is, so this filter does not apply`,
            rewrite:
               "declare a `given:` instead (docs/givens.md), or write the filter as a `#(filter) dimension=… type=…` line",
            ...where,
         },
      ];
   }
   const problem = filterNoteProblem(trimmed);
   if (problem) {
      return [
         {
            route: FILTER_ROUTE,
            outcome: "malformed",
            code: problem.code,
            message: `\`${written}\`: ${problem.message}`,
            rewrite:
               "declare a `given:` instead (docs/givens.md), or write `#(filter) dimension=… type=…`",
            ...where,
         },
      ];
   }
   // Read as written; spelling advice where the tag parser, which a later
   // release may read the route with, cannot read it.
   const [payload = ""] = payloadsOnRoute([trimmed], FILTER_ROUTE);
   const { messages } = parseBounded([`# ${payload}`]);
   if (messages.length === 0) return [];
   return [
      {
         route: FILTER_ROUTE,
         // Read and applied as written: spelling advice, a warning.
         outcome: "deprecated",
         code: FILTER_UNPARSEABLE_CODE,
         message: `\`${written}\` is read as written, but is not tag properties (${messages[0]})`,
         rewrite:
            'declare a `given:` instead (docs/givens.md), or quote the value, as `dimension="a.b"`',
         ...where,
      },
   ];
}

/** The annotation chain a source's `#(filter)` notes are read from. */
export interface FilterNoteSource {
   blockNotes?: { text: string }[];
   inherits?: FilterNoteSource;
}

/**
 * A source's `blockNotes` texts across its `extend` chain, the inherited base's
 * first, so {@link parseFilterNotes} lets an extending source override its base by
 * name. The query path reads filters from here and nowhere else.
 */
export function sourceFilterNotes(
   annotations: FilterNoteSource | undefined,
): string[] {
   const collected: string[][] = [];
   for (let cur = annotations; cur; cur = cur.inherits) {
      if (cur.blockNotes)
         collected.push(cur.blockNotes.map((note) => note.text));
   }
   return collected.reverse().flat();
}

/**
 * Parse a source's `#(filter)` notes one at a time, so a malformed note is
 * dropped alone and the well-formed notes beside it still apply. Keyed by
 * name, so an extending source's notes, which come after the inherited
 * base's, override them; a malformed override leaves the base's filter in
 * place.
 */
export function parseFilterNotes(
   annotations: string[],
   /** Throw when the stack or the memory ran out, which says nothing of a note. */
   throwWhenRanOut = false,
): ParsedFilterNotes {
   const byName = new Map<string, FilterDefinition>();
   const invalid: InvalidFilterNote[] = [];
   for (const annotation of annotations) {
      let parsed: FilterDefinition | null;
      try {
         parsed = parseFilterAnnotation(annotation);
      } catch (error) {
         if (throwWhenRanOut && error instanceof RangeError) throw error;
         invalid.push(invalidNote(annotation, error));
         continue;
      }
      if (parsed) {
         byName.set(parsed.name, parsed);
      }
   }
   return { filters: [...byName.values()], invalid };
}

/**
 * The filters a query must apply: the well-formed definitions, plus one
 * `invalid` entry per malformed `required` or `implicit` note
 * ({@link refusesSource}), which makes {@link buildFilterClause} refuse the
 * source's queries. Any other malformed note is dropped (its warning says
 * so).
 */
export function servedFilters(notes: ParsedFilterNotes): FilterDefinition[] {
   return [
      ...notes.filters,
      ...notes.invalid.filter(refusesSource).map((note) => ({
         name: note.name ?? FILTER_ANNOTATION_PREFIX,
         dimension: "",
         type: "equal" as const,
         implicit: note.implicit,
         required: true,
         invalid: note.message,
      })),
   ];
}

const FALSE_VALUES = new Set(["false", "no", "off", "0"]);

/**
 * Whether a note that does not parse means to carry `flag`. The note is
 * malformed, and what it got wrong may be the flag itself, so read it the
 * way its author most likely meant: the bare flag; the flag given a value
 * that is not false (`required=true`, which the parser refuses as an unknown
 * parameter); or a bare word within two edits of it (`requried`, `implict`).
 * A note that might mean a required or implicit filter refuses its source,
 * rather than being dropped and answering without it.
 */
function meansFlag(tokens: string[], flag: string): boolean {
   return tokens.some((token) => {
      const lower = token.toLowerCase();
      const eq = lower.indexOf("=");
      if (eq === -1) return editDistance(lower, flag) <= 2;
      if (lower.slice(0, eq) !== flag) return false;
      const value = lower.slice(eq + 1).replace(/^["']|["']$/g, "");
      return !FALSE_VALUES.has(value);
   });
}

function invalidNote(annotation: string, error: unknown): InvalidFilterNote {
   const tokens = tokenize(
      annotation.trim().slice(FILTER_ANNOTATION_PREFIX.length).trim(),
   );
   const valueOf = (key: string): string | undefined => {
      const token = tokens.find((t) => t.toLowerCase().startsWith(`${key}=`));
      return token === undefined ? undefined : token.slice(key.length + 1);
   };
   return {
      annotation: annotation.trim(),
      message: error instanceof Error ? error.message : String(error),
      required: meansFlag(tokens, "required"),
      implicit: meansFlag(tokens, "implicit"),
      name: valueOf("name") ?? valueOf("dimension"),
   };
}

// ---------------------------------------------------------------------------
// Filter Clause Generation
// ---------------------------------------------------------------------------

function isBooleanLiteral(v: string): boolean {
   const lower = v.toLowerCase();
   return lower === "true" || lower === "false";
}

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const ISO_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/;

function isDateLiteral(v: string): boolean {
   return ISO_DATE_RE.test(v) || ISO_TIMESTAMP_RE.test(v);
}

/** Booleans unquoted, ISO dates/timestamps as `@YYYY-MM-DD`, else a quoted string. */
function malloyLiteral(v: string): string {
   if (isBooleanLiteral(v)) {
      return v.toLowerCase();
   }
   if (isDateLiteral(v)) {
      return `@${v.slice(0, 10)}`;
   }
   return `'${escapeString(v)}'`;
}

function buildPredicate(
   filter: FilterDefinition,
   value: string | string[],
): string {
   const dim = quotedIdentifier(filter.dimension);

   switch (filter.type) {
      case "equal": {
         const v = Array.isArray(value) ? value[0] : value;
         return `${dim} = ${malloyLiteral(v)}`;
      }
      case "in": {
         const values = Array.isArray(value) ? value : [value];
         if (values.length === 1) {
            return `${dim} = ${malloyLiteral(values[0])}`;
         }
         const conditions = values.map((v) => `${dim} = ${malloyLiteral(v)}`);
         return `(${conditions.join(" or ")})`;
      }
      case "like": {
         const v = Array.isArray(value) ? value[0] : value;
         const escaped = escapeString(v.toLowerCase());
         const pattern =
            escaped.startsWith("%") || escaped.endsWith("%")
               ? escaped
               : `%${escaped}%`;
         return `lower(${dim}) ~ '${pattern}'`;
      }
      case "greater_than": {
         const v = Array.isArray(value) ? value[0] : value;
         return `${dim} > ${malloyLiteral(v)}`;
      }
      case "less_than": {
         const v = Array.isArray(value) ? value[0] : value;
         return `${dim} < ${malloyLiteral(v)}`;
      }
   }
}

/**
 * Whether `params` supplies a value for `filter`: the single definition of
 * "was this filter injected", shared by {@link buildFilterClause} and the
 * binding guard's caller (a filter never injected cannot be misbound).
 */
export function filterHasValue(
   filter: FilterDefinition,
   params: FilterParams,
): boolean {
   if (filter.invalid !== undefined) return false;
   const value = params[filter.name];
   return (
      value !== undefined &&
      value !== null &&
      (Array.isArray(value) ? value.length > 0 : value !== "")
   );
}

/**
 * Build a Malloy `where:` clause body from the filters that have values, or
 * "" when none apply. Throws if a required filter has no value.
 */
export function buildFilterClause(
   filters: FilterDefinition[],
   params: FilterParams,
): string {
   const predicates: string[] = [];

   // A required or implicit filter whose note does not parse cannot be
   // applied: refuse rather than answer without it.
   const unusable = filters.find((filter) => filter.invalid !== undefined);
   if (unusable) {
      throw new FilterValidationError(
         `${unusable.implicit ? "Implicit" : "Required"} filter "${unusable.name}" cannot be applied: its #(filter) annotation is malformed (${unusable.invalid}). Fix the annotation to query this source.`,
      );
   }

   for (const filter of filters) {
      if (!filterHasValue(filter, params)) {
         if (filter.required) {
            throw new FilterValidationError(
               `Required filter "${filter.name}" (dimension: ${filter.dimension}) was not provided`,
            );
         }
         continue;
      }

      predicates.push(
         buildPredicate(filter, validatedValue(filter, params[filter.name])),
      );
   }

   if (predicates.length === 0) {
      return "";
   }

   return predicates.join(" and ");
}

/**
 * `value` as {@link FilterParams} types it, or a {@link FilterValidationError}
 * naming the filter. A request body is JSON, so a value may arrive as a number,
 * a boolean or an object, none of which a predicate is built from.
 */
function validatedValue(
   filter: FilterDefinition,
   value: unknown,
): string | string[] {
   if (typeof value === "string") return value;
   if (Array.isArray(value)) {
      const other = value.find((v) => typeof v !== "string");
      if (other === undefined) return value as string[];
      throw new FilterValidationError(
         `Filter "${filter.name}" takes a string or an array of strings, not an array holding ${jsonTypeOf(other)}`,
      );
   }
   throw new FilterValidationError(
      `Filter "${filter.name}" takes a string or an array of strings, not ${jsonTypeOf(value)}`,
   );
}

/** The JSON type of `value`, with its article. */
function jsonTypeOf(value: unknown): string {
   if (value === null) return "null";
   if (Array.isArray(value)) return "an array";
   switch (typeof value) {
      case "number":
         return "a number";
      case "boolean":
         return "a boolean";
      case "object":
         return "an object";
      default:
         return `a ${typeof value}`;
   }
}

/**
 * Append `+ {where: ...}` to a query; an empty clause leaves it unchanged.
 * The refinement goes on its own line so a trailing `//` or `--` comment in
 * the caller's query cannot swallow it and neutralize the filter.
 */
export function injectFilterRefinement(
   // malloy-text: the caller's own query, refined as written
   query: string,
   // malloy-text: a filter clause the caller's request carries, Malloy as written
   filterClause: string,
): string {
   if (!filterClause) {
      return query;
   }
   return `${query.trimEnd()}\n+ {where: ${filterClause}}`;
}

// ---------------------------------------------------------------------------
// Validation Error
// ---------------------------------------------------------------------------

export class FilterValidationError extends Error {
   constructor(message: string) {
      super(message);
      this.name = "FilterValidationError";
   }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Split on whitespace, respecting quotes: `name="Foo Bar" dimension=status`. */
function tokenize(input: string): string[] {
   const tokens: string[] = [];
   let current = "";
   let inQuote = false;
   let quoteChar = "";

   for (const ch of input) {
      if (inQuote) {
         if (ch === quoteChar) {
            inQuote = false;
         } else {
            current += ch;
         }
      } else if (ch === '"' || ch === "'") {
         inQuote = true;
         quoteChar = ch;
      } else if (ch === " " || ch === "\t") {
         if (current) {
            tokens.push(current);
            current = "";
         }
      } else {
         current += ch;
      }
   }

   if (current) {
      tokens.push(current);
   }

   return tokens;
}
