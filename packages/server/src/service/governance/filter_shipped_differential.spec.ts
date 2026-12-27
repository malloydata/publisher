// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// DEPRECATED FEATURE COVERAGE — delete together with `#(filter)`.

/**
 * What a `#(filter)` note means is the query path's tokenizer's answer, and
 * it must not move: a note that loses `required` lets its source answer
 * unfiltered. This differential pins the reader against the parser as it
 * shipped (copied below, frozen) over spellings a stricter parser reads
 * differently: an empty value before a flag, a `#` comment, a `-` prefix,
 * mixed case, dotted and hyphenated values, `@env.` and `$` text.
 */
import { describe, expect, it } from "bun:test";
import {
   parseFilterNotes,
   servedFilters,
   type FilterDefinition,
} from "./filter";

type Spec = FilterDefinition;

type FilterType = FilterDefinition["type"];

const FILTER_ANNOTATION_PREFIX = "#(filter)";

const VALID_FILTER_TYPES = new Set<FilterType>([
   "equal",
   "in",
   "like",
   "greater_than",
   "less_than",
]);

function mainParse(annotation: string): Spec | null {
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

const CORPUS = [
   "#(filter) dimension=a type=equal",
   "#(filter) dimension=a type=equal required",
   "#(filter) dimension=a type=equal implicit required",
   "#(filter) dimension=a type=equal name= required",
   "#(filter) dimension=a type=equal # required",
   "#(filter) dimension=a type=equal -required",
   "#(filter) dimension=a type=equal Required",
   "#(filter) dimension=a type=equal IMPLICIT",
   "#(filter) Dimension=a Type=equal NAME=x",
   "#(filter) DIMENSION=a TYPE=in REQUIRED",
   "#(filter) dimension=a.b type=equal required",
   "#(filter) dimension=status-code type=in",
   "#(filter) dimension=a type=equal name=@env.X",
   "#(filter) dimension=$x type=equal required",
   '#(filter) name="Customer ID" dimension=customer_id type=equal implicit required',
   "#(filter) name='My Filter' dimension=col type=like",
   "  #(filter)   dimension=status   type=equal   required  ",
   "#(filter) dimension=a type=between required",
   "#(filter) dimension=a type=equl required",
   "#(filter) dimension=a type=equal requried",
   "#(filter) dimension=a type=equal required=true",
   '#(filter) dimension=a type=equal required="yes"',
   "#(filter) dimension=a type=equal required=false",
   "#(filter) dimension=a type=equal implict",
   "#(filter) dimension=a type=equal foo=bar",
   "#(filter) dimension=a type=equal banana",
   "#(filter) type=equal required",
   "#(filter) dimension=a required",
   "#(filter) dimension=a, type=equal",
   '#(filter) {"type": "Star"}',
   "#(filter)dimension=a type=equal required",
   "#(filter) dimension=a type=greater_than",
   "#(filter) dimension=a type=less_than implicit",
   "#(doc) dimension=a type=equal required",
];

/** What the shipped parser made of a note: a spec, or `invalid`. */
function shipped(note: string): Spec | "invalid" | null {
   try {
      return mainParse(note);
   } catch {
      return "invalid";
   }
}

describe("#(filter) reads every note as it shipped", () => {
   it.each(CORPUS)("%s", (note) => {
      const want = shipped(note);
      const parsed = parseFilterNotes([note]);
      if (want === null) {
         expect(parsed).toEqual({ filters: [], invalid: [] });
      } else if (want === "invalid") {
         expect(parsed.filters).toEqual([]);
         expect(parsed.invalid).toHaveLength(1);
      } else {
         expect(parsed.filters).toEqual([want]);
         expect(parsed.invalid).toEqual([]);
      }
   });

   it("keeps a source refusing its queries wherever a note meant required", () => {
      for (const note of [
         "#(filter) dimension=a type=equal name= required",
         "#(filter) dimension=a type=equal # required",
         "#(filter) dimension=a type=equal -required",
         "#(filter) dimension=a type=equal Required",
      ]) {
         const served = servedFilters(parseFilterNotes([note]));
         expect([note, served.some((f) => f.required)]).toEqual([note, true]);
      }
   });
});
