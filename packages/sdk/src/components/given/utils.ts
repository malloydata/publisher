// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Given } from "../../client";
import { readProseNote } from "../../utils/annotationRoute";

/**
 * A given's helper text, the one description an author writes for it, read in
 * this order:
 *
 * 1. its `#(doc)` notes (and Malloy's `#"` doc string), the description every
 *    other object takes, so a given is described the way a field is;
 * 2. else `given.description`, where the server puts the text of a deprecated
 *    spelling;
 * 3. else a deprecated `#(description="…")` or `#(description) …` note
 *    ({@link deprecatedDescriptionNote}).
 *
 * The deprecated spellings are read until 0.31.0 refuses a new publish with them. Any other note on the
 * given (`#(secure)`, a host's own route) is not a description and never
 * shows. Undefined when the given has none of the three.
 */
export function givenHelperText(given: Given): string | undefined {
   const docs: string[] = [];
   const legacy: string[] = [];
   for (const raw of given.annotations ?? []) {
      const trimmed = raw.trim();
      const note = readProseNote(trimmed);
      if (note?.route === "doc" || note?.route === '"') {
         if (note.payload.trim()) docs.push(note.payload.trim());
         continue;
      }
      const old = deprecatedDescriptionNote(trimmed);
      if (old) legacy.push(old);
   }
   if (docs.length > 0) return docs.join("\n");
   if (given.description) return given.description;
   return legacy.length > 0 ? legacy.join("\n") : undefined;
}

/**
 * The text of a deprecated description note on a given,
 * `#(description="…")` or `#(description) …`; undefined for any other note,
 * and `""` for one that says nothing.
 */
export function deprecatedDescriptionNote(note: string): string | undefined {
   const trimmed = note.trim();
   const glued =
      /^#\(\s*description\s*=\s*(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1\s*\)/i.exec(
         trimmed,
      );
   if (glued) return glued[2].replace(/\\(.)/g, "$1").trim();
   const routed = /^#\(\s*description\s*\)(.*)$/is.exec(trimmed);
   return routed?.[1]
      .trim()
      .replace(/^(["'])(.*)\1$/s, "$2")
      .trim();
}

/**
 * Render a given's `default` (a raw Malloy source literal) for display in the
 * input as placeholder / helper text. Returns undefined when there is no
 * default to show.
 *
 * The server surfaces `Given.default` exactly as written in the model — one
 * literal per type, e.g. `'WN'` / `"WN"` (string), `2003` (number), `true`
 * (boolean), `@2024-01-01` (date), `f'WN'` (filter). For display we unquote
 * string literals, drop the date `@` sigil, and unwrap single-value filter
 * literals so the user sees `WN` / `2024-01-01` rather than the raw source form.
 * Non-string scalars (number, boolean) and anything we don't special-case are
 * shown verbatim.
 *
 * This only affects what the user *sees* — the value stays empty, so leaving
 * the field blank still means "use the model default" (the server fills it in).
 */
export function renderGivenDefault(
   type: string | undefined,
   rawDefault: string | undefined,
): string | undefined {
   if (!rawDefault) return undefined;
   const literal = rawDefault.trim();
   if (!literal) return undefined;

   const givenType = type ?? "string";

   if (
      givenType === "date" ||
      givenType === "timestamp" ||
      givenType === "timestamptz"
   ) {
      // `@2024-01-01` -> `2024-01-01`
      return literal.replace(/^@/, "");
   }

   if (givenType.startsWith("filter<")) {
      // Drop the filter-literal `f` prefix. A filter value is an expression, not
      // a plain string, so only unquote when it's a single simple quoted literal
      // (`f'WN'` -> `WN`); leave a compound expression (`f'WN','AA'`) verbatim
      // rather than mangling it by stripping the outermost quotes.
      const expr = literal.replace(/^f(?=['"])/, "");
      const single = expr.match(/^'([^'\\]*)'$/) ?? expr.match(/^"([^"\\]*)"$/);
      return single ? single[1] : expr;
   }

   if (givenType === "string") {
      return unquoteStringLiteral(literal);
   }

   // number, boolean, array, or unknown: show the literal as authored.
   return literal;
}

/**
 * Strip the surrounding quotes from a Malloy string literal — single (`'WN'`)
 * or double (`"WN"`), both valid Malloy string forms — and decode its escapes.
 * Malloy strings use JSON-style backslash escapes (`\'`, `\"`, `\\`, `\n`),
 * not SQL-style doubled quotes (see ParseUtil.parseString in @malloydata).
 * Leaves a non-quoted input untouched.
 */
function unquoteStringLiteral(literal: string): string {
   const quote = literal[0];
   if (
      literal.length >= 2 &&
      (quote === "'" || quote === '"') &&
      literal[literal.length - 1] === quote
   ) {
      return literal.slice(1, -1).replace(/\\(["'\\ntr])/g, (_match, c) => {
         if (c === "n") return "\n";
         if (c === "t") return "\t";
         if (c === "r") return "\r";
         return c; // \" \' \\ -> the bare character
      });
   }
   return literal;
}
