// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BadRequestError } from "../../errors";

/** One lexical token of DuckDB SQL. Comments are kept, as text the gate re-reads. */
export type Token = {
   kind: "word" | "string" | "comment" | "punct";
   value: string;
   /** Where its text lies: `sql.slice(start, end)`. */
   start: number;
   end: number;
};

/**
 * Whitespace as DuckDB reads it, as the inside of a regular-expression
 * character class: tab, line feed, form feed, carriage return and space,
 * U+00A0, U+2000–U+200B, U+202F, U+205F, U+2060, U+3000 and U+FEFF; and a
 * vertical tab, which DuckDB skips before a statement and refuses inside
 * one. Not JavaScript's `\s`: DuckDB reads U+1680, U+2028 and U+2029 as
 * identifier characters. Checked against DuckDB (duckdb_lockdown.spec.ts).
 */
export const DUCKDB_SPACE_CHARS =
   "\\t\\n\\v\\f\\r \\u00a0\\u2000-\\u200b\\u202f\\u205f\\u2060\\u3000\\ufeff";

const DUCKDB_SPACE = new RegExp(`[${DUCKDB_SPACE_CHARS}]`);

/** Whether `c` starts a DuckDB identifier: a letter, `_`, or non-ASCII other than whitespace. */
function isIdentStart(c: string): boolean {
   return /[A-Za-z_]/.test(c) || (c >= "\u0080" && !DUCKDB_SPACE.test(c));
}

/** Whether `c` continues a DuckDB identifier: as {@link isIdentStart}, or a digit or `$`. */
function isIdentChar(c: string): boolean {
   return /[0-9$]/.test(c) || isIdentStart(c);
}

/**
 * The `--` comment (ended by `\n` or `\r`) or nested block comment starting at
 * `i`, with its text and the index just past it; undefined when none starts
 * there. An unterminated block comment runs to the end.
 */
function commentAt(
   sql: string,
   i: number,
): { value: string; end: number } | undefined {
   const n = sql.length;
   if (sql[i] === "-" && sql[i + 1] === "-") {
      let end = i + 2;
      while (end < n && sql[end] !== "\n" && sql[end] !== "\r") end++;
      return { value: sql.slice(i + 2, end), end };
   }
   if (sql[i] === "/" && sql[i + 1] === "*") {
      let depth = 1;
      let end = i + 2;
      while (end < n && depth > 0) {
         if (sql[end] === "/" && sql[end + 1] === "*") {
            depth++;
            end += 2;
         } else if (sql[end] === "*" && sql[end + 1] === "/") {
            depth--;
            end += 2;
         } else {
            end++;
         }
      }
      return { value: sql.slice(i + 2, end), end };
   }
   return undefined;
}

/**
 * The first bare word of `sql` (lowercased) past leading whitespace and
 * comments, or undefined when it starts with anything else. Linear in the
 * text, and reads comments as the tokenizer does.
 */
export function firstDuckDBWord(sql: string): string | undefined {
   let i = 0;
   while (i < sql.length) {
      const comment = commentAt(sql, i);
      if (comment) {
         i = comment.end;
      } else if (DUCKDB_SPACE.test(sql[i])) {
         i++;
      } else {
         break;
      }
   }
   if (i >= sql.length || !isIdentStart(sql[i])) return undefined;
   let end = i + 1;
   while (end < sql.length && isIdentChar(sql[end])) end++;
   return sql.slice(i, end).toLowerCase();
}

/** The single-character escapes of an `E'…'` string, as DuckDB decodes them. */
const E_STRING_ESCAPES: Readonly<Record<string, string>> = {
   b: "\b",
   f: "\f",
   n: "\n",
   r: "\r",
   t: "\t",
};

/**
 * The character an `E'…'` string's backslash escape at `i` stands for, and
 * where the text after it starts, decoded as DuckDB decodes it: `\xHH` (one
 * or two hex digits), `\NNN` (one to three octal digits), `\b \f \n \r
 * \t`, and any other character standing for itself.
 */
function eStringEscapeAt(
   sql: string,
   i: number,
): { char: string; end: number } {
   const hex = /^x([0-9a-fA-F]{1,2})/.exec(sql.slice(i + 1, i + 4));
   if (hex) {
      return {
         char: String.fromCharCode(parseInt(hex[1], 16)),
         end: i + 2 + hex[1].length,
      };
   }
   const octal = /^[0-7]{1,3}/.exec(sql.slice(i + 1, i + 4));
   if (octal) {
      return {
         char: String.fromCharCode(parseInt(octal[0], 8)),
         end: i + 1 + octal[0].length,
      };
   }
   const next = sql[i + 1];
   return { char: E_STRING_ESCAPES[next] ?? next, end: i + 2 };
}

/**
 * DuckDB's lexical grammar, as far as the gate needs it: `--` comments (ended
 * by `\n` or `\r`, as DuckDB's scanner ends them) and nested block comments,
 * string literals (`'…'` with `''`, `E'…'` with backslash escapes,
 * `$tag$…$tag$` with any identifier characters in the tag, digits and
 * non-ASCII included), quoted identifiers (`"…"` with `""`) and bare words,
 * lowercased (DuckDB resolves both without regard to case), and everything
 * else one character of punctuation. Comments and strings are returned with
 * their text, which the gate re-reads as code: a construct this lexer reads
 * differently from DuckDB hides nothing.
 */
export function tokenizeDuckDBSQL(sql: string): Token[] {
   const tokens: Token[] = [];
   let i = 0;
   const n = sql.length;
   const add = (kind: Token["kind"], value: string, start: number) =>
      tokens.push({ kind, value, start, end: i });
   while (i < n) {
      const start = i;
      const c = sql[i];
      const comment = commentAt(sql, i);
      if (DUCKDB_SPACE.test(c)) {
         i++;
      } else if (comment) {
         i = comment.end;
         add("comment", comment.value, start);
      } else if (
         c === "'" ||
         ((c === "e" || c === "E") && sql[i + 1] === "'")
      ) {
         const escapes = c !== "'";
         i += escapes ? 2 : 1;
         let value = "";
         while (i < n) {
            if (escapes && sql[i] === "\\" && i + 1 < n) {
               const escape = eStringEscapeAt(sql, i);
               value += escape.char;
               i = escape.end;
            } else if (sql[i] === "'" && sql[i + 1] === "'") {
               value += "'";
               i += 2;
            } else if (sql[i] === "'") {
               i++;
               break;
            } else {
               value += sql[i++];
            }
         }
         add("string", value, start);
      } else if (c === "$" && dollarTagAt(sql, i) !== undefined) {
         const tag = dollarTagAt(sql, i)!;
         const end = sql.indexOf(tag, i + tag.length);
         const stop = end < 0 ? n : end;
         i = end < 0 ? n : end + tag.length;
         add("string", sql.slice(start + tag.length, stop), start);
      } else if (c === '"') {
         i++;
         let value = "";
         while (i < n) {
            if (sql[i] === '"' && sql[i + 1] === '"') {
               value += '"';
               i += 2;
            } else if (sql[i] === '"') {
               i++;
               break;
            } else {
               value += sql[i++];
            }
         }
         add("word", value.toLowerCase(), start);
      } else if (isIdentStart(c)) {
         let j = i + 1;
         while (j < n && isIdentChar(sql[j])) j++;
         i = j;
         add("word", sql.slice(start, i).toLowerCase(), start);
      } else {
         i++;
         add("punct", c, start);
      }
   }
   return tokens;
}

/**
 * The `$tag$` opening a dollar-quoted string at `i`, if one does: never with
 * a leading digit, since DuckDB reads `$1` as a parameter.
 */
function dollarTagAt(sql: string, i: number): string | undefined {
   let j = i + 1;
   if (/[0-9]/.test(sql[j] ?? "")) return undefined;
   // DuckDB's tag characters: any non-ASCII one, its spaces included; never `$`.
   while (j < sql.length && /[A-Za-z0-9_\u0080-\uffff]/.test(sql[j])) j++;
   return sql[j] === "$" ? sql.slice(i, j + 1) : undefined;
}

/** The characters DuckDB's lexer reads as one operator, however many there are in a row. */
const OPERATOR_CHARS = "~!@#^&|`?+-*/%<>=";

/** How many operator characters and block comments a statement may hold with nothing between them. */
const MAX_OPERATORS_IN_A_ROW = 100;

/** A space outside ASCII, as {@link DUCKDB_SPACE} reads it. */
const WIDE_SPACE = new RegExp(`(?![\\0-\\x7f])${DUCKDB_SPACE.source}`);

/**
 * Throws a 400 when `sql` holds more than {@link MAX_OPERATORS_IN_A_ROW}
 * operator characters and block comments with nothing between them, which
 * neither a person nor Malloy writes. A string, a quoted name and the text of
 * a comment do not count, but a `/*` inside a comment does.
 */
export function assertOperatorRunsParse(sql: string): void {
   if (longestOperatorRun(sql) <= MAX_OPERATORS_IN_A_ROW) return;
   throw new BadRequestError(
      `The SQL has more than ${MAX_OPERATORS_IN_A_ROW} operator characters or comments in a row with nothing between them. Put a space between them, or remove the ones it does not need.`,
   );
}

/** The most operators and block comments `sql` holds in a row, as {@link assertOperatorRunsParse} counts them. */
function longestOperatorRun(sql: string): number {
   // Almost no SQL has a run this long even in its raw text, so almost none is
   // read a second time.
   let raw = 0;
   let longestRaw = 0;
   for (let i = 0; i < sql.length; i++) {
      raw = OPERATOR_CHARS.includes(sql[i]) ? raw + 1 : 0;
      if (raw > longestRaw) longestRaw = raw;
   }
   if (longestRaw <= MAX_OPERATORS_IN_A_ROW) return longestRaw;
   // DuckDB may end a string elsewhere than the tokenizer in two texts, and a
   // string's text counts there too: here, a `$tag$` that holds a wide space.
   if (sql.includes("$") && WIDE_SPACE.test(sql)) return longestRaw;

   let longest = 0;
   let run = 0;
   let runEnd = 0; // where the run counted so far ends
   let escapesEnd = -1; // the end of an `E'…'` string only line comments follow
   for (const { kind, value, start, end } of tokenizeDuckDBSQL(sql)) {
      // And here, an `E'…'` string a line break and a second quoted part
      // continue, with its escapes still in force.
      if (kind === "string" && sql[start] === "'" && escapesEnd >= 0) {
         if (/[\n\r]/.test(sql.slice(escapesEnd, start))) return longestRaw;
      }
      if (kind === "string") {
         escapesEnd = /e/i.test(sql[start]) ? end : -1;
      } else if (kind !== "comment" || sql[start] === "/") {
         escapesEnd = -1;
      }
      if (start !== runEnd) run = 0;
      runEnd = end;
      if (kind === "punct" && OPERATOR_CHARS.includes(value)) {
         run++;
      } else if (kind === "comment" && sql[start] === "/") {
         for (let i = start; i < end; i++) {
            if (sql[i] === "/" && sql[i + 1] === "*") {
               run++;
               i++;
            } else if (!OPERATOR_CHARS.includes(sql[i])) {
               run = 0;
            }
            if (run > longest) longest = run;
         }
      } else {
         run = 0;
      }
      if (run > longest) longest = run;
   }
   return longest;
}
