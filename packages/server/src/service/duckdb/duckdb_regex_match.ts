// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where DuckDB SQL uses `~` or `!~` as the regular expression match, read
 * off the statement gate's own tokenizer (duckdb_lockdown.ts), so a `~` in a
 * string, a quoted name or a comment is none. Used by the
 * `duckdb-regex-partial-match` warning (model/duckdb_regex_operator.ts).
 */

import { tokenizeDuckDBSQL } from "./duckdb_lockdown";

/** One use, by its offset in the SQL. */
export interface DuckDBRegexMatch {
   operator: "~" | "!~";
   start: number;
}

/**
 * The characters DuckDB reads as one operator while they touch: `~~*`, `@~`
 * and `&~` are operators of their own, never a `~` beside another one.
 */
const OPERATOR_CHARS = new Set("~!@^&|+-*/%<>=");

/**
 * The words an expression can follow and that no column can be called without
 * quotes, so a `~` after one is the prefix bitwise not. After any other word
 * it is read as the match: `between`, `if` and `rows` can be columns, and a
 * needless warning is better than a missed one. Checked against DuckDB
 * (duckdb_regex_match.spec.ts).
 */
const BEFORE_EXPRESSION: ReadonlySet<string> = new Set([
   "all",
   "and",
   "by",
   "case",
   "distinct",
   "else",
   "for",
   "from",
   "glob",
   "having",
   "ilike",
   "in",
   "like",
   "limit",
   "not",
   "offset",
   "on",
   "or",
   "qualify",
   "returning",
   "select",
   "then",
   "to",
   "when",
   "where",
]);

/** Every use of `~` and `!~` as the match operator in `sql`, in order. */
export function duckDBRegexMatches(sql: string): DuckDBRegexMatch[] {
   if (!sql.includes("~")) return [];
   const found: DuckDBRegexMatch[] = [];
   const tokens = tokenizeDuckDBSQL(sql);
   /** Whether what was just read ends a value, so an operator after it is infix. */
   let afterValue = false;
   /** Whether a `.` was just read: any word after one is a name (`msg.from`). */
   let afterDot = false;
   for (let k = 0; k < tokens.length; k++) {
      const token = tokens[k];
      if (token.kind === "comment") continue;
      const named = afterDot;
      afterDot = token.kind === "punct" && token.value === ".";
      if (token.kind === "string") {
         afterValue = true;
         continue;
      }
      if (token.kind === "word") {
         afterValue =
            named ||
            token.quoted === true ||
            !BEFORE_EXPRESSION.has(token.value);
         continue;
      }
      if (!OPERATOR_CHARS.has(token.value)) {
         // A closing bracket, a digit, or the `?` of a parameter.
         afterValue = /[)\]}0-9?]/.test(token.value);
         continue;
      }
      let operator = token.value;
      while (
         tokens[k + 1]?.kind === "punct" &&
         OPERATOR_CHARS.has(tokens[k + 1].value) &&
         tokens[k + 1].start === tokens[k].start + 1
      ) {
         operator += tokens[++k].value;
      }
      if (afterValue && (operator === "~" || operator === "!~")) {
         found.push({ operator, start: token.start });
      }
      // `t.* ~ 'a'` picks columns by name: any part in 1.5.5 too, no match.
      afterValue = false;
   }
   return found;
}
