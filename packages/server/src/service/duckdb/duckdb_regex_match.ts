// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where DuckDB SQL uses `~`, `!~`, `~*` or `!~*` as the regular expression
 * match, or picks columns with one (`* ~ 'x'`) or with `* SIMILAR TO`, read
 * off the statement gate's own tokenizer (duckdb_lockdown.ts), so a `~` in a
 * string, a quoted name or a comment is none. Used by the
 * `duckdb-regex-partial-match` warning (model/duckdb_old_sql.ts), and to
 * refuse the operator on a connection where it would match a part of the text.
 */

import { BadRequestError } from "../../errors";
import { tokenizeDuckDBSQL } from "./duckdb_lockdown";

/** One use, by its offset in the SQL. */
export interface DuckDBRegexMatch {
   operator:
      | "~"
      | "!~"
      | "~*"
      | "!~*"
      | "NOT ~"
      | "NOT ~*"
      | "* ~"
      | "* !~"
      | "* EXCLUDE ~"
      | "* EXCLUDE !~"
      | "* SIMILAR TO";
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

const MATCH_OPERATORS: ReadonlySet<string> = new Set(["~", "!~", "~*", "!~*"]);

/** Every use of the match operators in `sql`, in order. */
export function duckDBRegexMatches(sql: string): DuckDBRegexMatch[] {
   if (!/~|\bsimilar\b/i.test(sql)) return [];
   const found: DuckDBRegexMatch[] = [];
   const tokens = tokenizeDuckDBSQL(sql).filter((t) => t.kind !== "comment");
   /** Whether what was just read ends a value, so an operator after it is infix. */
   let afterValue = false;
   /** Whether the last word is the `NOT` of `text NOT ~ 'x'` or `* NOT ~ 'x'`. */
   let negated = false;
   const open: number[] = [];
   /** The `(` each `)` closes, by their places in `tokens`. */
   const opener = new Map<number, number>();
   for (let k = 0; k < tokens.length; k++) {
      const token = tokens[k];
      if (token.kind === "string") {
         afterValue = true;
         continue;
      }
      if (token.kind === "word") {
         if (
            isWord(token, "similar") &&
            isWord(tokens[k + 1], "to") &&
            starBefore(tokens, k, opener) === "all"
         ) {
            found.push({ operator: "* SIMILAR TO", start: token.start });
         }
         negated =
            isWord(token, "not") &&
            (afterValue || starBefore(tokens, k, opener) !== undefined);
         afterValue =
            negated ||
            // Any word after a dot is a name (`msg.from`).
            isPunct(tokens[k - 1], ".") ||
            token.quoted === true ||
            !BEFORE_EXPRESSION.has(token.value);
         continue;
      }
      if (!OPERATOR_CHARS.has(token.value)) {
         if (token.value === "(") open.push(k);
         else if (token.value === ")") opener.set(k, open.pop() ?? -1);
         // A closing bracket, a digit, or the `?` of a parameter.
         afterValue = /[)\]}0-9?]/.test(token.value);
         continue;
      }
      const first = k;
      let operator = token.value;
      while (
         tokens[k + 1]?.kind === "punct" &&
         OPERATOR_CHARS.has(tokens[k + 1].value) &&
         tokens[k + 1].start === tokens[k].start + 1
      ) {
         operator += tokens[++k].value;
      }
      if (MATCH_OPERATORS.has(operator)) {
         const not = negated && isWord(tokens[first - 1], "not");
         const star = starBefore(tokens, not ? first - 1 : first, opener);
         if (star || afterValue) {
            const onStar = star && !operator.endsWith("*");
            if (not) operator = onStar ? "!~" : `NOT ${operator}`;
            found.push({
               operator: (onStar
                  ? `*${star === "some" ? " EXCLUDE" : ""} ${operator}`
                  : operator) as DuckDBRegexMatch["operator"],
               start: token.start,
            });
         }
      }
      afterValue = false;
   }
   return found;
}

type Tokens = ReturnType<typeof tokenizeDuckDBSQL>;

const isPunct = (token: Tokens[number] | undefined, value: string): boolean =>
   token?.kind === "punct" && token.value === value;
const isWord = (token: Tokens[number] | undefined, value: string): boolean =>
   token?.kind === "word" && !token.quoted && token.value === value;

/**
 * Whether what stands before `tokens[k]` is the `*` of columns: `*`, `t.*` or
 * `(*)` for "all", and one with an `EXCLUDE` after it for "some".
 */
function starBefore(
   tokens: Tokens,
   k: number,
   opener: ReadonlyMap<number, number>,
): "all" | "some" | undefined {
   let at = k - 1;
   // `EXCLUDE (a, b)` or `EXCLUDE t.a`.
   let excluding = opener.get(at) ?? at;
   while (isPunct(tokens[excluding - 1], ".")) excluding -= 2;
   const excluded =
      isWord(tokens[excluding - 1], "exclude") ||
      isWord(tokens[excluding - 1], "except");
   if (excluded) at = excluding - 2;
   const bracket = opener.get(at);
   if (bracket !== undefined && tokens[bracket - 1]?.kind !== "word") at--;
   else if (
      bracket !== undefined &&
      BEFORE_EXPRESSION.has(tokens[bracket - 1].value)
   ) {
      at--;
   }
   const before = tokens[at - 1];
   const isStar =
      isPunct(tokens[at], "*") &&
      (before === undefined ||
         (before.kind === "word"
            ? !before.quoted && BEFORE_EXPRESSION.has(before.value)
            : /^[.,(]$/.test(before.value)));
   return isStar ? (excluded ? "some" : "all") : undefined;
}

/** What to write in place of `operator`: for a match of the whole text, and of any part of it. */
export function regexRewrites(operator: DuckDBRegexMatch["operator"]): {
   whole: string;
   part: string;
} {
   if (operator === "* ~" || operator === "* SIMILAR TO") {
      return { whole: "COLUMNS('^(x)$')", part: "COLUMNS('x')" };
   }
   const not = /!|NOT/.test(operator) ? "NOT " : "";
   const rewrite = operator.startsWith("*")
      ? (match: string) =>
           `COLUMNS(lambda c: ${operator.includes("EXCLUDE") ? "c <> 'excluded' AND " : ""}${not}${match}(c, 'x'))`
      : (match: string) =>
           `${not}${match}(text, pattern${operator.endsWith("*") ? ", 'i'" : ""})`;
   return {
      whole: rewrite("regexp_full_match"),
      part: rewrite("regexp_matches"),
   };
}

/** DuckDB's functions that run or parse SQL held in a string. */
const RUNS_SQL: ReadonlySet<string> = new Set([
   "json_execute_serialized_sql",
   "json_serialize_sql",
   "query",
]);

/** The SQL in each string such a function takes in `sql`; undefined for an argument that is not one plain string. */
function sqlInStrings(sql: string): (string | undefined)[] {
   if (!/query|json_/i.test(sql)) return [];
   const tokens = tokenizeDuckDBSQL(sql).filter((t) => t.kind !== "comment");
   return tokens.flatMap((token, k) =>
      token.kind === "word" &&
      RUNS_SQL.has(token.value) &&
      isPunct(tokens[k + 1], "(")
         ? [
              tokens[k + 2]?.kind === "string" && isPunct(tokens[k + 3], ")")
                 ? tokens[k + 2].value
                 : undefined,
           ]
         : [],
   );
}

/**
 * Refuses a statement that uses a match operator, for a connection whose
 * database runs without `regex_match_operator_semantics` (config.ts,
 * DUCKDB_1_5_SQL_OPTIONS): there the operator matches any part of the text,
 * and the answer would change with no error. `* ~` picks columns there as in
 * DuckDB 1.5.5, so it runs. This reads the SQL that runs, so it covers a
 * model's own SQL wherever it stands; Malloy writes none of them itself. SQL
 * in a string that a function runs is read too, and must be one plain string.
 * What a view or a macro stored in the database holds is not seen
 * (docs/connections.md says so).
 */
export function regexMatchRefusal(connectionName: string) {
   const refuse = (sql: string): void => {
      const match = duckDBRegexMatches(sql).find(
         ({ operator }) => operator !== "* ~" && operator !== "* SIMILAR TO",
      );
      if (!match) {
         for (const text of sqlInStrings(sql)) {
            if (text === undefined) {
               throw new BadRequestError(
                  `Connection '${connectionName}' refuses \`query()\` and the like on SQL that is not one plain string: its database does not accept the setting that makes \`~\` match the whole text, so the SQL is checked for it first. ` +
                     "Write the SQL as one string, or outside the function",
               );
            }
            refuse(text);
         }
         return;
      }
      const { whole, part } = regexRewrites(match.operator);
      throw new BadRequestError(
         `Connection '${connectionName}' refuses \`${match.operator}\` in SQL: its database does not accept the setting that makes it match the whole text. ` +
            `Write \`${whole}\` for that, or \`${part}\` to match any part`,
      );
   };
   return refuse;
}

/**
 * What to write, as {@link regexMatchRefusal}'s refusal of an operator says
 * it, read off that refusal's text; undefined for any other text.
 */
export function regexRefusalAdvice(refusal: string): string | undefined {
   return REFUSED_OPERATOR.exec(refusal)?.[1];
}

const REFUSED_OPERATOR =
   /refuses `[^`]+` in SQL: its database does not accept the setting that makes it match the whole text\. (Write `[^`]+` for that, or `[^`]+` to match any part)/;
