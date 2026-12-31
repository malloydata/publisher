// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where DuckDB SQL uses a form that DuckDB 2 reads as DuckDB 1.5 did only
 * under the options in config.ts (DUCKDB_1_5_SQL_OPTIONS): the match operators, a
 * lambda written `x -> x + 1`, and `//`, `%`, `mod()` or `divide()` by a
 * value that may be zero; and the operators it groups otherwise
 * (duckdb_operator_order.ts). Read off the statement gate's own tokenizer
 * (duckdb_lockdown.ts), so a string, a quoted name or a comment holds none.
 * Used by the warnings of model/duckdb_old_sql.ts, where a needless one is
 * better than a missed one.
 */

import { tokenizeDuckDBSQL } from "./duckdb_lockdown";
import { operatorPairs, type OperatorPair } from "./duckdb_operator_order";
import {
   duckDBRegexMatches,
   type DuckDBRegexMatch,
} from "./duckdb_regex_match";

export { isOperatorPair, type OperatorPair } from "./duckdb_operator_order";
export { regexRefusalAdvice, regexRewrites } from "./duckdb_regex_match";

export type DuckDBOldForm =
   | DuckDBRegexMatch["operator"]
   | "->"
   | "//"
   | "%"
   | "mod()"
   | "divide()"
   | OperatorPair;

/** One use, by its offset in the SQL. */
interface OldFormUse {
   form: DuckDBOldForm;
   start: number;
}

const MAY_USE = /~|->|\/\/|%|==|\b(?:mod|divide|similar)\b|\bin\s+[^\s(]/i;

/** Whether `text` is worth reading for {@link duckDBOldForms}. */
export function mayUseDuckDBOldForm(text: string): boolean {
   return MAY_USE.test(text);
}

/**
 * The functions that take a lambda. `x -> …` anywhere else is JSON's arrow.
 * The spec holds them to DuckDB's own list.
 */
export const LAMBDA_FUNCTIONS: ReadonlySet<string> = new Set([
   "apply",
   "array_apply",
   "array_filter",
   "array_reduce",
   "array_transform",
   "columns",
   "filter",
   "list_apply",
   "list_filter",
   "list_reduce",
   "list_transform",
   "reduce",
]);

type Token = ReturnType<typeof tokenizeDuckDBSQL>[number];

/** An open bracket: what it calls, and where its current argument starts. */
interface Bracket {
   callee: Token | undefined;
   /** `l.list_filter(…)`, whose first argument is the one before the dot. */
   dotted: boolean;
   args: number;
   argStart: number;
   /** The argument its last `->` stood in; the first one there may be a lambda's. */
   arrowIn: number;
   /** Inside `TRY(…)`, where an error answers null. */
   tried: boolean;
}

const isPunct = (token: Token | undefined, value: string): boolean =>
   token?.kind === "punct" && token.value === value;

/** Every use of an old form in `sql`, in order. */
export function duckDBOldForms(sql: string): OldFormUse[] {
   if (!mayUseDuckDBOldForm(sql)) return [];
   const matches = duckDBRegexMatches(sql);
   const found: OldFormUse[] = matches.map((match) => ({
      form: match.operator,
      start: match.start,
   }));
   const tokens = tokenizeDuckDBSQL(sql).filter((t) => t.kind !== "comment");
   const open: Bracket[] = [
      {
         callee: undefined,
         dotted: false,
         args: 0,
         argStart: 0,
         arrowIn: -1,
         tried: false,
      },
   ];
   const dividesBy = (at: Token, form: DuckDBOldForm, divisor: number) => {
      const whole = form === "mod()" || form === "divide()";
      if (
         !open[open.length - 1].tried &&
         mayBeZero(sql, tokens, divisor, whole)
      ) {
         found.push({ form, start: at.start });
      }
   };
   for (let k = 0; k < tokens.length; k++) {
      const token = tokens[k];
      if (token.kind !== "punct") continue;
      const bracket = open[open.length - 1];
      const callee = bracket.callee?.value;
      const divides = callee === "mod" || callee === "divide";
      if (/[([{]/.test(token.value)) {
         const called =
            token.value === "(" && tokens[k - 1]?.kind === "word"
               ? tokens[k - 1]
               : undefined;
         open.push({
            callee: called,
            dotted: called !== undefined && isPunct(tokens[k - 2], "."),
            args: 0,
            argStart: k + 1,
            arrowIn: -1,
            tried: bracket.tried || called?.value === "try",
         });
      } else if (/[)\]}]/.test(token.value)) {
         if (divides && bracket.dotted && bracket.args === 0) {
            dividesBy(bracket.callee!, `${callee}()`, bracket.argStart);
         }
         if (open.length > 1) open.pop();
      } else if (token.value === ",") {
         bracket.args++;
         bracket.argStart = k + 1;
         if (divides && bracket.args === 1) {
            dividesBy(bracket.callee!, `${callee}()`, k + 1);
         }
      } else if (
         token.value === "%" ||
         (token.value === "/" && touches(tokens, k, "/"))
      ) {
         const form = token.value === "%" ? "%" : "//";
         dividesBy(token, form, k + form.length);
         k += form.length - 1;
      } else if (token.value === "-" && touches(tokens, k, ">")) {
         const lambdaHere =
            callee !== undefined &&
            LAMBDA_FUNCTIONS.has(callee) &&
            (bracket.args > 0 || bracket.dotted || callee === "columns") &&
            bracket.arrowIn !== bracket.args &&
            areParameters(tokens.slice(bracket.argStart, k));
         if (lambdaHere && !touches(tokens, k + 1, ">")) {
            found.push({ form: "->", start: token.start });
         }
         bracket.arrowIn = bracket.args;
         k++;
      }
   }
   const startsOf = (uses: readonly { start: number }[]) =>
      new Set(uses.map((use) => use.start));
   const arrows = startsOf(found.filter((use) => use.form === "->"));
   found.push(...operatorPairs(tokens, arrows, startsOf(matches)));
   return found.sort((a, b) => a.start - b.start);
}

/** Whether the token after `k` is `value`, with nothing between them. */
function touches(tokens: readonly Token[], k: number, value: string): boolean {
   return (
      isPunct(tokens[k + 1], value) &&
      tokens[k + 1].start === tokens[k].start + 1
   );
}

/** Whether what stands before an arrow is a lambda's parameters: `x` or `(x, i)`. */
function areParameters(tokens: readonly Token[]): boolean {
   if (tokens.length === 1) return tokens[0].kind === "word";
   return (
      isPunct(tokens[0], "(") &&
      isPunct(tokens[tokens.length - 1], ")") &&
      tokens
         .slice(1, -1)
         .every((t, i) => (i % 2 ? isPunct(t, ",") : t.kind === "word"))
   );
}

/** A number, at the start of the text. */
const NUMBER = /^[+-]?\s*(\d[\d_]*(?:\.\d*)?(?:e[+-]?\d+)?)\s*/i;

/**
 * Whether the divisor that starts at token `k` may be zero: anything but a
 * number that is not zero, or `nullif(…)`. A function's divisor is a `whole`
 * argument, so a number must be all of it.
 */
function mayBeZero(
   sql: string,
   tokens: readonly Token[],
   k: number,
   whole: boolean,
): boolean {
   const token = tokens[k];
   // `LIMIT 10%`, `(10%)` and `LIMIT 10% OFFSET 5` are percentages.
   if (!token || /^[),;\]}]$/.test(token.value) || token.value === "offset") {
      return false;
   }
   if (token.kind === "word") {
      return !(token.value === "nullif" && isPunct(tokens[k + 1], "("));
   }
   const number = NUMBER.exec(sql.slice(token.start, token.start + 64));
   if (!number) return true;
   const after = sql[token.start + number[0].length];
   return Number(number[1].replace(/_/g, "")) === 0 || (whole && after !== ")");
}
