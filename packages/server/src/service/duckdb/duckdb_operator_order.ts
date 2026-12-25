// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where DuckDB SQL writes two operators side by side that DuckDB 2 groups in
 * another way than DuckDB 1.5: `a = j ->> 'k'` was `(a = j) ->> 'k'` and is
 * `a = (j ->> 'k')`. No setting restores it. Only pairs that 1.5 answered are
 * found: one that it always refused was in no model, and one that DuckDB 2
 * refuses fails the load by itself. Read off the statement gate's tokenizer
 * for the warnings of model/duckdb_old_sql.ts.
 */

import type { tokenizeDuckDBSQL } from "./duckdb_lockdown";

type Token = ReturnType<typeof tokenizeDuckDBSQL>[number];

/** The two operators, the one written first first. */
export type OperatorPair = `${string} … ${string}`;

export const isOperatorPair = (form: string): form is OperatorPair =>
   form.includes(" … ");

const OPERATOR_CHARS = /^[~!@^&|+\-*/%<>=]$/;
const COMPARISONS = new Set(["=", "==", "<>", "!=", "<", ">", "<=", ">="]);
const LIKE_WORDS = new Set(["like", "ilike", "glob", "similar"]);
/** `~` and `!~` as the match only; as a prefix, `~` is the bitwise not. */
const LIKE_SYMBOLS = new Set(["~", "!~", "~~", "!~~", "~~*", "!~~*", "~~~"]);
/** What 1.5 read after `a == b`, and 2 reads before it. */
const AFTER_EQ = new Set([
   ...LIKE_SYMBOLS,
   ...["||", "->", "->>", "&", "|", "<<", ">>"],
   ...["^@", "@>", "<@", "&&", "<->", "<=>"],
]);
/** The words that end one expression and start another at the same bracket level. */
const STARTS_ANEW = new Set([
   ...["select", "from", "where", "on", "having", "qualify", "group", "order"],
   ...["by", "limit", "offset", "union", "intersect", "except", "values"],
   ...["when", "then", "else", "using", "set", "returning", "as"],
]);

/** The words a value can follow. */
const BEFORE_VALUE = new Set([
   ...STARTS_ANEW,
   "and",
   "or",
   "not",
   "case",
   "in",
]);

/** The operators read so far of one expression at one bracket level. */
interface Expression {
   /** Any that 1.5 read before an arrow. */
   beforeArrow?: string;
   eq?: string;
   /** LIKE and its kind, and BETWEEN. */
   like?: string;
   /** `~` and its kind. */
   symbol?: string;
   /** An `IN` with no bracket after it. */
   bareIn?: string;
   /** A BETWEEN whose AND is still to come. */
   between?: boolean;
   /** Told of already: brackets are needed around parts of all of it. */
   found?: boolean;
}

/**
 * Each such pair in `tokens`, SQL without its comments: one for an
 * expression, at its second operator. `arrows` holds the offsets of the
 * lambdas' arrows, and `matches` those of `~` and `!~` as the match.
 */
export function operatorPairs(
   tokens: readonly Token[],
   arrows: ReadonlySet<number>,
   matches: ReadonlySet<number>,
): { form: OperatorPair; start: number }[] {
   const pairs: { form: OperatorPair; start: number }[] = [];
   const open: Expression[] = [{}];
   for (let k = 0; k < tokens.length; k++) {
      const token = tokens[k];
      const before = tokens[k - 1];
      const here = open[open.length - 1];
      const anew = () => (open[open.length - 1] = {});
      const pair = (first: string | undefined, second: string) => {
         if (first === undefined || here.found) return;
         here.found = true;
         pairs.push({ form: `${first} … ${second}`, start: token.start });
      };
      if (token.kind === "word") {
         // Quoted, or after a dot, it is a name.
         if (
            token.quoted ||
            (before?.kind === "punct" && before.value === ".")
         ) {
            continue;
         }
         const word = token.value;
         const shown = word === "similar" ? "SIMILAR TO" : word.toUpperCase();
         if (word === "case") open.push({});
         else if (word === "end") {
            if (open.length > 1) open.pop();
         } else if (
            word === "from" &&
            before?.value === "distinct" &&
            isIs(tokens, k - 2)
         ) {
            here.beforeArrow = "IS DISTINCT FROM";
         } else if (STARTS_ANEW.has(word)) anew();
         else if (word === "and" || word === "or") {
            if (word === "and" && here.between) here.between = false;
            else {
               open[open.length - 1] = {
                  found: here.found,
                  beforeArrow: shown,
               };
            }
         } else if (word === "not") {
            // Not the NOT of `a IS NOT NULL` and `a NOT NULL`.
            const postfix =
               tokens[k + 1]?.value === "null" && endsValue(before);
            if (before?.value !== "is" && !postfix) here.beforeArrow ??= shown;
         } else if (LIKE_WORDS.has(word) || word === "between") {
            pair(here.eq, shown);
            here.beforeArrow = here.like = shown;
            here.between = word === "between";
         } else if (word === "in") {
            pair(here.eq, shown);
            if (tokens[k + 1]?.value !== "(")
               here.beforeArrow = here.bareIn = shown;
         } else if (word === "for") {
            // `[x FOR x IN l]`, whose IN is no operator.
            open[open.length - 1] = { found: true };
         }
         continue;
      }
      if (token.kind !== "punct") continue;
      if (/[([{]/.test(token.value)) open.push({});
      else if (/[)\]}]/.test(token.value)) {
         if (open.length > 1) open.pop();
      } else if (/[,;]/.test(token.value)) anew();
      else if (token.value === ":" && tokens[k + 1]?.value === ":") {
         pair(here.bareIn, "::");
         k++;
      }
      if (!OPERATOR_CHARS.test(token.value)) continue;
      let operator = token.value;
      while (
         tokens[k + 1]?.kind === "punct" &&
         OPERATOR_CHARS.test(tokens[k + 1].value) &&
         tokens[k + 1].start === tokens[k].start + 1
      ) {
         operator += tokens[++k].value;
      }
      // `=-1`: the sign is the number's.
      operator = operator.replace(/(?<=.)[+-]+$/, "");
      const isMatch =
         operator !== "~" && operator !== "!~"
            ? LIKE_SYMBOLS.has(operator)
            : matches.has(token.start);
      if (operator === "->" && arrows.has(token.start)) {
         anew();
         continue;
      }
      if (AFTER_EQ.has(operator) && (isMatch || !LIKE_SYMBOLS.has(operator))) {
         pair(here.eq, operator);
      }
      if (operator === "->" || operator === "->>")
         pair(here.beforeArrow, operator);
      else if (operator === "||") pair(here.symbol ?? here.bareIn, operator);
      else if (operator === "==") pair(here.like, operator);
      if (isMatch) here.beforeArrow = here.symbol = operator;
      else if (COMPARISONS.has(operator)) {
         here.beforeArrow = operator;
         if (operator === "==") here.eq = operator;
      }
   }
   return pairs;
}

/** Whether `token` ends a value, so a `NOT NULL` after it is about that value. */
function endsValue(token: Token | undefined): boolean {
   if (token?.kind === "word") {
      return token.quoted === true || !BEFORE_VALUE.has(token.value);
   }
   return token?.kind === "string" || /[)\]}0-9]/.test(token?.value ?? "");
}

/** Whether tokens `k` (and before it, with a NOT) are the `IS` of `IS [NOT] DISTINCT FROM`. */
function isIs(tokens: readonly Token[], k: number): boolean {
   const at = tokens[k]?.value === "not" ? k - 1 : k;
   return tokens[at]?.value === "is";
}
