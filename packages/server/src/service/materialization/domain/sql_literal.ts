// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SQL string literals: the one implementation, with each escape rule held as
 * data. Which dialect's statement takes which rule is the caller's choice
 * (`quoting.sqlString`, `warehouse_sql.sqlString`); here is only how a rule
 * writes a value. A leaf with no imports, so domain/ reaches it too. Pure.
 */

// MALLOY-GAP(unfiled): Dialect.sqlLiteralString in a form Publisher's bounded statement reader reads the same way

/** How a string literal is written: what each special character becomes, and a prefix before the opening quote. */
export interface StringLiteralRule {
   readonly prefix: string;
   readonly escapes: Readonly<Record<string, string>>;
   /** One character class of every key of `escapes`. */
   readonly pattern: RegExp;
}

function literalRule(
   escapes: Record<string, string>,
   prefix = "",
): StringLiteralRule {
   const keys = Object.keys(escapes).map((c) => (c === "\\" ? "\\\\" : c));
   return Object.freeze({
      prefix,
      escapes: Object.freeze({ ...escapes }),
      pattern: new RegExp(`[${keys.join("")}]`, "g"),
   });
}

/** A quote doubled, a backslash an ordinary character: Postgres, DuckDB and standard SQL. */
export const QUOTE_DOUBLED = literalRule({ "'": "''" });

/** A quote doubled and a backslash doubled: Snowflake, and Databricks as Publisher writes it. */
export const QUOTE_DOUBLED_BACKSLASH = literalRule({ "'": "''", "\\": "\\\\" });

/** A backslash-escaped quote and backslash: Databricks' and BigQuery's escaped form. */
export const BACKSLASH = literalRule({ "\\": "\\\\", "'": "\\'" });

/** {@link BACKSLASH} with each line break escaped, which a quoted BigQuery string cannot hold raw. */
export const BACKSLASH_LINE_BREAKS = literalRule({
   "\\": "\\\\",
   "'": "\\'",
   "\n": "\\n",
   "\r": "\\r",
});

/**
 * A Postgres escape string (`E'…'`), a backslash and a quote doubled, which
 * reads the same whatever `standard_conforming_strings` is.
 */
export const POSTGRES_ESCAPE = literalRule({ "\\": "\\\\", "'": "''" }, "E");

/** `value` escaped by `rule`, without its quotes. */
export function escapeStringBody(
   value: string,
   rule: StringLiteralRule,
): string {
   return value.replace(rule.pattern, (c) => rule.escapes[c]);
}

/** `value` as a string literal written by `rule`. */
export function stringLiteral(value: string, rule: StringLiteralRule): string {
   return `${rule.prefix}'${escapeStringBody(value, rule)}'`;
}
