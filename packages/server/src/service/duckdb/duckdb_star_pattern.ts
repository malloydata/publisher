// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a load error says of a column that DuckDB SQL lost: by picking its
 * columns with `* ~ 'x'` or `* SIMILAR TO 'x'`, or by leaving an expression
 * unnamed. Read by a plain search, not the statement gate's tokenizer,
 * because load workers run it and must not import DuckDB's driver. It only
 * adds a hint to an error.
 */

const STAR_PATTERN =
   /(?:^|[\s(,.])\*\s*(?:\)\s*)?(~|similar\s+to\b)\s*(?:\\?['"]|e'|\$)/i;

/**
 * A name DuckDB gives an expression: `main."trim"(n)`, `-(id)`, `CASE …`. Not
 * `order-id` or `Total (USD)`, which a file's own column may have.
 */
const EXPRESSION_NAME = /["'[\]{}]|(?:^|\S)\(|^CASE\s/;

/** The hint, when `name`, a column not found, is one DuckDB made up; undefined otherwise. */
export function unnamedColumnNote(name: string): string | undefined {
   return EXPRESSION_NAME.test(name)
      ? "If DuckDB SQL here computes this column without naming it, give the expression a name, as in `trim(name) AS name`, and use that name in the model. DuckDB makes up a name for an unnamed expression, and DuckDB 2 makes up some other than Publisher 0.29 read."
      : undefined;
}

/** The hint, when `text` holds such a pick; undefined otherwise. */
export function fewerColumnsNote(text: string): string | undefined {
   const pick = STAR_PATTERN.exec(text);
   return (
      (pick &&
         `DuckDB SQL here picks columns with \`* ${pick[1] === "~" ? "~" : "SIMILAR TO"} 'x'\`, which takes only those whose whole name matches; Publisher 0.29 took a match in any part. If that dropped the column, write \`COLUMNS('x')\` instead.`) ||
      undefined
   );
}
