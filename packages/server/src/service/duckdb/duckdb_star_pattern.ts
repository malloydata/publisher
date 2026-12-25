// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a load error says of a column that DuckDB SQL lost by picking its
 * columns with `* ~ 'x'` or `* SIMILAR TO 'x'`. Read by a plain search, not
 * the statement gate's tokenizer, because load workers run it and must not
 * import DuckDB's driver. It only adds a hint to an error.
 */

const STAR_PATTERN =
   /(?:^|[\s(,.])\*\s*(?:\)\s*)?(~|similar\s+to\b)\s*(?:\\?['"]|e'|\$)/i;

/** The hint, when `text` holds such a pick; undefined otherwise. */
export function fewerColumnsNote(text: string): string | undefined {
   const pick = STAR_PATTERN.exec(text);
   return (
      (pick &&
         `DuckDB SQL here picks columns with \`* ${pick[1] === "~" ? "~" : "SIMILAR TO"} 'x'\`, which takes only those whose whole name matches; Publisher 0.29 took a match in any part. If that dropped the column, write \`COLUMNS('x')\` instead.`) ||
      undefined
   );
}
