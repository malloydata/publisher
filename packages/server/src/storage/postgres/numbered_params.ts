// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The catalog's statements use positional `?` parameters; Postgres numbers
 * them (`$1`, `$2`, …). Rewrites each `?` that is a parameter, leaving one
 * inside a quoted string, a quoted identifier or a comment alone.
 */
export function numberedParams(sql: string): string {
   let out = "";
   let n = 0;
   let i = 0;
   while (i < sql.length) {
      const ch = sql[i];
      const next = sql[i + 1];
      if (ch === "'" || ch === '"') {
         // A quoted string or identifier; a doubled quote is an escaped one.
         let j = i + 1;
         while (j < sql.length) {
            if (sql[j] === ch) {
               if (sql[j + 1] === ch) {
                  j += 2;
                  continue;
               }
               break;
            }
            j++;
         }
         out += sql.slice(i, j + 1);
         i = j + 1;
      } else if (ch === "-" && next === "-") {
         const end = sql.indexOf("\n", i);
         const j = end === -1 ? sql.length : end;
         out += sql.slice(i, j);
         i = j;
      } else if (ch === "/" && next === "*") {
         const end = sql.indexOf("*/", i + 2);
         const j = end === -1 ? sql.length : end + 2;
         out += sql.slice(i, j);
         i = j;
      } else if (ch === "?") {
         n += 1;
         out += "$" + String(n);
         i++;
      } else {
         out += ch;
         i++;
      }
   }
   return out;
}
