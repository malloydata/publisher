// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * {@link fromSubselect} for SQL Server, which refuses a `WITH` inside a
 * derived table, and Malloy compiles every multi-stage SQL Server query as
 * `WITH __stage0 AS (…) SELECT …`. A statement that opens with `WITH` has
 * its common table expressions hoisted, and its final statement becomes
 * one more of them, named `alias`: `WITH <ctes>, <alias> AS (<final>)`,
 * then `FROM <alias>`. Any other statement is wrapped as
 * {@link fromSubselect} wraps it.
 */

import { fromSubselect } from "./subselect";

/**
 * `sql` with each string and comment replaced by spaces and each quoted
 * identifier by `x`s, so only its code is read, at the same offsets.
 */
function codeOnly(sql: string): string | undefined {
   let out = "";
   let i = 0;
   while (i < sql.length) {
      const c = sql[i];
      const close =
         c === "'" ? "'" : c === '"' ? '"' : c === "[" ? "]" : undefined;
      if (close !== undefined) {
         let j = i + 1;
         for (;;) {
            if (j >= sql.length) return undefined;
            if (sql[j] === close) {
               if (sql[j + 1] === close) {
                  j += 2;
                  continue;
               }
               break;
            }
            j++;
         }
         out += (c === "'" ? " " : "x").repeat(j + 1 - i);
         i = j + 1;
      } else if (c === "-" && sql[i + 1] === "-") {
         const end = sql.indexOf("\n", i);
         const j = end < 0 ? sql.length : end;
         out += " ".repeat(j - i);
         i = j;
      } else if (c === "/" && sql[i + 1] === "*") {
         // T-SQL block comments nest.
         let depth = 0;
         let j = i;
         do {
            if (j >= sql.length) return undefined;
            if (sql[j] === "/" && sql[j + 1] === "*") {
               depth++;
               j += 2;
            } else if (sql[j] === "*" && sql[j + 1] === "/") {
               depth--;
               j += 2;
            } else j++;
         } while (depth > 0);
         out += " ".repeat(j - i);
         i = j;
      } else {
         out += c;
         i++;
      }
   }
   return out;
}

/**
 * Where `sql`'s common table expressions end, its final statement
 * following; undefined when `sql` does not open with `WITH` or does not
 * read as one CTE list.
 */
function cteListEnd(sql: string): number | undefined {
   const code = codeOnly(sql);
   if (code === undefined) return undefined;
   const opening = /^\s*with\b/i.exec(code);
   if (!opening) return undefined;
   let i = opening[0].length;
   for (;;) {
      // A name, an optional column list, AS, and the body.
      const named = /^\s*[A-Za-z_@#][\w@#$]*\s*/.exec(code.slice(i));
      if (!named) return undefined;
      i += named[0].length;
      if (code[i] === "(") {
         const end = balanced(code, i);
         if (end === undefined) return undefined;
         i = end;
      }
      const as = /^\s*as\s*/i.exec(code.slice(i));
      if (!as) return undefined;
      i += as[0].length;
      if (code[i] !== "(") return undefined;
      const body = balanced(code, i);
      if (body === undefined) return undefined;
      i = body;
      const comma = /^\s*,/.exec(code.slice(i));
      if (!comma) return i;
      i += comma[0].length;
   }
}

/** The index just past the parenthesis that closes the one at `open`. */
function balanced(code: string, open: number): number | undefined {
   let depth = 0;
   for (let i = open; i < code.length; i++) {
      if (code[i] === "(") depth++;
      else if (code[i] === ")" && --depth === 0) return i + 1;
   }
   return undefined;
}

/** A read of a SELECT: a `WITH` clause to put first (or none), and the `FROM` that reads its rows. */
export interface SqlSubselect {
   readonly with: string;
   readonly from: string;
}

/**
 * The `WITH` clause, if any, and the `FROM` that reads `selectSQL`'s rows
 * as `alias`, for a SELECT that ends `${with}SELECT … ${from}`.
 */
export function sqlserverSubselect(
   selectSQL: string,
   alias: string,
): SqlSubselect {
   const sql = selectSQL.replace(/[\s;]+$/, "");
   const end = cteListEnd(sql);
   if (end === undefined) return { with: "", from: fromSubselect(sql, alias) };
   return {
      with: `${sql.slice(0, end)},\n${alias} AS (\n${sql.slice(end).trim()}\n)\n`,
      from: `FROM ${alias}`,
   };
}
