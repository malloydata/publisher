// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract reader's SQL with each address it names replaced by the
 * generation it reads: the binding's per-statement rename, and the build's
 * rename of a chained extract's upstream addresses. Pure.
 */

/**
 * `sql` with each identifier `names` maps (by its lower case) replaced by
 * the name it maps to, bare or as a whole double-quoted identifier, as the
 * table of a path qualified by the extract schema only, and never inside a string
 * literal (an `E'…'` escape string included) or a comment. What it misses is not read in
 * its place: a statement is checked after it is renamed, and an address it
 * still names reads no table a binding admits.
 */
export function renameIdentifiers(
   sql: string,
   names: ReadonlyMap<string, string | { table: string; snapshot?: number }>,
   /** The extract schema, lower case: a name is renamed only as `<schema>.<name>`. */
   schema: string,
): string {
   if (names.size === 0) return sql;
   let out = "";
   /** Where in `out` the dotted path being read began. */
   let pathStart = 0;
   /**
    * The renamed table, at its snapshot when it has one: an incremental
    * generation's read is wrapped, `(SELECT * FROM <path> AT (VERSION =>
    * <n>))`, since `<table> AT (…) AS a` does not parse and Malloy writes
    * `FROM <path> as base`.
    */
   const renamed = (name: string, quoted: boolean): string | undefined => {
      const to = names.get(name.toLowerCase());
      if (to === undefined) return undefined;
      const { table, snapshot } =
         typeof to === "string" ? { table: to, snapshot: undefined } : to;
      const written = quoted ? `"${table}"` : table;
      if (snapshot === undefined) return written;
      const path = out.slice(pathStart);
      out = out.slice(0, pathStart);
      return `(SELECT * FROM ${path}${written} AT (VERSION => ${snapshot}))`;
   };
   /**
    * The last two significant tokens emitted, newest last: an identifier's
    * value (unquoted, lower case), or a punctuation character.
    */
   let previous: string | undefined;
   let last: string | undefined;
   const token = (text: string, value: string) => {
      // An identifier not after a dot starts a path.
      if (value.startsWith("id:") && last !== ".") pathStart = out.length;
      out += text;
      previous = last;
      last = value;
   };
   // Under the extract schema's qualifier only: `<schema>.<address>`, as a
   // reader's table path names it, never an alias, a column or a table of
   // another schema spelled the same.
   const underSchema = () =>
      last === "." && previous !== undefined && previous === `id:${schema}`;
   let i = 0;
   const n = sql.length;
   while (i < n) {
      const c = sql[i];
      if (c === "'") {
         // DuckDB's E'…' escape string reads a backslash as escaping the
         // next character, a quote included.
         const escapes =
            i > 0 &&
            (sql[i - 1] === "E" || sql[i - 1] === "e") &&
            (i < 2 || !/[A-Za-z0-9_$]/.test(sql[i - 2]));
         let j = i + 1;
         while (j < n) {
            if (escapes && sql[j] === "\\") {
               j += 2;
               continue;
            }
            if (sql[j] === "'") {
               if (sql[j + 1] === "'") {
                  j += 2;
                  continue;
               }
               break;
            }
            j++;
         }
         token(sql.slice(i, j + 1), "'");
         i = j + 1;
         continue;
      }
      // A dollar-quoted string (`$$…$$`, `$tag$…$tag$`), as DuckDB and
      // Postgres read one: nothing in it is a name.
      if (c === "$" && (i === 0 || !/[A-Za-z0-9_$]/.test(sql[i - 1]))) {
         const open = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i));
         if (open) {
            const end = sql.indexOf(open[0], i + open[0].length);
            const j = end < 0 ? n : end + open[0].length;
            token(sql.slice(i, j), "'");
            i = j;
            continue;
         }
      }
      if (c === "-" && sql[i + 1] === "-") {
         const end = sql.indexOf("\n", i);
         const j = end < 0 ? n : end;
         out += sql.slice(i, j);
         i = j;
         continue;
      }
      if (c === "/" && sql[i + 1] === "*") {
         const end = sql.indexOf("*/", i + 2);
         const j = end < 0 ? n : end + 2;
         out += sql.slice(i, j);
         i = j;
         continue;
      }
      if (c === '"') {
         let j = i + 1;
         let inner = "";
         while (j < n) {
            if (sql[j] === '"') {
               if (sql[j + 1] === '"') {
                  inner += '"';
                  j += 2;
                  continue;
               }
               break;
            }
            inner += sql[j];
            j++;
         }
         const to = underSchema() ? renamed(inner, true) : undefined;
         token(to ?? sql.slice(i, j + 1), `id:${inner.toLowerCase()}`);
         i = j + 1;
         continue;
      }
      if (/[A-Za-z_]/.test(c)) {
         let j = i + 1;
         while (j < n && /[A-Za-z0-9_$]/.test(sql[j])) j++;
         const word = sql.slice(i, j);
         const to = underSchema() ? renamed(word, false) : undefined;
         token(to ?? word, `id:${word.toLowerCase()}`);
         i = j;
         continue;
      }
      if (/\s/.test(c)) {
         out += c;
         i++;
         continue;
      }
      token(c, c);
      i++;
   }
   return out;
}
