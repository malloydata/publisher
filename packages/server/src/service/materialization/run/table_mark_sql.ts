// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The mark Publisher reads in a warehouse or a storage destination, and how
 * it is read back: the ownership mark on a table an auto-run built at an
 * author's `name=` (table_ownership.ts).
 *
 * Pure. The SQL that probes and writes the marks differs by dialect and is in
 * warehouse_sql.ts.
 */

/** The `owner` a mark carries for a package: `<environment>/<package>`. */
export function packageOwner(
   environmentName: string,
   packageName: string,
): string {
   return `${environmentName}/${packageName}`;
}

/**
 * The prefix of the ownership mark on a table a build wrote
 * (table_ownership.ts).
 */
export const OWNED_TABLE_MARK = "malloy-publisher:table";

/**
 * What a table's ownership mark says: the package that built it (`owner`,
 * `<environment>/<package>`) and, from 0.16.0, where the table is (`table`,
 * the fully qualified location the warehouse's catalog reports for it). A
 * mark an earlier release wrote has no `table`.
 */
interface OwnedTableMark {
   owner: string;
   table?: string;
}

/**
 * The mark read back from a table's comment, or undefined when the comment
 * is not one: exactly the prefix, then `owner=`, then optionally `table=`,
 * each once and nothing else. Accepts BigQuery's double-quoted
 * TABLE_OPTIONS spelling.
 */
export function parseOwnedTableMark(
   comment: unknown,
): OwnedTableMark | undefined {
   if (typeof comment !== "string") return undefined;
   let text = comment.trim();
   if (text.length >= 2 && text.startsWith('"') && text.endsWith('"')) {
      text = text.slice(1, -1);
   }
   const fields = text.split(" ");
   if (fields.length < 2 || fields.length > 3) return undefined;
   if (fields[0] !== OWNED_TABLE_MARK) return undefined;
   const decode = (field: string, key: string): string | undefined => {
      if (!field.startsWith(`${key}=`)) return undefined;
      const encoded = field.slice(key.length + 1);
      if (encoded === "") return undefined;
      try {
         return decodeURIComponent(encoded);
      } catch {
         return undefined;
      }
   };
   const owner = decode(fields[1], "owner");
   if (owner === undefined) return undefined;
   if (fields.length === 2) return { owner };
   const table = decode(fields[2], "table");
   return table === undefined ? undefined : { owner, table };
}

/**
 * The owner a table's ownership mark names (`<environment>/<package>`), with
 * or without the table it names, or undefined when the comment is not one.
 */
export function parseOwnedTableComment(comment: unknown): string | undefined {
   return parseOwnedTableMark(comment)?.owner;
}

/** The unquoted segments of a dotted table path. */
export function pathSegments(path: string): string[] {
   return path.split(".");
}
