// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text of every key check: one Malloy writer for the five checks that
 * compile through the model, and the SQL of a stored table's check, which
 * runs on a destination's own session. Each writes the predicate its kind's
 * NULL rule (`domain/key_check.ts`) says: a query returns a row exactly when
 * the check fails.
 *
 * Pure.
 */

import { identifier } from "../../malloy_text";
import { KEY_RULES, type KeyCheckKind } from "../domain/key_check";

/** The names a check's query writes, per kind. */
const SPELLING = {
   inline_join_one: { count: "matches", key: undefined, notNull: "is not" },
   pair_level: { count: "matches", key: undefined, isNull: "is" },
   rollup_key: { count: "key_rows__check", key: undefined, notNull: "!=" },
   grain_join_key: {
      count: "key_rows__check",
      key: undefined,
      notNull: "!=",
   },
   parent_key: { count: "key_rows__check", key: "key__check", isNull: "=" },
} as const;

/**
 * The pipeline `<source> -> { … }` that returns one row when `keyColumn`
 * of `source` (a Malloy name) fails a `kind` check: a repeat, or, where the
 * kind's NULL rule says so, a NULL. Only an inlined join_one's check takes a
 * key of several columns ({@link tupleCheckPipeline}); one column is written
 * exactly as a single key is, so its SQL, and every pass recorded by its
 * digest, stays the same.
 */
export function keyCheckPipeline(
   kind: "inline_join_one",
   source: string,
   keyColumn: string | readonly string[],
): string;
export function keyCheckPipeline(
   kind: Exclude<KeyCheckKind, "stored_key">,
   source: string,
   keyColumn: string,
): string;
export function keyCheckPipeline(
   kind: Exclude<KeyCheckKind, "stored_key">,
   source: string,
   keyColumns: string | readonly string[],
): string {
   const columns = typeof keyColumns === "string" ? [keyColumns] : keyColumns;
   if (columns.length === 0) throw new Error("a key check needs a key column");
   if (columns.length > 1) return tupleCheckPipeline(source, columns);
   const k = identifier(columns[0]);
   const s = identifier(source);
   if (KEY_RULES[kind].nullKey === "ignored") {
      const spelled =
         SPELLING[kind as "inline_join_one" | "rollup_key" | "grain_join_key"];
      // malloy-text: a count name from the fixed SPELLING table
      const count = spelled.count;
      // malloy-text: an operator from the fixed SPELLING table
      const notNull = spelled.notNull;
      return `${s} -> {
  where: ${k} ${notNull} null
  group_by: ${k}
  aggregate: ${count} is count()
  having: ${count} > 1
  limit: 1
}`;
   }
   const spelled = SPELLING[kind as "pair_level" | "parent_key"];
   // malloy-text: a count name from the fixed SPELLING table
   const count = spelled.count;
   const key = spelled.key;
   // malloy-text: an operator from the fixed SPELLING table
   const isNull = spelled.isNull;
   // malloy-text: the key through identifier, or a fixed alias for it
   const grouped = key === undefined ? k : `${key} is ${k}`;
   // malloy-text: the key through identifier, or a fixed alias
   const ref = key ?? k;
   return `${s} -> {
  group_by: ${grouped}
  aggregate: ${count} is count()
} -> {
  where: ${count} > 1 or ${ref} ${isNull} null
  select: ${ref}
  limit: 1
}`;
}

/**
 * An inlined join_one's check of a key of several columns: one row when a
 * combination of `columns` with no NULL in it repeats. A joined row with a
 * NULL in any column meets no source row (each `=` is plain SQL equality),
 * so it is left out, as one column's NULL is (`KEY_RULES.inline_join_one`).
 * Grouped by the columns themselves, never a tuple or a struct, which not
 * every dialect groups or compares as `=` does. The count is named so no key
 * column is (`matches`, else `matches__check`, `matches__check_2`, …).
 */
function tupleCheckPipeline(
   source: string,
   columns: readonly string[],
): string {
   const s = identifier(source);
   const taken = new Set(columns.map((c) => c.toLowerCase()));
   let count = SPELLING.inline_join_one.count as string;
   for (let i = 1; taken.has(count.toLowerCase()); i++) {
      count = i === 1 ? `${count}__check` : `matches__check_${i}`;
   }
   const keys = columns.map((c) => identifier(c));
   // malloy-text: every key through identifier, joined by fixed text
   const where = keys.map((k) => `${k} is not null`).join(" and ");
   // malloy-text: every key through identifier
   const groupBy = keys.join(", ");
   // malloy-text: a count name built from fixed text and a counter
   const counted = identifier(count);
   return `${s} -> {
  where: ${where}
  group_by: ${groupBy}
  aggregate: ${counted} is count()
  having: ${counted} > 1
  limit: 1
}`;
}

/**
 * The SQL of a stored table's key check, over `quotedTable` (a DuckDB path,
 * as the destination's session reads it): one row when a value of
 * `keyColumn` repeats or, by the `stored_key` rule, is NULL.
 */
export function storedKeyCheckSql(
   quotedTable: string,
   keyColumn: string,
): string {
   const k = `"${keyColumn.replace(/"/g, '""')}"`;
   const nulls =
      KEY_RULES.stored_key.nullKey === "fails" ? ` OR ${k} IS NULL` : "";
   return `SELECT ${k} FROM ${quotedTable} GROUP BY ${k} HAVING COUNT(*) > 1${nulls} LIMIT 1`;
}
