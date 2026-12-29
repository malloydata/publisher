// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a check may learn of a `.sql()` text's columns without running it on
 * its database. Pure.
 *
 * A text may be costly to run, or call a function that does something, and a
 * check is made whenever it is due. So on a direct connection it never runs
 * one. A describe (describe_extract.ts) runs none on any database; Malloy's
 * own read of a text's schema does on some. Behind a proxy nothing is
 * described, so Malloy reads it there on every dialect.
 */

import { getDialect } from "@malloydata/malloy";
import type { Field } from "./duckdb_contract_types";

/**
 * The dialects on which Malloy's read of a text's schema (`fetchSelectSchema`
 * of its connector) runs nothing, each with what it sends. One that is not
 * here is taken to run the text: read its connector before it is added, and
 * again when Malloy is upgraded.
 */
const RUNS_NO_TEXT: ReadonlySet<string> = new Set([
   // DESCRIBE SELECT * FROM (text), which only binds it.
   "duckdb",
   // SELECT * FROM (text) LIMIT 0, which asks the text for no row.
   "postgres",
   // A dry run.
   "standardsql",
   // PREPARE and DESCRIBE OUTPUT, which only analyze it.
   "trino",
   // EXPLAIN, which only plans it.
   "presto",
   // sp_describe_first_result_set, which only analyzes it.
   "sqlserver",
   // A temporary view of the text and DESCRIBE TABLE of that view, which only
   // analyze it.
   "databricks",
   // Not mysql: it fills a temporary table with the text's rows.
   // Not snowflake: it samples rows of a temporary view of the text, for the
   // columns that are a VARIANT, an OBJECT or an ARRAY.
]);

/** Whether a check has Malloy read the schema of a `.sql()` text; if not, a describe alone tells of it. */
export const mayReadTextSchema = (
   dialect: string,
   isBehindProxy: boolean,
): boolean => isBehindProxy || RUNS_NO_TEXT.has(dialect);

/**
 * What Malloy makes of a type that a describe gave, where its read may not be
 * made: of an ARRAY or an OBJECT the kind alone, as only rows tell its
 * members; undefined for a VARIANT, which may hold anything.
 */
export function malloysTypeOf(
   nativeType: string,
   dialect: string,
): Omit<Field, "name"> | undefined {
   const word = nativeType.toLowerCase().split("(")[0].trim();
   if (word === "variant") return undefined;
   if (word === "array") return { type: "array" };
   if (word === "object") return { type: "record" };
   // Malloy's Snowflake connector gives its dialect the bare word of any other type.
   const isBare =
      dialect === "snowflake" && !/^(number|numeric|decimal|dec)$/.test(word);
   return getDialect(dialect).sqlTypeToMalloyType(
      isBare ? word : nativeType,
   ) as Field;
}

/** Whether `read` is what {@link malloysTypeOf} makes of an ARRAY or an OBJECT. */
export const isKindAlone = ({ type }: { type: string }): boolean =>
   type === "array" || type === "record";

/**
 * How a described column stands to a contract that has only Malloy's word for
 * its type: `as_was`; `changed`; `compare`, by what Malloy makes of the
 * described type; or `untold`. Malloy's read at the capture was of a table or a view of the
 * text, whose types may have other words than a describe.
 */
export function describedStand(
   want: {
      type: string;
      numberKind?: string;
      /** The text that Malloy keeps for a type it cannot name. */
      nativeType?: string;
   },
   described: string | undefined,
   read: { type: string; numberKind?: string; rawType?: unknown } | undefined,
): "as_was" | "changed" | "compare" | "untold" {
   if (described === undefined) return "untold";
   if (!read) {
      // A VARIANT, which may have been any of these.
      return /^(record|array|sql native)$/.test(want.type)
         ? "as_was"
         : "untold";
   }
   if (read.type === "array") {
      return want.type === "array" ? "as_was" : "changed";
   }
   if (read.type === "record") {
      // Malloy cannot name one in which it saw no member.
      const isOpaque =
         want.type === "sql native" && wordOf(want.nativeType) === "variant";
      return want.type === "record" || isOpaque ? "as_was" : "changed";
   }
   if (want.type === "sql native" && read.type === "sql native") {
      return wordOf(want.nativeType) === wordOf(read.rawType)
         ? "as_was"
         : "compare";
   }
   const isWhole = (kind?: string) => kind === "integer" || kind === "bigint";
   if (isWhole(want.numberKind) && isWhole(read.numberKind)) {
      // The size of a computed whole number may differ between the two, and
      // no value is read wrongly.
      return want.numberKind === "bigint" && read.numberKind === "integer"
         ? "untold"
         : "as_was";
   }
   return "compare";
}

/** One word for the types that a describe on MySQL gives one word for. */
function wordOf(rawType: unknown): string {
   const word = String(rawType ?? "").toLowerCase();
   if (/blob$|^(var)?binary$|^null$/.test(word)) return "binary";
   return /point$|linestring$|polygon$|^geom/.test(word) ? "geometry" : word;
}
