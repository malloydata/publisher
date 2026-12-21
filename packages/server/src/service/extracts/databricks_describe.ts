// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Databricks types them, from one
 * `DESCRIBE QUERY <sql>` request: Databricks parses the request as one
 * statement (anything more is a syntax error) and analyzes the query
 * without running it, answering each output column's `data_type` as Spark
 * writes it (`decimal(12,2)`, `string collate UTF8_LCASE`,
 * `array<struct<sku:string,qty:int>>`). No row is read and no function runs.
 *
 * - **Collation** is part of the type. Spark carries a string's collation
 *   through every expression, so the described type of a computed column
 *   names it as surely as a projected one's, and a plain `string` is
 *   `UTF8_BINARY`, byte-wise. `UTF8_LCASE` and `_CI` change equality by
 *   case, `_AI` by accent, `_RTRIM` by trailing spaces; `UNICODE` and a
 *   locale keep equality and order text by the locale (a notice).
 * - **Numerics.** Every `decimal` has a fixed precision and scale, aggregates
 *   and arithmetic included (`sum` of `decimal(10,2)` is `decimal(20,2)`),
 *   and no wider than 38, so no Databricks column is
 *   `extract-numeric-unconstrained`.
 * - **Timestamps** hold microseconds. `timestamp` (an instant, which Malloy
 *   types `timestamp`) is held as its UTC wall clock, a `TIMESTAMP`, as is
 *   `timestamp_ntz`.
 * - `char(n)` pads to `n` and compares ignoring trailing spaces, so it
 *   changes equality; no cast drops the padding, so the one fix is
 *   `compare="exact"`.
 * - `binary`, `map`, `variant`, `object`, `geography`, `geometry`,
 *   `interval` and `void` are refused, each with the expression that maps it.
 *
 * The request is bounded by the describe's deadline, and cancelled at it.
 */

import type { Connection } from "@malloydata/malloy";
import type { ExtractDescribeColumn } from "../model/ir/extract_query_shape";
import { INTERNAL_READ_ROW_LIMIT } from "../core/bounded_sql";
import { quoteIdentifier } from "../core/quoting";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";
import {
   type CastFamily,
   decimalType,
   type OriginCast,
   type OriginColumn,
   originColumn,
   type OriginType,
   type TextComparison,
   textCastFix,
} from "./extract_types";
import {
   type DatabricksType,
   parseDatabricksType,
} from "../materialization/domain/databricks_type";

/** `t` written back as Databricks writes it, for an origin type in a message. */
function typeText(t: DatabricksType): string {
   if (t.element) return `array<${typeText(t.element)}>`;
   if (t.key && t.value) return `map<${typeText(t.key)},${typeText(t.value)}>`;
   if (t.fields) {
      return `struct<${t.fields
         .map(
            (f) =>
               `${/^[A-Za-z_][A-Za-z0-9_]*$/.test(f.name) ? f.name : quoteIdentifier(f.name, "databricks")}:${typeText(f.type)}`,
         )
         .join(",")}>`;
   }
   const args = t.args.length > 0 ? `(${t.args.join(",")})` : "";
   return `${t.base}${args}${t.collation !== undefined ? ` collate ${t.collation}` : ""}`;
}

/** One rule of a collation's equality that a byte-wise copy does not keep. */
type TextAxis = "case" | "accent" | "trailing spaces";

const AXIS_WORDS: Readonly<Record<TextAxis, string>> = {
   case: "case-insensitive",
   accent: "accent-insensitive",
   "trailing spaces": "ignoring trailing spaces",
};

/** The modifiers a collation name may end with, each with the axis it changes. */
const MODIFIERS: Readonly<Record<string, TextAxis | "neutral">> = {
   cs: "neutral",
   as: "neutral",
   ci: "case",
   ai: "accent",
   rtrim: "trailing spaces",
};

/**
 * How text under Databricks collation `name` compares, as a byte-wise copy
 * changes it:
 *
 *  - `UTF8_BINARY` (the default): byte-wise;
 *  - `UTF8_LCASE`, and a `_CI`, `_AI` or `_RTRIM` modifier on any
 *    collation: equality changes, naming each axis;
 *  - `UNICODE` or a locale (`en`, `de_CS_AS`) with none of those: equality
 *    kept, ordered by the collation, a notice;
 *  - anything this does not know: unknown.
 *
 * A `SYSTEM.BUILTIN.` qualifier is read past.
 */
export function databricksCollationComparison(
   name: string | undefined,
): TextComparison {
   if (name === undefined) return { kind: "bytewise" };
   const raw = name.trim();
   const tokens = raw
      .toLowerCase()
      .replace(/^system\.builtin\./, "")
      .split("_");
   const unknown = (part: string): TextComparison => ({
      kind: "unknown",
      reason: `its collation ${raw} names ${part}, which this describe does not know`,
   });
   const axes = new Set<TextAxis>();
   let ordered: boolean;
   if (tokens[0] === "utf8") {
      if (tokens[1] === "lcase") axes.add("case");
      else if (tokens[1] !== "binary") return unknown(tokens[1] ?? "nothing");
      tokens.splice(0, 2);
      ordered = false;
   } else if (tokens[0] === "unicode") {
      tokens.shift();
      ordered = true;
   } else if (/^[a-z]{2,3}$/.test(tokens[0])) {
      // A locale: its language (which may spell a modifier: `cs` is Czech),
      // then an optional script and country.
      tokens.shift();
      if (tokens[0] !== undefined && /^[a-z]{4}$/.test(tokens[0])) {
         tokens.shift();
      }
      if (
         tokens[0] !== undefined &&
         !(tokens[0] in MODIFIERS) &&
         /^[a-z]{2,3}$/.test(tokens[0])
      ) {
         tokens.shift();
      }
      ordered = true;
   } else {
      return unknown(tokens[0]);
   }
   for (const t of tokens) {
      const m = Object.hasOwn(MODIFIERS, t) ? MODIFIERS[t] : undefined;
      if (m === undefined) return unknown(t);
      if (m !== "neutral") axes.add(m);
   }
   if (axes.size > 0) {
      const named = (["case", "accent", "trailing spaces"] as const).filter(
         (a) => axes.has(a),
      );
      return {
         kind: "equality",
         reason: `compares under the collation ${raw} (${named.map((a) => AXIS_WORDS[a]).join(", ")})`,
      };
   }
   return ordered
      ? { kind: "order", collation: `the collation ${raw}` }
      : { kind: "bytewise" };
}

/** The scalar types an extract holds exactly, as DuckDB types them. */
const EXACT: Readonly<Record<string, string>> = {
   tinyint: "TINYINT",
   byte: "TINYINT",
   smallint: "SMALLINT",
   short: "SMALLINT",
   int: "INTEGER",
   integer: "INTEGER",
   bigint: "BIGINT",
   long: "BIGINT",
   float: "FLOAT",
   real: "FLOAT",
   double: "DOUBLE",
   boolean: "BOOLEAN",
   date: "DATE",
   // An instant, which Malloy types `timestamp`: held as its UTC wall clock.
   timestamp: "TIMESTAMP",
   timestamp_ltz: "TIMESTAMP",
   timestamp_ntz: "TIMESTAMP",
};

/** The text types: each held as VARCHAR. */
const TEXT = new Set(["string", "varchar", "char", "character"]);

/** The decimal types; with no arguments Databricks reads `decimal(10,0)`. */
const DECIMAL = new Set(["decimal", "dec", "numeric"]);

const JSON_TEXT: OriginCast = {
   cast: "to_json",
   template: "to_json!string({})",
   changesValues: true,
   note: "the extract holds the value as JSON text, not the original type",
};

const WKT: OriginCast = {
   cast: "st_aswkt",
   template: "st_aswkt!string({})",
   changesValues: true,
   note: "the extract holds the shape as well-known text (ST_ASWKT), not as a geospatial value",
};

/** Each unmapped type's fix. */
const UNMAPPED: Readonly<Record<string, OriginCast>> = {
   binary: {
      cast: "hex",
      template: "hex!string({})",
      changesValues: true,
      note: "the extract holds the bytes as hexadecimal text",
   },
   map: JSON_TEXT,
   variant: JSON_TEXT,
   object: JSON_TEXT,
   geography: WKT,
   geometry: WKT,
};

/** The type of every cast a Databricks fix writes (`::"<type>"`), by what it does to the value. */
export const DATABRICKS_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   STRING: "text",
};

/** Every expression a Databricks fix writes in place of a cast, by what it does to the value. */
export const DATABRICKS_TEMPLATES: Readonly<Record<string, CastFamily>> =
   Object.fromEntries(
      Object.values(UNMAPPED).map((fix) => [fix.template!, "text"]),
   );

/** What acknowledging a `char(n)` column as exact loses. */
const CHAR_EXACT_NOTE =
   "the stored copy holds each value padded to its length and compares it exactly: a value or literal shorter than the column (= 'AB') that matched at the origin by ignoring trailing spaces no longer matches, so a filter, a grouping, a join or an access gate over it answers differently, and a deny-list gate fails open";

/** `t` as an {@link OriginType}. */
export function databricksOriginType(t: DatabricksType): OriginType {
   const origin = typeText(t);
   if (t.element) {
      return { kind: "list", origin, element: databricksOriginType(t.element) };
   }
   if (t.fields) {
      return {
         kind: "struct",
         origin,
         fields: t.fields.map((f) => ({
            name: f.name,
            type: databricksOriginType(f.type),
         })),
      };
   }
   if (DECIMAL.has(t.base)) {
      const [p, s] =
         t.args.length === 0
            ? [10, 0]
            : [Number(t.args[0]), Number(t.args[1] ?? 0)];
      const duckdb = decimalType(p, s);
      return duckdb
         ? { kind: "scalar", origin, duckdb }
         : { kind: "unmapped", origin, fix: textCastFix("STRING") };
   }
   if (TEXT.has(t.base)) {
      const collation = databricksCollationComparison(t.collation);
      if (t.base === "char" || t.base === "character") {
         return {
            kind: "scalar",
            origin,
            duckdb: "VARCHAR",
            text: {
               kind: "equality",
               reason:
                  collation.kind === "equality"
                     ? `is ${origin}, which ignores trailing spaces, and ${collation.reason}`
                     : `is ${origin}, which ignores trailing spaces when it compares`,
            },
            exactNote: CHAR_EXACT_NOTE,
         };
      }
      return { kind: "scalar", origin, duckdb: "VARCHAR", text: collation };
   }
   const exact = EXACT[t.base];
   if (exact !== undefined && t.collation === undefined) {
      return { kind: "scalar", origin, duckdb: exact };
   }
   return {
      kind: "unmapped",
      origin,
      fix: Object.hasOwn(UNMAPPED, t.base)
         ? UNMAPPED[t.base]
         : textCastFix("STRING"),
   };
}

/** A column of a result row, whatever case the driver reports it in. */
function cell(row: Record<string, unknown>, key: string): unknown {
   if (key in row) return row[key];
   const k = Object.keys(row).find((x) => x.toLowerCase() === key);
   return k === undefined ? undefined : row[k];
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a Databricks
 * origin) as `DESCRIBE QUERY` on `connection` types it. `shapes` are the
 * query's IR, by output name. Throws when Databricks cannot describe the
 * query (a second statement in it among the reasons), and a timeout error
 * when it outlasts `deadline`, cancelling the statement.
 */
export async function describeDatabricksColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   deadline.left("DESCRIBE QUERY");
   const abort = new AbortController();
   let rows: Record<string, unknown>[];
   try {
      // The query closes on a line of its own, so a trailing `--` comment
      // in it ends there.
      rows = (
         await deadline.bound(
            "DESCRIBE QUERY",
            connection.runSQL(`DESCRIBE QUERY ${sql}\n`, {
               abortSignal: abort.signal,
               // One row per output column.
               rowLimit: INTERNAL_READ_ROW_LIMIT,
            }),
         )
      ).rows as Record<string, unknown>[];
   } catch (err) {
      // The deadline's own rejection cancels the statement. A second timer
      // racing it could be cleared before it fired, leaving the statement
      // running on the warehouse.
      if (err instanceof DescribeTimeoutError) abort.abort();
      throw err;
   }
   const out: OriginColumn[] = [];
   for (const row of rows) {
      const name = cell(row, "col_name");
      const text = cell(row, "data_type");
      if (typeof name !== "string" || typeof text !== "string") {
         throw new Error(
            "DESCRIBE QUERY answered a row with no column name or type",
         );
      }
      const parsed = parseDatabricksType(text);
      // A type this cannot read is one no DuckDB type is known to hold.
      const type: OriginType = parsed
         ? databricksOriginType(parsed)
         : {
              kind: "unmapped",
              origin: text.trim(),
              fix: textCastFix("STRING"),
           };
      out.push(originColumn(name, type, shapes.get(name)));
   }
   return out;
}
