// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as Trino types them, read at load by
 * `PREPARE` and `DESCRIBE OUTPUT` on a describe session of its own
 * (trino_session.ts): the coordinator parses the text as one statement and
 * analyzes it, and nothing of it executes. Malloy's own types drop a
 * decimal's precision and scale and a timestamp's precision.
 *
 * Types, as DuckDB holds each exactly:
 *
 *  - `boolean`, `tinyint`, `smallint`, `integer`, `bigint`, `real` (`FLOAT`),
 *    `double`, `date` and `uuid` as DuckDB's own.
 *  - `decimal(p,s)` as `DECIMAL(p,s)`. Trino gives every decimal a fixed
 *    precision and scale, aggregates and arithmetic included (`sum` of
 *    `decimal(10,2)` is `decimal(38,2)`), and never past 38, so no Trino
 *    column is `extract-numeric-unconstrained`.
 *  - `varchar` and `varchar(n)` as `VARCHAR`, compared byte for byte: Trino
 *    compares strings by their UTF-8 bytes, which is code-point order, as
 *    the copy does.
 *  - `char(n)` as `VARCHAR`, but its comparison pads with spaces
 *    (`char(3) 'a' = 'a  '`), which the copy does not: refused until it is
 *    cast to `varchar` and declared `compare="exact"`, one fix.
 *  - `timestamp(p)` as `TIMESTAMP`; `timestamp(p) with time zone` as
 *    `TIMESTAMP WITH TIME ZONE`, the instant, its zone not kept; `time(p)`
 *    as `TIME`. Each is held to the microsecond at any precision: a value
 *    with a digit past it fails the build (`extract-precision-lost`).
 *  - `array(T)` as a list and `row(name T, …)` as a struct, member by
 *    member. A row with an unnamed field has no struct DuckDB can name.
 *  - Refused, with a cast to `varchar` where Trino has one:
 *    `time with time zone`, `interval …` and `ipaddress`; and with none:
 *    `json` (Trino casts a JSON document to `varchar` only when it is a
 *    string), `varbinary`, `map(K,V)` (a type Malloy cannot declare) and any
 *    other.
 *
 * Connector-dependent behaviour: Trino evaluates every comparison by its
 * own rules, which each connector must keep when it pushes one down (the
 * PostgreSQL and MySQL connectors, for one, do not push down a range
 * predicate on text unless told the remote collation agrees), so a column
 * is read as Trino compares it, never as the system behind the catalog
 * does.
 */

import { randomUUID } from "crypto";
import type { Connection } from "@malloydata/malloy";
import { connectionConfigOf } from "../connection_type";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import type { components } from "../../api";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";
import {
   type CastFamily,
   decimalType,
   notOneSelect,
   type OriginCast,
   originColumn,
   type OriginColumn,
   type OriginType,
} from "./extract_types";
import {
   type TrinoResult,
   type TrinoSession,
   trinoQuery,
   trinoSessionOf,
} from "./trino_session";

type ApiConnection = components["schemas"]["Connection"];

/**
 * The type of every cast this describe writes in a fix (`::"<type>"`), by
 * what it does to the value.
 */
export const TRINO_CAST_TYPES: Readonly<Record<string, CastFamily>> = {
   VARCHAR: "text",
};

/** The cast to text, for a type Trino can cast to `varchar`. */
const TO_VARCHAR: OriginCast = {
   cast: '::"VARCHAR"',
   changesValues: true,
   note: "the extract holds the value's text, which a reader cannot compare or aggregate as the original type",
};

/** Trino's scalar types an extract holds exactly, as DuckDB types them. */
const EXACT: Readonly<Record<string, string>> = {
   boolean: "BOOLEAN",
   tinyint: "TINYINT",
   smallint: "SMALLINT",
   integer: "INTEGER",
   bigint: "BIGINT",
   real: "FLOAT",
   double: "DOUBLE",
   date: "DATE",
   uuid: "UUID",
};

/** The words that continue a type's name: `timestamp(3) with time zone`, `interval day to second`. */
const TYPE_WORDS: ReadonlySet<string> = new Set([
   "with",
   "without",
   "time",
   "zone",
   "day",
   "to",
   "second",
   "year",
   "month",
   "precision",
]);

/** A Trino type as `DESCRIBE OUTPUT` writes it, parsed. */
export type TrinoType =
   | {
        readonly kind: "named";
        /** Lower-cased, words joined by one space: `timestamp with time zone`. */
        readonly name: string;
        readonly args: readonly number[];
        readonly text: string;
     }
   | {
        readonly kind: "array";
        readonly element: TrinoType;
        readonly text: string;
     }
   | {
        readonly kind: "map";
        readonly key: TrinoType;
        readonly value: TrinoType;
        readonly text: string;
     }
   | {
        readonly kind: "row";
        readonly fields: readonly {
           readonly name?: string;
           readonly type: TrinoType;
        }[];
        readonly text: string;
     };

/**
 * `text`, a type as Trino writes it (`decimal(12,2)`, `timestamp(3) with
 * time zone`, `row(id bigint, "a b" varchar)`, `array(map(varchar,
 * integer))`), parsed; throws when it does not parse.
 */
export function parseTrinoType(text: string): TrinoType {
   let pos = 0;
   const space = () => {
      while (pos < text.length && /\s/.test(text[pos])) pos++;
   };
   const fail = (): never => {
      throw new Error(`a Trino type that does not parse: ${text}`);
   };
   const word = (): string | undefined => {
      space();
      const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(text.slice(pos));
      if (!m) return undefined;
      pos += m[0].length;
      return m[0];
   };
   const take = (ch: string): boolean => {
      space();
      if (text[pos] !== ch) return false;
      pos++;
      return true;
   };
   const quoted = (): string | undefined => {
      space();
      if (text[pos] !== '"') return undefined;
      let value = "";
      pos++;
      for (;;) {
         if (pos >= text.length) fail();
         if (text[pos] === '"') {
            if (text[pos + 1] === '"') {
               value += '"';
               pos += 2;
               continue;
            }
            pos++;
            return value;
         }
         value += text[pos++];
      }
   };
   const type = (): TrinoType => {
      const start = pos;
      const head = word()?.toLowerCase() ?? fail();
      if (head === "array") {
         if (!take("(")) fail();
         const element = type();
         if (!take(")")) fail();
         return { kind: "array", element, text: text.slice(start, pos).trim() };
      }
      if (head === "map") {
         if (!take("(")) fail();
         const key = type();
         if (!take(",")) fail();
         const value = type();
         if (!take(")")) fail();
         return {
            kind: "map",
            key,
            value,
            text: text.slice(start, pos).trim(),
         };
      }
      if (head === "row") {
         if (!take("(")) fail();
         const fields: { name?: string; type: TrinoType }[] = [];
         do {
            const name = quoted();
            if (name !== undefined) {
               fields.push({ name, type: type() });
               continue;
            }
            // `name type`, or an unnamed field's type alone (`integer`,
            // `decimal(10,2)`, `timestamp with time zone`).
            const save = pos;
            const first = word() ?? fail();
            space();
            const after = pos;
            const next = word()?.toLowerCase();
            pos = save;
            if (
               next === undefined ||
               TYPE_WORDS.has(next) ||
               /[,()]/.test(text[after] ?? "")
            ) {
               fields.push({ type: type() });
            } else {
               word();
               fields.push({ name: first, type: type() });
            }
         } while (take(","));
         if (!take(")")) fail();
         return { kind: "row", fields, text: text.slice(start, pos).trim() };
      }
      const args: number[] = [];
      if (take("(")) {
         do {
            space();
            const m = /^\d+/.exec(text.slice(pos)) ?? fail();
            args.push(Number(m[0]));
            pos += m[0].length;
         } while (take(","));
         if (!take(")")) fail();
      }
      const words = [head];
      // Trailing words of the type's own name.
      for (;;) {
         const save = pos;
         const w = word()?.toLowerCase();
         if (w === undefined) break;
         if (!TYPE_WORDS.has(w)) {
            pos = save;
            break;
         }
         words.push(w);
      }
      return {
         kind: "named",
         name: words.join(" "),
         args,
         text: text.slice(start, pos).trim(),
      };
   };
   const parsed = type();
   space();
   if (pos !== text.length) fail();
   return parsed;
}

/** `t` as an {@link OriginType}: what DuckDB holds it as, or why nothing does. */
export function trinoOriginType(t: TrinoType): OriginType {
   switch (t.kind) {
      case "array":
         return {
            kind: "list",
            origin: t.text,
            element: trinoOriginType(t.element),
         };
      case "map":
         return { kind: "unmapped", origin: t.text };
      case "row":
         if (t.fields.some((f) => f.name === undefined)) {
            return { kind: "unmapped", origin: t.text };
         }
         return {
            kind: "struct",
            origin: t.text,
            fields: t.fields.map((f) => ({
               name: f.name!,
               type: trinoOriginType(f.type),
            })),
         };
      default:
         return namedType(t);
   }
}

function namedType(t: Extract<TrinoType, { kind: "named" }>): OriginType {
   const origin = t.text;
   const exact = EXACT[t.name];
   if (exact !== undefined) return { kind: "scalar", origin, duckdb: exact };
   switch (t.name) {
      case "decimal": {
         const [p, s = 0] = t.args;
         const duckdb = p === undefined ? undefined : decimalType(p, s);
         return duckdb === undefined
            ? { kind: "unmapped", origin }
            : { kind: "scalar", origin, duckdb };
      }
      case "varchar":
         return {
            kind: "scalar",
            origin,
            duckdb: "VARCHAR",
            text: { kind: "bytewise" },
         };
      case "char":
         return {
            kind: "scalar",
            origin,
            duckdb: "VARCHAR",
            text: {
               kind: "equality",
               reason: `is ${origin}, which pads with spaces`,
            },
            textCast: {
               cast: '::"VARCHAR"',
               changesValues: true,
               note: "the extract holds the value as varchar, its padding kept",
            },
         };
      case "timestamp":
         return { kind: "scalar", origin, duckdb: "TIMESTAMP" };
      case "timestamp with time zone":
         return {
            kind: "scalar",
            origin,
            duckdb: "TIMESTAMP WITH TIME ZONE",
         };
      case "time":
         return { kind: "scalar", origin, duckdb: "TIME" };
      case "time with time zone":
      case "interval day to second":
      case "interval year to month":
      case "ipaddress":
         return { kind: "unmapped", origin, fix: TO_VARCHAR };
      default:
         return { kind: "unmapped", origin };
   }
}

/** The session a Trino connection's extract reads through, from the configuration it was resolved from. */
export function trinoSessionOfConnection(connection: Connection): TrinoSession {
   const config = connectionConfigOf(connection) as ApiConnection | undefined;
   if (config?.type !== "trino") {
      throw new Error(`${connection.name} has no Trino configuration`);
   }
   return trinoSessionOf(config);
}

/** The words a Trino query begins with. */
const QUERY_HEADS: ReadonlySet<string> = new Set([
   "SELECT",
   "WITH",
   "VALUES",
   "TABLE",
]);

/**
 * The first word of `sql`, upper-cased, past whitespace, `--` and `/* *\/`
 * comments and opening parentheses; undefined when it begins with none.
 */
export function leadingWord(sql: string): string | undefined {
   let i = 0;
   for (;;) {
      while (i < sql.length && (/\s/.test(sql[i]) || sql[i] === "(")) i++;
      if (sql.startsWith("--", i)) {
         const end = sql.indexOf("\n", i);
         if (end < 0) return undefined;
         i = end + 1;
      } else if (sql.startsWith("/*", i)) {
         const end = sql.indexOf("*/", i + 2);
         if (end < 0) return undefined;
         i = end + 2;
      } else break;
   }
   return /^[A-Za-z]+/.exec(sql.slice(i))?.[0].toUpperCase();
}

/** The `DESCRIBE OUTPUT` columns this reads, as Trino names them. */
const COLUMN_NAME = "Column Name";
const TYPE = "Type";

/**
 * Each output column of `sql` as Trino types it, by `PREPARE` and
 * `DESCRIBE OUTPUT` within `deadline`, then `DEALLOCATE PREPARE`. `query` is
 * a test seam: by default a session on the connection's coordinator.
 */
export async function describeTrinoColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
   query: TrinoQuery = sessionQuery(trinoSessionOfConnection(connection)),
): Promise<OriginColumn[]> {
   // Trino prepares and describes any one statement (a `CREATE TABLE AS`
   // describes as `rows bigint`); in its grammar, one that begins SELECT,
   // WITH, VALUES or TABLE, or a parenthesis, is a query.
   const head = leadingWord(sql);
   if (head === undefined || !QUERY_HEADS.has(head)) {
      throw notOneSelect(`it begins ${head ?? "with no keyword"}`);
   }
   const name = `publisher_extract_${randomUUID().replace(/-/g, "")}`;
   const prepared = await query(`PREPARE ${name} FROM ${sql}`, deadline);
   if (prepared.addedPrepare === undefined) {
      throw new Error("Trino did not prepare the extract query");
   }
   let described: TrinoResult;
   try {
      described = await query(
         `DESCRIBE OUTPUT ${name}`,
         deadline,
         prepared.addedPrepare,
      );
   } finally {
      await query(
         `DEALLOCATE PREPARE ${name}`,
         deadline,
         prepared.addedPrepare,
      ).catch(() => undefined);
   }
   const nameAt = described.columns.indexOf(COLUMN_NAME);
   const typeAt = described.columns.indexOf(TYPE);
   if (nameAt < 0 || typeAt < 0) {
      throw new Error("DESCRIBE OUTPUT answered no column names and types");
   }
   if (described.rows.length === 0) {
      throw notOneSelect("Trino describes no output column");
   }
   return described.rows.map((row) => {
      const column = String(row[nameAt]);
      const type = String(row[typeAt]);
      let parsed: OriginType;
      try {
         parsed = trinoOriginType(parseTrinoType(type));
      } catch {
         parsed = { kind: "unmapped", origin: type };
      }
      return originColumn(column, parsed, shapes.get(column));
   });
}

/** One statement of a describe, answered whole within its deadline. */
export type TrinoQuery = (
   sql: string,
   deadline: DescribeDeadline,
   prepared?: string,
) => Promise<TrinoResult>;

/** A {@link TrinoQuery} on `session`. */
function sessionQuery(session: TrinoSession): TrinoQuery {
   return async (sql, deadline, prepared) => {
      try {
         return await trinoQuery(session, sql, {
            ...(prepared !== undefined ? { prepared } : {}),
            signal: AbortSignal.timeout(deadline.left("Trino")),
         });
      } catch (err) {
         if (
            err instanceof Error &&
            (err.name === "TimeoutError" || err.name === "AbortError")
         ) {
            throw new DescribeTimeoutError("Trino", deadline.ms);
         }
         throw err;
      }
   };
}
