// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * MySQL's SQL text: a backslash-escaping string body, the ownership probe
 * and table comment in its own catalog, and a name resolved in the
 * connection's database. Its literal is the one owner's (`quoting.ts`).
 */

import {
   escapeStringBody,
   QUOTE_DOUBLED_BACKSLASH,
} from "../../materialization/domain/sql_literal";
import { type DialectSql, UNREGISTERED_SQL } from "./port";

export const MYSQL_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   // Every session reads `\` as an escape (MYSQL_SESSION_SETUP_SQL clears
   // NO_BACKSLASH_ESCAPES, and a session that keeps it is refused), so a
   // backslash is doubled, or a value ending in one swallows the closing
   // quote.
   escape: (value: string) => escapeStringBody(value, QUOTE_DOUBLED_BACKSLASH),
   // Probed by the ownership mark's own query, not the relation probe.
   ownedTableProbe(this: DialectSql, segments: string[], dialect: string) {
      const lit = (v: string) => this.literal(v, dialect);
      const schema =
         segments.length > 1
            ? lit(segments[segments.length - 2])
            : "DATABASE()";
      return (
         `SELECT TABLE_TYPE AS kind, TABLE_COMMENT AS comment, ` +
         `TABLE_SCHEMA AS location_schema, TABLE_NAME AS location_name FROM information_schema.TABLES ` +
         `WHERE TABLE_SCHEMA = ${schema} AND TABLE_NAME = ${lit(segments[segments.length - 1])}`
      );
   },
   tableComment(
      _segments: string[],
      comment: string,
      _dialect: string,
      table: string,
      literal: string,
   ) {
      // The table option takes a literal, not the CONCAT a backslash needs
      // (see quoting.ts mysqlString). Publisher's marks are percent-encoded,
      // so none holds one.
      if (comment.includes("\\")) {
         throw new Error(
            "a MySQL table comment cannot hold a backslash: it would read differently under NO_BACKSLASH_ESCAPES",
         );
      }
      return `ALTER TABLE ${table} COMMENT = ${literal}`;
   },
   numberText: (expression: string) => `CAST(${expression} AS CHAR)`,
   // It resolves an unqualified name in the connection's database, and its
   // `information_schema` shows every database's tables.
   unqualifiedSchemaFilter: " AND table_schema = DATABASE()",
} satisfies DialectSql);
