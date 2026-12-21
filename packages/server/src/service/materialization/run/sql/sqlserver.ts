// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * SQL Server's SQL text: `sys.objects` and its extended properties (a
 * table's comment), and its typed date and timestamp casts.
 */

import { sqlStringConstant, TablePath } from "../../../core/quoting";
import {
   type DialectSql,
   RelationProbeUnsupportedError,
   UNREGISTERED_SQL,
} from "./port";

/** A SQL Server name takes at most a schema, never a database. */
function assertSqlServerShape(segments: string[]): void {
   if (segments.length > 2) {
      throw new RelationProbeUnsupportedError(
         `a SQL Server name takes at most a schema, not '${segments.join(".")}'`,
      );
   }
}

export const SQLSERVER_SQL: DialectSql = Object.freeze({
   ...UNREGISTERED_SQL,
   relationProbe(this: DialectSql, segments: string[], dialect: string) {
      assertSqlServerShape(segments);
      return (
         `SELECT CASE o.type WHEN 'V' THEN 'VIEW' ELSE 'TABLE' END AS kind, ` +
         `CAST(ep.value AS nvarchar(4000)) AS comment, ` +
         `DB_NAME() AS location_database, SCHEMA_NAME(o.schema_id) AS location_schema, o.name AS location_name FROM sys.objects o ` +
         `LEFT JOIN sys.extended_properties ep ON ep.class = 1 AND ep.major_id = o.object_id ` +
         `AND ep.minor_id = 0 AND ep.name = N'MS_Description' ` +
         `WHERE o.object_id = OBJECT_ID(${this.literal(TablePath.render(segments, dialect), dialect)})`
      );
   },
   tableComment(
      this: DialectSql,
      segments: string[],
      comment: string,
      dialect: string,
      table: string,
   ) {
      const schema =
         segments.length === 2
            ? this.literal(segments[0], dialect)
            : "SCHEMA_NAME()";
      // An EXEC argument takes a constant, not the expression a line
      // break makes of a SQL Server string.
      const name = sqlStringConstant(segments[segments.length - 1], dialect);
      const value = sqlStringConstant(comment, dialect);
      const property =
         `@name = N'MS_Description', @value = ${value}, @level0type = N'SCHEMA', ` +
         `@level0name = @schema, @level1type = N'TABLE', @level1name = ${name}`;
      return [
         `DECLARE @schema sysname = ${schema};`,
         `IF EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 1 ` +
            `AND major_id = OBJECT_ID(${this.literal(table, dialect)}) AND minor_id = 0 ` +
            `AND name = N'MS_Description')`,
         `   EXEC sys.sp_updateextendedproperty ${property};`,
         "ELSE",
         `   EXEC sys.sp_addextendedproperty ${property};`,
      ].join("\n");
   },
   numberText: (expression: string) => `CAST(${expression} AS VARCHAR(100))`,
   dateLiteral: (text: string) => `CAST('${text}' AS date)`,
   timestampLiteral: (text: string, zoned: boolean) =>
      zoned
         ? `CAST('${text}+00:00' AS datetimeoffset(7))`
         : `CAST('${text}' AS datetime2(7))`,
} satisfies DialectSql);
