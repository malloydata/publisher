// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A MySQL origin's exact read (extract_origin_read.ts), run through DuckDB's
 * `mysql` extension (dialects/mysql.ts, on a session pinned to UTC), from
 * the query's columns as MySQL describes them at build (mysql_describe.ts):
 *
 *  - **Text is converted to utf8mb4.** The extension reads text under a
 *    `_bin` collation, which carries the binary flag, as a BLOB; converted,
 *    it arrives as VARCHAR, each character valid in its character set
 *    unchanged. Every text column is
 *    converted, so no collation's flags decide the copy's type.
 *  - **A DECIMAL is cast to the width the extension reads.** The extension
 *    types a DECIMAL two digits narrower than its length, a digit short for
 *    a scale of 0 and for an unsigned one, and fails on a full-width value:
 *    each is cast to the signed DECIMAL whose length it reads as the
 *    column's own precision and scale.
 *  - **`GROUP_CONCAT` as Malloy reads it.** The statement sets
 *    `group_concat_max_len` as Malloy's sessions do, so a `string_agg` is
 *    never cut short at MySQL's default 1024 bytes.
 *  - **Checks.** One per DATE, DATETIME or TIMESTAMP column, 0 on a row
 *    holding MySQL's zero date (`0000-00-00`), which the extension stores as
 *    NULL; and one, 0 on every row, when the read's own session reads `\`
 *    in a string literal as itself (`NO_BACKSLASH_ESCAPES`), as Malloy's SQL
 *    does not (its sessions clear it: dialects/mysql.ts). A flagged row
 *    fails the build before it commits, not retryable.
 *
 * Every name in the SQL is a described column name, quoted; no caller text
 * is spliced into it.
 */

import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import { MYSQL } from "../../dialects/mysql";
import { quoteIdentifier } from "../../quoting";
import type { PlannedExtract } from "../domain/extract_generation";
import { subselectFor } from "../subselect";
import { ExtractBuildRefusedError } from "./extract_build_errors";

/** The read, as extract_origin_read.ts's `ExtractOriginRead` takes it. */
interface MysqlRead {
   wrap(sql: string): string;
   checks: string[];
   findings(row: Record<string, unknown>): never[];
}

/**
 * The `GROUP_CONCAT` limit Malloy's own MySQL sessions set
 * (`@malloydata/db-mysql`). The extension's session keeps MySQL's default
 * of 1024 bytes, past which `string_agg` is cut short with only a warning.
 */
export const MYSQL_GROUP_CONCAT_MAX_LEN = 10_000_000;

/** The check that the read's session parses string literals as Malloy writes them. */
const ESCAPES_CHECK = "__publisher_escapes";

/** A described column's DuckDB `DECIMAL(p,s)`, as its precision and scale. */
function decimalOf(
   c: ExtractDescribedColumn,
): { p: number; s: number } | undefined {
   const m = /^DECIMAL\((\d+),(\d+)\)$/.exec(c.duckdbType ?? "");
   return m ? { p: Number(m[1]), s: Number(m[2]) } : undefined;
}

/**
 * How the read writes described column `c`, written `column` (quoted), so
 * the extension stores the type the describe chose (see the module comment).
 */
export function mysqlReadExpression(
   c: ExtractDescribedColumn,
   column: string,
): string {
   if (c.duckdbType === "VARCHAR") return `CONVERT(${column} USING utf8mb4)`;
   const decimal = decimalOf(c);
   if (decimal) {
      const unsigned = /\bunsigned\b/i.test(c.originType);
      if (decimal.s === 0 || unsigned) {
         const widened = decimal.s === 0 ? decimal.p + 1 : decimal.p;
         return `CAST(${column} AS DECIMAL(${widened},${decimal.s}))`;
      }
   }
   return column;
}

/**
 * Whether described column `c` may hold MySQL's zero date: one the copy
 * stores as a DATE or TIMESTAMP (a MySQL DATE, DATETIME or TIMESTAMP).
 */
function mayHoldZeroDate(c: ExtractDescribedColumn): boolean {
   return c.duckdbType === "DATE" || c.duckdbType === "TIMESTAMP";
}

/**
 * The exact read of `planned` from a MySQL origin, given its `described`
 * columns (the build describes them; absent, the build cannot run).
 */
export function mysqlOriginRead(
   planned: PlannedExtract,
   described?: readonly ExtractDescribedColumn[],
): MysqlRead {
   if (described === undefined) {
      throw new ExtractBuildRefusedError(
         `its origin ${planned.originConnection} is described at build, which this run cannot`,
      );
   }
   const q = (name: string) => quoteIdentifier(name, MYSQL.type);
   // By position: a check named after its column could meet another's.
   const checkOf = (i: number) => `__publisher_zero_date_${i}`;
   const dated = described.filter(mayHoldZeroDate);
   const columns = described.map((c) => {
      const column = `__o.${q(c.name)}`;
      const read = mysqlReadExpression(c, column);
      return read === column ? read : `${read} AS ${q(c.name)}`;
   });
   const checks = [
      ...dated.map((c, i) => {
         const v = `__o.${q(c.name)}`;
         return `CASE WHEN ${v} IS NOT NULL AND (MONTH(${v}) = 0 OR DAYOFMONTH(${v}) = 0) THEN 0 ELSE 1 END AS ${q(checkOf(i))}`;
      }),
      `CASE WHEN @@SESSION.sql_mode LIKE '%NO_BACKSLASH_ESCAPES%' THEN 0 ELSE 1 END AS ${q(ESCAPES_CHECK)}`,
   ];
   const label = planned.label ?? planned.queryName;
   const flagged = (v: unknown) =>
      v !== null && v !== undefined && Number(v) === 0;
   return {
      wrap: (sql) => {
         const nested = subselectFor(MYSQL.type)(sql, "__o");
         // The hint holds for the whole statement, the query nested in it
         // included, as Malloy's session setting does for its own reads.
         return `${nested.with}SELECT /*+ SET_VAR(group_concat_max_len = ${MYSQL_GROUP_CONCAT_MAX_LEN}) */ ${[...columns, ...checks].join(", ")} ${nested.from}`;
      },
      checks: [...dated.map((_, i) => checkOf(i)), ESCAPES_CHECK],
      findings: (row) => {
         if (flagged(row[ESCAPES_CHECK])) {
            throw new ExtractBuildRefusedError(
               `its read's session on ${planned.originConnection} reads \\ in a string literal as itself (sql_mode NO_BACKSLASH_ESCAPES), where the extract's SQL escapes with it: clear NO_BACKSLASH_ESCAPES from the server's global sql_mode`,
            );
         }
         const zero = dated.find((_, i) => flagged(row[checkOf(i)]));
         if (zero) {
            throw new ExtractBuildRefusedError(
               `${label}.${zero.name} holds a zero date on ${planned.originConnection}, a value MySQL allows outside its date range and no DuckDB date holds: clear it at the origin, or leave ${zero.name} out of the query`,
            );
         }
         return [];
      },
   };
}
