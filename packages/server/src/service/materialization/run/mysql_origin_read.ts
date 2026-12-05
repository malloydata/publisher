// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A MySQL origin's exact read (extract_origin_read.ts): the extract's SQL,
 * prepared (never run) on a session of the read's own to learn each
 * column's MySQL type, then read through DuckDB's `mysql` extension with
 * each column as `mysqlReadExpression` writes it, so the copy holds the
 * type the load's describe predicted, plus a check column per DATE,
 * DATETIME or TIMESTAMP column that is 0 on a row holding MySQL's zero date
 * (`0000-00-00`), which the extension would store as NULL: the build fails
 * before it commits rather than store it.
 *
 * Every name in the SQL is a column name the prepare returned, quoted; no
 * caller text is spliced into it.
 */

import type { components } from "../../../api";
import { MYSQL } from "../../dialects/mysql";
import { DescribeDeadline } from "../../extracts/describe_timeout";
import {
   type MysqlField,
   mysqlMayHoldZeroDate,
   mysqlReadExpression,
   withMysqlSession,
   withPreparedFields,
} from "../../extracts/mysql_describe";
import { quoteIdentifier } from "../../quoting";
import type { PlannedExtract } from "../domain/extract_generation";
import { fromSubselect } from "../subselect";
import { ExtractBuildRefusedError } from "./extract_build_errors";

type ApiConnection = components["schemas"]["Connection"];

/** How long the read's prepare may take. */
const PREPARE_TIMEOUT_MS = 30_000;

/**
 * A MySQL origin's read, in extract_origin_read.ts's shape: its SQL, its
 * check columns, and what their first values fail the build with (a zero
 * date throws; no finding code names one).
 */
export interface MysqlOriginRead {
   readonly sql: string;
   readonly checks: readonly string[];
   findings(row: Record<string, unknown>): never[];
}

/** {@link mysqlOriginRead}'s SQL and checks over prepared `fields`. */
export function mysqlReadOf(
   planned: PlannedExtract,
   fields: readonly MysqlField[],
): MysqlOriginRead {
   const q = (name: string) => quoteIdentifier(name, MYSQL.type);
   // By position: a check named after its column could meet another's.
   const checkOf = (i: number) => `__publisher_zero_date_${i}`;
   const dated = fields.filter(mysqlMayHoldZeroDate);
   const columns = fields.map((f) => {
      const read = mysqlReadExpression(f, `__o.${q(f.name)}`);
      return read === `__o.${q(f.name)}` ? read : `${read} AS ${q(f.name)}`;
   });
   const checks = dated.map((f, i) => {
      const c = `__o.${q(f.name)}`;
      return `CASE WHEN ${c} IS NOT NULL AND (MONTH(${c}) = 0 OR DAYOFMONTH(${c}) = 0) THEN 0 ELSE 1 END AS ${q(checkOf(i))}`;
   });
   const label = planned.label ?? planned.queryName;
   return {
      sql: `SELECT ${[...columns, ...checks].join(", ")} ${fromSubselect(planned.sql, "__o")}`,
      checks: dated.map((_, i) => checkOf(i)),
      findings: (row) => {
         const zero = dated.find((_, i) => {
            const v = row[checkOf(i)];
            return v !== null && v !== undefined && Number(v) === 0;
         });
         if (zero) {
            throw new ExtractBuildRefusedError(
               `${label}.${zero.name} holds a zero date on ${planned.originConnection}, a value MySQL allows outside its date range and no DuckDB date holds: clear it at the origin, or leave ${zero.name} out of the query`,
            );
         }
         return [];
      },
   };
}

/**
 * The exact read of `planned` from the MySQL connection `origin`: its SQL
 * prepared on a session of `origin`'s own, then {@link mysqlReadOf}.
 */
export function mysqlOriginRead(
   planned: PlannedExtract,
   origin: ApiConnection,
): Promise<MysqlOriginRead> {
   const deadline = new DescribeDeadline(PREPARE_TIMEOUT_MS);
   return withMysqlSession(origin.mysqlConnection, deadline, (session) =>
      withPreparedFields(session, planned.sql, deadline, async (fields) =>
         mysqlReadOf(planned, fields),
      ),
   );
}
