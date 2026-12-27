// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a build nests a query to read from it: the plain derived table, and
 * each dialect's own where that does not do.
 */

import { SQLSERVER } from "../connections/types/sqlserver";
import { hoistedCtes } from "./sqlserver_subselect";

/**
 * `FROM (<select>) AS <alias>`, safe for any SELECT a build produces: a
 * trailing terminator would end the subselect early, and the closing paren goes
 * on its own line so a trailing `--` comment cannot swallow it. One spelling for
 * every build-side wrapper (the partitioned insert's ORDER BY, the declared-type
 * cast), so a fix to one cannot miss the other.
 */
export function fromSubselect(selectSQL: string, alias: string): string {
   const inner = selectSQL.replace(/[\s;]+$/, "");
   return `FROM (\n${inner}\n) AS ${alias}`;
}

/**
 * How a dialect nests a query to read from it: the `FROM (…) AS <alias>`
 * clause, and the `WITH …, ` the outer SELECT must begin with (empty but
 * where a dialect refuses a WITH inside a derived table and hoists its
 * CTEs in front: T-SQL). The outer statement is `${with}SELECT … ${from}`.
 */
export type SqlSubselect = (
   sql: string,
   alias: string,
) => { with: string; from: string };

/** The subselect every dialect but one that registers its own reads. */
export const plainSubselect: SqlSubselect = (sql, alias) => ({
   with: "",
   from: fromSubselect(sql, alias),
});

/**
 * Each dialect's own subselect, by Malloy dialect name, where the plain one
 * does not do: one registry for an extract's staged read and its delta.
 * Each registers with one entry.
 */
export const SUBSELECTS: ReadonlyMap<string, SqlSubselect> = new Map([
   [
      SQLSERVER.type,
      (sql: string, alias: string) =>
         hoistedCtes(sql, alias) ?? plainSubselect(sql, alias),
   ],
]);

/** `dialect`'s subselect: its registered one, else {@link plainSubselect}. */
export function subselectFor(dialect: string): SqlSubselect {
   return SUBSELECTS.get(dialect) ?? plainSubselect;
}
