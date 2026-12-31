// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which columns of a database's tables hold values as they were written.
 *
 * A query under an access rule (`reads/access_terms.ts`) is answered from stored
 * tables only where each field that its conditions compare is such a column. A view, a
 * foreign table, SQL that an author wrote and a column that is computed as it is
 * read hold none, and nor does what is not known.
 *
 * `connections/real_columns.ts` asks a database: when a version is bound, and
 * before and after each build, which records what both found in its table's contract.
 *
 * Pure.
 */

import { capabilitiesOf } from "./dialect";

/** Whether a database of `dialect` is asked which columns are real. Elsewhere none is. */
export const tellsRealColumns = (dialect: unknown): boolean =>
   capabilitiesOf(dialect).realColumns !== undefined;

/** Whether its text waits for {@link TEXT_IS_PROVED}. */
export const isTextUnproved = (dialect: unknown): boolean =>
   capabilitiesOf(dialect).realColumns === "text_unproved";

/**
 * Whether a text column of such a dialect, Snowflake, can be real. What a table that is
 * made from a query keeps of a collation is not written down, so it waits for a run there.
 */
export const TEXT_IS_PROVED: boolean = false;

/** Of one table. `every`: a data file, whose columns are all its own. */
export type RealColumns = readonly string[] | "every";

/** By the name that a model has for the table. One that is not in it has none. */
export type RealTables = ReadonlyMap<string, RealColumns>;

/** A column that a condition compares, unchanged. */
export interface ComparedColumn {
   connectionName: string;
   table: string;
   column: string;
}

/** What two reads of `tables` both found, for a contract: a table that has none is in it. */
export function realInBoth(
   tables: readonly string[],
   before: RealTables,
   after: RealTables,
): Record<string, RealColumns> {
   return Object.fromEntries(
      tables.map((table) => {
         const [a, b] = [before.get(table) ?? [], after.get(table) ?? []];
         if (a === "every") return [table, b];
         return [table, b === "every" ? a : a.filter((c) => b.includes(c))];
      }),
   );
}

/** A contract's record as it is read back. What is not well formed has none. */
export function parseRealColumns(
   raw: unknown,
): Record<string, RealColumns> | undefined {
   if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      return undefined;
   }
   return Object.fromEntries(
      Object.entries(raw).map(([table, columns]) => [
         table,
         columns === "every"
            ? columns
            : Array.isArray(columns)
              ? columns.filter((c): c is string => typeof c === "string")
              : [],
      ]),
   );
}

/**
 * Whether each of `columns` is real: `now`, and as each stored table was built, where
 * its build recorded the table it is of. `unknown`: a stored table that may compare
 * text in another way than what it was built from, so that nothing is real.
 */
export function areReal(
   columns: readonly ComparedColumn[],
   now: (connectionName: string) => RealTables | undefined,
   built: readonly (Record<string, RealColumns> | "unknown")[],
): boolean {
   return columns.every(({ connectionName, table, column }) => {
      const holds = (found: RealColumns | undefined) =>
         found === "every" || found?.includes(column) === true;
      return (
         holds(now(connectionName)?.get(table)) &&
         built.every(
            (then) =>
               then !== "unknown" &&
               (!Object.hasOwn(then, table) || holds(then[table])),
         )
      );
   });
}
