// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import history from "./schema_history.json";

/** One release whose declared publisher.db schema differs from the release before it. */
export interface SchemaEra {
   release: string;
   /** The CREATE TABLE and CREATE INDEX statements that release's boot ran. */
   ddl: string[];
   /** `table.column` → type, nullability and default; `table#KIND(columns)` for each constraint. */
   shape: Record<string, string>;
}

// The JSON's inferred type is a union of every era's literal keys.
export const SCHEMA_ERAS = history.eras as unknown as SchemaEra[];

export function era(release: string): SchemaEra {
   const found = SCHEMA_ERAS.find((e) => e.release === release);
   if (!found) throw new Error(`No schema era for ${release}`);
   return found;
}

/**
 * A store's shape in the form schema_history.json records: one key per
 * column (`table.column` → `TYPE[ NOT NULL][ DEFAULT expr]`) and one per
 * constraint other than NOT NULL (`table#KIND(col,…)` → "").
 */
export async function shapeKeys(
   all: (query: string) => Promise<Record<string, unknown>[]>,
): Promise<Record<string, string>> {
   const shape: Record<string, string> = {};
   const columns = await all(
      `SELECT table_name, column_name, data_type, is_nullable, column_default
       FROM duckdb_columns()
       WHERE schema_name = 'main' AND database_name = current_database()
       ORDER BY table_name, column_index`,
   );
   for (const c of columns) {
      shape[`${c.table_name}.${c.column_name}`] =
         `${c.data_type}${c.is_nullable ? "" : " NOT NULL"}` +
         `${c.column_default ? ` DEFAULT ${c.column_default}` : ""}`;
   }
   const constraints = await all(
      `SELECT table_name, constraint_type, constraint_column_names
       FROM duckdb_constraints()
       WHERE schema_name = 'main' AND database_name = current_database()
         AND constraint_type <> 'NOT NULL'
       ORDER BY table_name, constraint_type, constraint_column_names`,
   );
   for (const c of constraints) {
      shape[
         `${c.table_name}#${c.constraint_type}(${(c.constraint_column_names as string[]).join(",")})`
      ] = "";
   }
   return Object.fromEntries(
      Object.entries(shape).sort(([a], [b]) => a.localeCompare(b)),
   );
}
