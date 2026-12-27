// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Frozen once shipped. The checksum of every migration that imports this file
// covers its text (file_checksums.ts), so an edit here, a comment included,
// changes the checksums of 0001, 0009, 0010 and 0011. A new helper goes in a
// new module, which the migrations that need it import.
//
// Reads a migration's `run` uses to decide what a store with no ledger already
// holds (docs/migrations.md, "The history before the ledger"). They read
// `information_schema`, which the embedded DuckDB store and a Postgres catalog
// both answer, in the schema the catalog's tables live in.

import type { CatalogQueries } from "../catalog_driver";

export type Queries = Pick<CatalogQueries, "all" | "run">;

/** A table's columns, in table order, and whether each is in its primary key; [] when it is absent. */
export async function tableColumns(
   q: Queries,
   table: string,
): Promise<{ name: string; pk: boolean }[]> {
   const columns = await q.all<{ name: string }>(
      `SELECT column_name AS name FROM information_schema.columns
       WHERE table_schema = current_schema() AND table_name = ?
       ORDER BY ordinal_position`,
      [table],
   );
   if (columns.length === 0) {
      return [];
   }
   const key = new Set(
      (
         await q.all<{ name: string }>(
            `SELECT kcu.column_name AS name
             FROM information_schema.table_constraints tc
             JOIN information_schema.key_column_usage kcu
               ON kcu.constraint_name = tc.constraint_name
              AND kcu.table_schema = tc.table_schema
              AND kcu.table_name = tc.table_name
             WHERE tc.constraint_type = 'PRIMARY KEY'
               AND tc.table_schema = current_schema()
               AND tc.table_name = ?`,
            [table],
         )
      ).map((row) => row.name),
   );
   return columns.map((column) => ({
      name: column.name,
      pk: key.has(column.name),
   }));
}

export async function tableExists(q: Queries, table: string): Promise<boolean> {
   return (await tableColumns(q, table)).length > 0;
}

/** The columns of `table`'s primary key, in table order; [] when it has none or is absent. */
export async function primaryKey(q: Queries, table: string): Promise<string[]> {
   return (await tableColumns(q, table))
      .filter((column) => column.pk)
      .map((column) => column.name);
}

/** Whether `table` holds at least one row; false when it is absent. */
export async function hasRows(q: Queries, table: string): Promise<boolean> {
   if (!(await tableExists(q, table))) {
      return false;
   }
   const rows = await q.all<{ one: number }>(
      `SELECT 1 AS one FROM "${table}" LIMIT 1`,
   );
   return rows.length > 0;
}
