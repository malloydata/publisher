// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Frozen. The checksum of every migration that imports this file covers its
// text (file_checksums.ts), so any edit here, a new function or a comment
// included, changes the checksums of 0001, 0009, 0010 and 0011, and every
// store that applied them would refuse to start. A new helper goes in a new
// module, which the migrations that need it import.
//
// Reads a migration's `run` uses to decide what a store with no ledger
// already holds. Every migration up to 0019 must be idempotent, because a
// store from a release before the ledger may already hold any prefix of the
// history (docs/migrations.md, "The history before the ledger").

import type { TransactionQueries } from "../duckdb/DuckDBConnection";

export type Queries = Pick<TransactionQueries, "all" | "run">;

/** A table's columns as `PRAGMA table_info` reports them; [] when it is absent. */
export async function tableColumns(
   q: Queries,
   table: string,
): Promise<{ name: string; pk: boolean }[]> {
   const present = await q.all<{ name: string }>(
      "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
      [table],
   );
   if (present.length === 0) {
      return [];
   }
   return q.all<{ name: string; pk: boolean }>(`PRAGMA table_info('${table}')`);
}

export async function tableExists(q: Queries, table: string): Promise<boolean> {
   return (await tableColumns(q, table)).length > 0;
}

/** The columns of `table`'s primary key; [] when it has none or is absent. */
export async function primaryKey(q: Queries, table: string): Promise<string[]> {
   return (await tableColumns(q, table))
      .filter((column) => Boolean(column.pk))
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
