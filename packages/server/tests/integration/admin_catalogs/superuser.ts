// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { connectPgClient } from "../../../src/service/connections/postgres_conninfo";
import { inlinedSnapshotColumns } from "../../../src/service/materialization/run/ducklake_table_stats";

/** The Postgres superuser the admin integration specs provision with; they skip without it. */
export const SUPERUSER = process.env.PUBLISHER_TEST_ADMIN_SUPERUSER;

/** Runs one statement as the superuser against `database`, on its own connection. */
export async function superuser(
   sql: string,
   database = "postgres",
): Promise<Record<string, unknown>[]> {
   const client = await connectPgClient(
      "test",
      `${SUPERUSER} dbname=${database}`,
   );
   try {
      return (await client.query(sql)).rows;
   } finally {
      await client.end();
   }
}

/** The live rows of one inlined-data table of `catalog`, whose snapshot column's name depends on the catalog's format. */
export async function liveInlinedRows(
   catalog: string,
   inlinedTable: string,
   database: string,
): Promise<number> {
   const [version] = await superuser(
      `select value from ${catalog}.ducklake_metadata where key = 'version'`,
      database,
   );
   const { end } = inlinedSnapshotColumns(version?.value);
   const [counted] = await superuser(
      `select count(*)::int as n from ${catalog}."${inlinedTable}" where ${end} is null`,
      database,
   );
   return Number(counted.n);
}
