// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** One row of a logs table, by column name. */
export type Row = Record<string, unknown>;

/**
 * Where the logs store's rows go. The local store is a DuckDB file
 * (local_sink.ts); another store (a DuckLake catalog, say) implements the
 * same three calls over the same tables.
 */
export interface LogSink {
   /** This store's id, stamped on every row this server writes (`server_id`). */
   readonly serverId: string;
   /** Insert `rows` into `table` (`schema.table`), replacing a stored row with the same `event_id`. */
   write(table: string, rows: readonly Row[]): Promise<void>;
   /** Delete Publisher's own rows (`server.*`) recorded before `olderThan`; never another schema's. */
   prune(olderThan: Date): Promise<number>;
}
