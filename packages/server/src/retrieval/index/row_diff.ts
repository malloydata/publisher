// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Writes one package's rows of a retrieval table as a diff against what the
 * table holds, so a rebuild touches only the rows that changed. The caller
 * runs it inside its own transaction (DuckDBConnection.transaction), so a
 * failed write leaves the previous rows.
 *
 * Not for the embedding tables: those are synced by content hash
 * (vectors.ts), independently of these rows, and are never touched here.
 */

import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";

/** A column compared and rewritten when the row changes. */
export interface ValueColumn {
   name: string;
}

/** A row the build wants stored: its key columns, then its value columns' parameters. */
export interface DesiredRow {
   /** Natural key parts, in `keyColumns` order. */
   key: string[];
   /** Values of the value columns, in order (before `stamp` columns). */
   params: unknown[];
}

export interface RowDiffSpec {
   table: string;
   keyColumns: readonly string[];
   valueColumns: readonly ValueColumn[];
   /**
    * Columns set whenever a row is inserted or rewritten but never compared
    * (`updated_at`); `stampParams` carries their values for every written row.
    */
   stampColumns?: readonly string[];
   stampParams?: unknown[];
}

export interface RowDiffResult {
   inserted: number;
   updated: number;
   deleted: number;
   unchanged: number;
}

/** Rows per staging statement: one JSON parameter each. */
const STAGE_BATCH = 5000;

let stagingSequence = 0;

/**
 * Make the rows of (`environmentName`, `packageName`) in `spec.table` equal
 * `desired`: insert the new keys, rewrite the keys whose value columns
 * differ, delete the keys that are gone, and leave every other row alone
 * (an unchanged row keeps its `stamp` columns). `desired` must hold each key
 * once.
 *
 * The comparison runs in the database, not here: the desired rows go into a
 * temporary staging table, as JSON (one parameter per batch, parsed by
 * DuckDB), and one set-based DELETE and one INSERT make the table match. The
 * stored rows are never read back into JavaScript, and no statement is
 * issued per row: a table such as `dimension_values` has no key or index, so
 * per-row statements would each scan it, and reading a large package's rows
 * back to compare them cost the main thread more than the writes it saved.
 * Columns compare by type with `IS NOT DISTINCT FROM`.
 */
export async function writeRowDiff(
   tx: TransactionQueries,
   spec: RowDiffSpec,
   environmentName: string,
   packageName: string,
   desired: readonly DesiredRow[],
): Promise<RowDiffResult> {
   const stamp = spec.stampColumns ?? [];
   const stampParams = spec.stampParams ?? [];
   const own = [...spec.keyColumns, ...spec.valueColumns.map((c) => c.name)];
   const rowColumns = [...own, ...stamp];
   const columns = ["environment_name", "package_name", ...rowColumns];
   const types = await columnTypes(tx, spec.table, rowColumns);
   const staging = `row_diff_staging_${++stagingSequence}`;
   const scope = "environment_name = ? AND package_name = ?";
   const scopeParams = [environmentName, packageName];

   // Created in the caller's transaction: a rollback drops it with the rest.
   await tx.run(
      `CREATE TEMP TABLE ${staging} AS SELECT ${columns.join(", ")} FROM ${spec.table} LIMIT 0`,
   );
   const listType = JSON.stringify([["VARCHAR"]]);
   const casts = types
      .map((type, i) => `CAST(r[${i + 1}] AS ${type})`)
      .join(", ");
   for (let i = 0; i < desired.length; i += STAGE_BATCH) {
      const batch = desired.slice(i, i + STAGE_BATCH);
      await tx.run(
         `INSERT INTO ${staging} (${columns.join(", ")}) SELECT ?, ?, ${casts} FROM (SELECT unnest(from_json(?::JSON, '${listType}')) AS r)`,
         [
            environmentName,
            packageName,
            JSON.stringify(
               batch.map((row) =>
                  [...row.key, ...row.params, ...stampParams].map(wellFormed),
               ),
            ),
         ],
      );
   }

   const same = (other: string) =>
      own.length === 0
         ? "TRUE"
         : own
              .map((c) => `s.${c} IS NOT DISTINCT FROM ${other}.${c}`)
              .join(" AND ");
   const keySame = (other: string) =>
      spec.keyColumns
         .map((c) => `s.${c} IS NOT DISTINCT FROM ${other}.${c}`)
         .join(" AND ");
   const counts = await tx.get<{
      n_stored: number | bigint;
      n_desired: number | bigint;
      n_key_matched: number | bigint;
      n_unchanged: number | bigint;
   }>(
      `SELECT
         (SELECT count(*) FROM ${spec.table} t WHERE t.${scope.replace(" AND ", " AND t.")}) AS n_stored,
         (SELECT count(*) FROM ${staging}) AS n_desired,
         (SELECT count(*) FROM ${staging} s WHERE EXISTS (SELECT 1 FROM ${spec.table} t WHERE t.${scope.replace(" AND ", " AND t.")} AND ${keySame("t")})) AS n_key_matched,
         (SELECT count(*) FROM ${staging} s WHERE EXISTS (SELECT 1 FROM ${spec.table} t WHERE t.${scope.replace(" AND ", " AND t.")} AND ${same("t")})) AS n_unchanged`,
      [...scopeParams, ...scopeParams, ...scopeParams],
   );
   const stored = Number(counts?.n_stored ?? 0);
   const wanted = Number(counts?.n_desired ?? 0);
   const keyMatched = Number(counts?.n_key_matched ?? 0);
   const unchanged = Number(counts?.n_unchanged ?? 0);

   // Gone and changed rows: every stored row with no identical desired row.
   if (stored > unchanged) {
      await tx.run(
         `DELETE FROM ${spec.table} WHERE ${scope} AND NOT EXISTS (SELECT 1 FROM ${staging} s WHERE ${same(spec.table)})`,
         scopeParams,
      );
   }
   // New and changed rows: every desired row the table no longer holds.
   if (wanted > unchanged) {
      await tx.run(
         `INSERT INTO ${spec.table} (${columns.join(", ")}) SELECT ${columns.map((c) => `s.${c}`).join(", ")} FROM ${staging} s WHERE NOT EXISTS (SELECT 1 FROM ${spec.table} t WHERE t.${scope.replace(" AND ", " AND t.")} AND ${same("t")})`,
         scopeParams,
      );
   }
   await tx.run(`DROP TABLE ${staging}`);

   return {
      inserted: wanted - keyMatched,
      updated: keyMatched - unchanged,
      deleted: stored - keyMatched,
      unchanged,
   };
}

/**
 * A string as DuckDB can parse it from JSON: a lone UTF-16 surrogate (text cut
 * through a surrogate pair) becomes U+FFFD, which is what storing it would
 * keep anyway, rather than failing the whole batch. Anything else unchanged.
 */
function wellFormed(value: unknown): unknown {
   return typeof value === "string" ? value.toWellFormed() : value;
}

/** The declared SQL type of each of `columns` in `table`, in order. */
async function columnTypes(
   tx: TransactionQueries,
   table: string,
   columns: readonly string[],
): Promise<string[]> {
   const rows = await tx.all<{ column_name: string; data_type: string }>(
      "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'main' AND table_name = ?",
      [table],
   );
   const byName = new Map(rows.map((r) => [r.column_name, r.data_type]));
   return columns.map((c) => {
      const type = byName.get(c);
      if (type === undefined) {
         throw new Error(`writeRowDiff: ${table} has no column ${c}`);
      }
      return type;
   });
}
