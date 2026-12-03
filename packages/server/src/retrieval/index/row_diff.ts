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

/** A column that is part of the row's natural key. */
export interface KeyColumn {
   name: string;
}

/** A column compared and rewritten when the row changes. */
export interface ValueColumn {
   name: string;
   /**
    * SQL that reads the stored column as text, comparable with the text the
    * new row carries in `values` (default: `CAST(name AS VARCHAR)`).
    */
   readSql?: string;
}

/** A row the build wants stored: key and value columns as text, plus the SQL parameters. */
export interface DesiredRow {
   /** Natural key parts, in `keyColumns` order. */
   key: string[];
   /** Compared text of each `valueColumns` entry, in order. */
   compare: string[];
   /** Parameters of the INSERT for the value columns, in order (before `stamp` columns). */
   params: unknown[];
}

export interface RowDiffSpec {
   table: string;
   keyColumns: readonly string[];
   valueColumns: readonly ValueColumn[];
   /**
    * Columns set whenever a row is inserted or updated but never compared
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

const NUL = "\u0000";
const INSERT_BATCH = 200;
const DELETE_BATCH = 200;

function placeholders(n: number): string {
   return `(${Array.from({ length: n }, () => "?").join(", ")})`;
}

/**
 * Make the rows of (`environmentName`, `packageName`) in `spec.table` equal
 * `desired`: insert the new keys, update the keys whose compared columns
 * differ, delete the keys that are gone, and leave every other row alone.
 * `desired` must hold each key once.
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
   const selectList = [
      ...spec.keyColumns.map((c) => `CAST(${c} AS VARCHAR) AS ${c}`),
      ...spec.valueColumns.map(
         (c, i) => `${c.readSql ?? `CAST(${c.name} AS VARCHAR)`} AS v${i}`,
      ),
   ].join(", ");
   const stored = await tx.all<Record<string, unknown>>(
      `SELECT ${selectList} FROM ${spec.table} WHERE environment_name = ? AND package_name = ?`,
      [environmentName, packageName],
   );
   const storedByKey = new Map<string, string[]>();
   const storedKeyParts = new Map<string, string[]>();
   for (const row of stored) {
      const parts = spec.keyColumns.map((c) => String(row[c]));
      const key = parts.join(NUL);
      storedKeyParts.set(key, parts);
      storedByKey.set(
         key,
         spec.valueColumns.map((_, i) => String(row[`v${i}`])),
      );
   }

   const inserts: DesiredRow[] = [];
   const updates: DesiredRow[] = [];
   const keep = new Set<string>();
   for (const row of desired) {
      const key = row.key.join(NUL);
      keep.add(key);
      const old = storedByKey.get(key);
      if (old === undefined) inserts.push(row);
      else if (old.some((v, i) => v !== row.compare[i])) updates.push(row);
   }
   const deletes = [...storedKeyParts.entries()]
      .filter(([k]) => !keep.has(k))
      .map(([, parts]) => parts);

   for (let i = 0; i < deletes.length; i += DELETE_BATCH) {
      const batch = deletes.slice(i, i + DELETE_BATCH);
      const tuple = placeholders(spec.keyColumns.length);
      await tx.run(
         `DELETE FROM ${spec.table} WHERE environment_name = ? AND package_name = ? AND (${spec.keyColumns.join(", ")}) IN (${batch.map(() => tuple).join(", ")})`,
         [environmentName, packageName, ...batch.flat()],
      );
   }

   const setList = [...spec.valueColumns.map((c) => c.name), ...stamp]
      .map((c) => `${c} = ?`)
      .join(", ");
   for (const row of updates) {
      await tx.run(
         `UPDATE ${spec.table} SET ${setList} WHERE environment_name = ? AND package_name = ? AND ${spec.keyColumns.map((c) => `${c} = ?`).join(" AND ")}`,
         [
            ...row.params,
            ...stampParams,
            environmentName,
            packageName,
            ...row.key,
         ],
      );
   }

   const columns = [
      "environment_name",
      "package_name",
      ...spec.keyColumns,
      ...spec.valueColumns.map((c) => c.name),
      ...stamp,
   ];
   const rowPlaceholder = placeholders(columns.length);
   for (let i = 0; i < inserts.length; i += INSERT_BATCH) {
      const batch = inserts.slice(i, i + INSERT_BATCH);
      await tx.run(
         `INSERT INTO ${spec.table} (${columns.join(", ")}) VALUES ${batch.map(() => rowPlaceholder).join(", ")}`,
         batch.flatMap((r) => [
            environmentName,
            packageName,
            ...r.key,
            ...r.params,
            ...stampParams,
         ]),
      );
   }

   return {
      inserted: inserts.length,
      updated: updates.length,
      deleted: deletes.length,
      unchanged: desired.length - inserts.length - updates.length,
   };
}
