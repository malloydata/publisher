// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The shape of a publisher.db (its tables, columns and the constraints on
// them) as DuckDB's catalog reports it, and the comparison of two shapes.
// Used by the boot-time check that the migrated store matches what this
// build's migrations declare, and by --initialize-storage to find a kept
// retrieval cache table whose shape differs.

import { DuckDBConnection } from "./DuckDBConnection";

/** What a shape is read through: a connection, or a transaction on one. */
interface ShapeReader {
   all<T>(query: string, params?: unknown[]): Promise<T[]>;
}

export interface ColumnShape {
   table_name: string;
   column_name: string;
   data_type: string;
   is_nullable: boolean;
   /** SQL expression, as the catalog renders it (e.g. `CAST('t' AS BOOLEAN)`). */
   column_default: string | null;
}

export interface ConstraintRow {
   table_name: string;
   constraint_type: string;
   constraint_column_names: string[];
}

// `database_name = current_database()` is load-bearing: the schema filter alone
// also matches DuckDB's `system.main` and `temp.main` catalogs, and since keys
// are `table.column`, a same-named table in another attached database would
// collide last-wins.
const COLUMN_SHAPE_QUERY = `
   SELECT table_name, column_name, data_type, is_nullable, column_default
   FROM duckdb_columns()
   WHERE schema_name = 'main' AND database_name = current_database()
`;

const CONSTRAINT_QUERY = `
   SELECT table_name, constraint_type, constraint_column_names
   FROM duckdb_constraints()
   WHERE schema_name = 'main' AND database_name = current_database()
`;

function columnKey(column: ColumnShape): string {
   return `${column.table_name}.${column.column_name}`;
}

/**
 * The constraint kinds worth comparing between two stores, sorted so the
 * comparison is order-insensitive. NOT NULL is dropped because `is_nullable`
 * already carries it, and reporting both would name one difference twice.
 */
function enforcedKinds(kinds: string[] | undefined): string[] {
   return (kinds ?? []).filter((kind) => kind !== "NOT NULL").sort();
}

/** Every column named by any constraint, mapped to the constraint kinds naming it. */
export function constrainedColumnsOf(
   constraints: ConstraintRow[],
): Map<string, string[]> {
   const byColumn = new Map<string, string[]>();
   for (const constraint of constraints) {
      for (const column of constraint.constraint_column_names ?? []) {
         const key = `${constraint.table_name}.${column}`;
         const kinds = byColumn.get(key) ?? [];
         if (!kinds.includes(constraint.constraint_type)) {
            kinds.push(constraint.constraint_type);
         }
         byColumn.set(key, kinds);
      }
   }
   return byColumn;
}

/**
 * Decide what to do about each difference between the declared shape and the
 * store, without touching either.
 *
 * `adds` are the declared columns the store lacks that carry no constraint
 * (what `ALTER TABLE ... ADD COLUMN` could add); `needsMigration` everything else that
 * differs; `undeclared` what the store holds beyond the declaration. Pure, so
 * tests reach the defaulted and UNIQUE branches with synthetic shapes.
 */
export function planColumnReconcile(
   declared: ColumnShape[],
   onDisk: ColumnShape[],
   constrainedColumns: Map<string, string[]>,
   diskConstrainedColumns: Map<string, string[]>,
): {
   adds: Array<{ description: string }>;
   needsMigration: string[];
   undeclared: string[];
} {
   const declaredTables = new Set(declared.map((c) => c.table_name));
   const declaredColumns = new Set(declared.map(columnKey));
   const diskTables = new Set(onDisk.map((c) => c.table_name));
   const diskColumns = new Map(onDisk.map((c) => [columnKey(c), c]));

   const adds: Array<{ description: string }> = [];
   const needsMigration: string[] = [];

   for (const column of declared) {
      // A table absent from disk was just created by the pass above, at the
      // declared shape; only tables that predate this build can drift.
      if (!diskTables.has(column.table_name)) {
         continue;
      }
      const key = columnKey(column);
      const existing = diskColumns.get(key);

      if (!existing) {
         const kinds = constrainedColumns.get(key);
         if (kinds && kinds.length > 0) {
            needsMigration.push(
               `${key} (declared ${kinds.join(" + ")}; DuckDB cannot add a constrained column)`,
            );
            continue;
         }
         const withDefault = column.column_default
            ? ` DEFAULT ${column.column_default}`
            : "";
         adds.push({ description: `${key} ${column.data_type}${withDefault}` });
         continue;
      }

      // Reported per difference, because which one moved decides what the
      // hand-written migration has to do.
      const differences: string[] = [];
      if (existing.data_type !== column.data_type) {
         differences.push(
            `type on disk ${existing.data_type}, declared ${column.data_type}`,
         );
      }
      if (existing.is_nullable !== column.is_nullable) {
         differences.push(
            `nullability on disk ${existing.is_nullable ? "NULL" : "NOT NULL"}, declared ${column.is_nullable ? "NULL" : "NOT NULL"}`,
         );
      }
      if (
         (existing.column_default ?? null) !== (column.column_default ?? null)
      ) {
         differences.push(
            `default on disk ${existing.column_default ?? "none"}, declared ${column.column_default ?? "none"}`,
         );
      }
      // A constraint change is as invisible to CREATE TABLE IF NOT EXISTS as a
      // new column, and worse: the old store keeps accepting rows a fresh one
      // rejects, silently. NOT NULL is excluded because `is_nullable` covers it.
      const declaredKinds = enforcedKinds(constrainedColumns.get(key));
      const diskKinds = enforcedKinds(diskConstrainedColumns.get(key));
      if (declaredKinds.join(",") !== diskKinds.join(",")) {
         differences.push(
            `constraints on disk ${diskKinds.join(" + ") || "none"}, declared ${declaredKinds.join(" + ") || "none"}`,
         );
      }
      if (differences.length > 0) {
         needsMigration.push(`${key} (${differences.join("; ")})`);
      }
   }

   const undeclared = [
      ...onDisk
         .filter(
            (c) =>
               declaredTables.has(c.table_name) &&
               !declaredColumns.has(columnKey(c)),
         )
         .map(columnKey),
      ...[...diskTables]
         .filter((t) => !declaredTables.has(t))
         .map((t) => `${t} (whole table)`),
   ];

   return { adds, needsMigration, undeclared };
}

/** A store's columns and the constraint kinds on each. */
export interface StoreShape {
   columns: ColumnShape[];
   constrained: Map<string, string[]>;
}

export async function readShape(db: ShapeReader): Promise<StoreShape> {
   return {
      columns: await db.all<ColumnShape>(COLUMN_SHAPE_QUERY),
      constrained: constrainedColumnsOf(
         await db.all<ConstraintRow>(CONSTRAINT_QUERY),
      ),
   };
}

/**
 * The shape `create` gives an empty database: a throwaway in-memory one,
 * closed before this returns.
 */
export async function shapeOfFreshStore(
   create: (db: DuckDBConnection) => Promise<void>,
): Promise<StoreShape> {
   const scratch = new DuckDBConnection(":memory:");
   await scratch.initialize();
   try {
      await create(scratch);
      return await readShape(scratch);
   } finally {
      try {
         await scratch.close();
      } catch {
         // Not worth failing a boot over a scratch database.
      }
   }
}

/**
 * Tables the migrations still create but no code reads or writes: an earlier
 * release's retrieval index (`entity_embeddings`, `entity_keyphrases`) and
 * incremental boundary (`incremental_ledger`), which migration 0033 empties
 * (#2844); and the copy of the catalog and of the indexed values that index
 * builds wrote until 0.29.0 and nothing read back (`catalog_nodes`,
 * `catalog_edges`, `dimension_values`), which migration 0035 empties (#2850).
 * A store that lacks one is not short of anything, so a later release can
 * drop them and still be rolled back to this one. One that holds one is
 * checked like any other table.
 */
export const RETIRED_TABLES: ReadonlySet<string> = new Set([
   "entity_embeddings",
   "entity_keyphrases",
   "incremental_ledger",
   "catalog_nodes",
   "catalog_edges",
   "dimension_values",
]);

/**
 * Columns a migration still declares but no code reads or writes any more:
 * the contract step of an expand/contract drop. The shape check accepts a
 * store that lacks one, so the release that retires a column is a rollback
 * target for the release that drops it. Keyed `table.column`.
 *
 * Retired in 0.29.0 and dropped by 0.32.0 (#2851):
 * - `packages.metadata`: never read, written NULL.
 * - `packages.manifest_path`: never read, always `''`. NOT NULL with no
 *   default, so an INSERT writes `''` while the store has it and leaves it
 *   out once a later release has dropped it (PackageRepository.ts).
 * - `version_contracts.contracts_malloy`: never read; it is regenerated from
 *   `contract`.
 * - `versions.git_commit_sha`: always NULL, retired in 0.29.0 (#2851);
 *   0.32.0 drops it.
 *
 * Retired in 0.31.2 and dropped by 0.32.0 (#2852):
 * - `versions.host_owned`: `versions.owner` says it. Every release from
 *   0.29.0 reads the owner alone. Nullable, so an INSERT never names it.
 */
export const RETIRED_COLUMNS: ReadonlySet<string> = new Set([
   "packages.metadata",
   "packages.manifest_path",
   "version_contracts.contracts_malloy",
   "versions.git_commit_sha",
   "versions.host_owned",
]);

/**
 * Every way `onDisk` falls short of `declared`, one line each: a declared
 * table or column it lacks (a retired table or column excepted, see
 * RETIRED_TABLES and RETIRED_COLUMNS), and a column whose type, nullability,
 * default or constraints differ. Empty when the store holds everything
 * declared at the declared shape. What the store holds beyond that (a table
 * or column a newer release added, a relic no release reads) is not a
 * difference: an older release ignores what it does not know.
 */
export function shapeDifferences(
   declared: StoreShape,
   onDisk: StoreShape,
): string[] {
   const diskTables = new Set(onDisk.columns.map((c) => c.table_name));
   const missingTables = [
      ...new Set(
         declared.columns
            .map((c) => c.table_name)
            .filter(
               (table) => !diskTables.has(table) && !RETIRED_TABLES.has(table),
            ),
      ),
   ].map((table) => `${table} (table missing)`);
   // A retired column the store has already dropped is not missing.
   const diskColumns = new Set(onDisk.columns.map(columnKey));
   const plan = planColumnReconcile(
      declared.columns.filter(
         (c) =>
            !RETIRED_COLUMNS.has(columnKey(c)) || diskColumns.has(columnKey(c)),
      ),
      onDisk.columns,
      declared.constrained,
      onDisk.constrained,
   );
   return [
      ...missingTables,
      ...plan.adds.map((add) => `${add.description} (column missing)`),
      ...plan.needsMigration,
   ];
}

/** `shape` limited to one table's columns and constraints. */
export function tableShape(shape: StoreShape, table: string): StoreShape {
   return {
      columns: shape.columns.filter((c) => c.table_name === table),
      constrained: new Map(
         [...shape.constrained].filter(([key]) => key.startsWith(`${table}.`)),
      ),
   };
}
