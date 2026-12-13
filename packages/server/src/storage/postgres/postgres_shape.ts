// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogQueries } from "../catalog_driver";
import {
   type ColumnShape,
   type ConstraintRow,
   constrainedColumnsOf,
   type StoreShape,
} from "../duckdb/schema_shape";

/**
 * A Postgres catalog's tables, columns and constraints, in the schema the
 * catalog lives in. Postgres spells types and defaults its own way, so this
 * is compared only with another Postgres shape: the declared one is built in a
 * scratch schema on the same server (PostgresCatalogDriver.shapeOfFreshStore).
 */
export async function readPostgresShape(
   q: Pick<CatalogQueries, "all">,
): Promise<StoreShape> {
   const columns = (
      await q.all<{
         table_name: string;
         column_name: string;
         data_type: string;
         is_nullable: string;
         column_default: string | null;
      }>(
         `SELECT table_name, column_name, data_type, is_nullable, column_default
          FROM information_schema.columns
          WHERE table_schema = current_schema()`,
      )
   ).map(
      (row): ColumnShape => ({
         table_name: row.table_name,
         column_name: row.column_name,
         data_type: row.data_type,
         is_nullable: row.is_nullable === "YES",
         column_default: row.column_default,
      }),
   );
   const keyed = await q.all<{
      table_name: string;
      constraint_name: string;
      constraint_type: string;
      column_name: string;
   }>(
      // A key's own columns come from key_column_usage: constraint_column_usage
      // names the columns a foreign key references, not the ones it
      // constrains. A CHECK has no key columns, only the ones its expression
      // uses, which constraint_column_usage gives.
      `SELECT tc.table_name, tc.constraint_name, tc.constraint_type, kcu.column_name
       FROM information_schema.table_constraints tc
       JOIN information_schema.key_column_usage kcu
         ON kcu.constraint_name = tc.constraint_name
        AND kcu.constraint_schema = tc.constraint_schema
        AND kcu.table_name = tc.table_name
       WHERE tc.table_schema = current_schema()
         AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY')
       UNION ALL
       SELECT tc.table_name, tc.constraint_name, tc.constraint_type, ccu.column_name
       FROM information_schema.table_constraints tc
       JOIN information_schema.constraint_column_usage ccu
         ON ccu.constraint_name = tc.constraint_name
        AND ccu.constraint_schema = tc.constraint_schema
       WHERE tc.table_schema = current_schema()
         AND tc.constraint_type = 'CHECK'`,
   );
   const byConstraint = new Map<string, ConstraintRow>();
   for (const row of keyed) {
      const key = `${row.table_name}\u0000${row.constraint_name}`;
      const constraint = byConstraint.get(key) ?? {
         table_name: row.table_name,
         constraint_type: row.constraint_type,
         constraint_column_names: [],
      };
      constraint.constraint_column_names.push(row.column_name);
      byConstraint.set(key, constraint);
   }
   return {
      columns,
      constrained: constrainedColumnsOf([...byConstraint.values()]),
   };
}
