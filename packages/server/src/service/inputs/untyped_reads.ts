// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The table columns whose type no database gives. The address of what is built
 * from one could not tell when its type changes, so neither a stored table nor
 * an extract is built over it. Pure.
 */

import { columnNamed } from "../materialization/domain/column_diff";
import { isFailedRead } from "../materialization/domain/types";
import type { UpstreamSchemaReading } from "../materialization/domain/upstream_schemas";
import { isPseudoColumn } from "./contract";

/** Every object under `value` (cycle-safe), for a `.sql()` read's struct. */
export function* objectsOf(
   value: unknown,
   seen = new Set<object>(),
): Generator<Record<string, unknown>> {
   if (!value || typeof value !== "object" || seen.has(value)) return;
   seen.add(value);
   if (Array.isArray(value)) {
      for (const v of value) yield* objectsOf(v, seen);
      return;
   }
   const obj = value as Record<string, unknown>;
   yield obj;
   for (const v of Object.values(obj)) yield* objectsOf(v, seen);
}

/** The types of a table's own columns, as Malloy names them. */
const COLUMN_TYPES: ReadonlySet<unknown> = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
   "json",
   "sql native",
   "array",
   "record",
]);

/**
 * The columns of the table `read` names, from every struct of it that the
 * model holds, since a source may leave some out (`except:`).
 */
export function tableColumnsOf(
   contents: unknown,
   read: { connectionName: string; handle: string },
): string[] {
   const names = new Set<string>();
   for (const obj of objectsOf(contents)) {
      if (
         obj.type !== "table" ||
         obj.tablePath !== read.handle ||
         obj.connection !== read.connectionName ||
         !Array.isArray(obj.fields)
      ) {
         continue;
      }
      for (const f of obj.fields as Record<string, unknown>[]) {
         if (
            typeof f?.name === "string" &&
            f.e === undefined &&
            COLUMN_TYPES.has(f.type)
         ) {
            names.add(f.name);
         }
      }
   }
   return [...names].sort();
}

/** What of a table has no type: all that is read, or `column`, which its catalog leaves out. */
export interface UntypedRead {
   column?: string;
}

/**
 * What of `columns`, which a build reads of one table, has no type in the
 * table's `reading`; undefined when all have one, when it reads none, and when
 * the table's read failed or was never made, which says nothing of the table.
 */
export function untypedRead(
   columns: readonly string[] | "all",
   reading: UpstreamSchemaReading | undefined,
   /** The columns of a table read whole, as the compile has them. */
   tableColumns: readonly string[] = [],
): UntypedRead | undefined {
   if (!reading || columns.length === 0) return undefined;
   if ("unread" in reading)
      return isFailedRead(reading.unread) ? undefined : {};
   const column = (columns === "all" ? tableColumns : columns).find(
      (name) =>
         !isPseudoColumn(reading.dialect, name) &&
         !columnNamed(reading.columns, name),
   );
   return column === undefined ? undefined : { column };
}

/** What an author does about a table that no database gives the types of, after its verb. */
export const BY_FULL_NAME =
   "by its full name, with its schema, through a connection to the database itself, or read a table that the database lists";

/** What an author does about a column that the catalog leaves out. */
export const SHOW_COLUMN =
   "Let the login see the column in the catalog, or read a table that the database lists";
