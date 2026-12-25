// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogQueries } from "../catalog_driver";
import {
   REVISIONED_TABLES,
   RevisionConflictError,
   type RevisionedWrite,
   revisionOf,
} from "../revision";

export type Row = Record<string, unknown>;

/** A row id: creation millis plus up to nine random base-36 characters. */
export function newId(): string {
   return `${Date.now()}-${Math.random().toString(36).slice(2, 11)}`;
}

/** The row's revision; NULL (a row the release before inserted) reads as 1. */
export function rowRevision(row: Row): { revision: number } {
   return { revision: revisionOf(row) };
}

export function rowTimestamps(row: Row): { createdAt: Date; updatedAt: Date } {
   return {
      createdAt: new Date(row.created_at as string),
      updatedAt: new Date(row.updated_at as string),
   };
}

/**
 * `UPDATE table SET … WHERE id = ?` for every column whose value is defined
 * (null is written; undefined means "leave alone"), plus any raw `col = expr`
 * assignments, always stamping `updated_at`.
 */
export async function updateRow(
   db: CatalogQueries,
   table: string,
   id: string,
   values: Record<string, unknown>,
   rawAssignments: string[] = [],
   { expectedRevision }: RevisionedWrite = {},
): Promise<void> {
   const revisioned = REVISIONED_TABLES.has(table);
   const conditional = revisioned && expectedRevision !== undefined;
   const { sql, params } = updateRowSql(
      table,
      id,
      values,
      revisioned
         ? [...rawAssignments, "revision = coalesce(revision, 1) + 1"]
         : rawAssignments,
      conditional
         ? {
              condition: "coalesce(revision, 1) = ?",
              params: [expectedRevision],
           }
         : undefined,
   );
   if (!conditional) {
      await db.run(sql, params);
      return;
   }
   const written = await db.all<{ id: string }>(`${sql} RETURNING id`, params);
   if (written.length === 0) {
      throw new RevisionConflictError(table, id, expectedRevision);
   }
}

/**
 * {@link updateRow}'s statement, its WHERE narrowed by `where` (a condition
 * on the row with its parameters) when given.
 */
export function updateRowSql(
   table: string,
   id: string,
   values: Record<string, unknown>,
   rawAssignments: string[] = [],
   where?: { condition: string; params: unknown[] },
): { sql: string; params: unknown[] } {
   const assigned = Object.entries(values).filter(([, v]) => v !== undefined);
   const setClauses = [
      ...assigned.map(([column]) => `${column} = ?`),
      ...rawAssignments,
      "updated_at = ?",
   ];
   return {
      sql:
         `UPDATE ${table} SET ${setClauses.join(", ")} WHERE id = ?` +
         (where ? ` AND ${where.condition}` : ""),
      params: [
         ...assigned.map(([, v]) => v),
         new Date().toISOString(),
         id,
         ...(where?.params ?? []),
      ],
   };
}

/** A JSON column's value: text from DuckDB, possibly parsed already from Postgres. */
export function storedJson(value: unknown): Record<string, unknown> {
   return (typeof value === "string" ? JSON.parse(value) : value) as Record<
      string,
      unknown
   >;
}
