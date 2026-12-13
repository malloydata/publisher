// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * BigQuery's per-table metadata call, `tables.get`, through the SDK client a
 * Malloy BigQuery connection holds. It needs only `bigquery.tables.get` on
 * the table, so an account scoped to a dataset with data access only, which
 * BigQuery refuses that dataset's `INFORMATION_SCHEMA`, may still read it.
 * Its answer carries each field's type and `collation`, the table's
 * `defaultCollation` and `type`, and its `numRows`, `numBytes` and
 * `lastModifiedTime`; `materialization/domain/collation.ts`
 * (`bigqueryTableGetColumns`) reads it as a catalog read does.
 *
 * One reader for every caller: the connection resource's column metadata
 * and stats fall back to it today, and a build's catalog reads
 * (`serve/collation/catalog_io.ts`, `CatalogIO.tableGet`) can adopt it.
 * The client is read duck-typed here and in `catalog_io.ts` only.
 */

import type { RelationKind } from "./dialects/types";

/** One field of a `tables.get` schema, as the REST resource spells it. */
export interface BigQueryTableField {
   name?: string;
   type?: string;
   mode?: string;
   collation?: string;
   maxLength?: string;
   precision?: string;
   scale?: string;
   rangeElementType?: { type?: string };
   fields?: BigQueryTableField[];
}

/** The part of a `tables.get` answer the metadata reads use. */
export interface BigQueryTableResource {
   type?: string;
   defaultCollation?: string;
   numRows?: string | number;
   numBytes?: string | number;
   lastModifiedTime?: string | number;
   schema?: { fields?: BigQueryTableField[] };
}

/** The SDK surface read: `bigQuery.dataset(id, opts).table(id).getMetadata()`. */
interface BigQueryClient {
   dataset(
      id: string,
      options?: { projectId?: string },
   ): {
      table(id: string): { getMetadata(): Promise<[BigQueryTableResource]> };
   };
}

/** The project a two-part name resolves in: the connection's own, once resolved. */
function connectionProject(connection: object): string | undefined {
   const c = connection as unknown as { projectId?: unknown };
   // The client's `{{projectId}}` placeholder stands for a project not
   // resolved yet: the client's default then applies.
   return typeof c.projectId === "string" &&
      c.projectId !== "" &&
      !c.projectId.includes("{{")
      ? c.projectId
      : undefined;
}

/**
 * `tables.get` of the table `parts` names (`dataset.table` or
 * `project.dataset.table`) on `connection`. Throws when the connection holds
 * no BigQuery client, the name has no dataset, or the call fails.
 */
export async function bigqueryTableGet(
   connection: object,
   parts: readonly string[],
): Promise<BigQueryTableResource> {
   const client = (connection as unknown as { bigQuery?: BigQueryClient })
      .bigQuery;
   if (!client || typeof client.dataset !== "function") {
      throw new Error("no BigQuery client");
   }
   if (parts.length < 2 || parts.length > 3) {
      throw new Error("not a dataset-qualified table");
   }
   const project =
      parts.length === 3 ? parts[0] : connectionProject(connection);
   const [metadata] = await client
      .dataset(parts[parts.length - 2], project ? { projectId: project } : {})
      .table(parts[parts.length - 1])
      .getMetadata();
   return metadata;
}

/**
 * The relation a `tables.get` `type` names: `table` for a base table, a
 * snapshot or a clone, the types whose columns carry their own collation
 * and whose row counts are their own; `foreign_table` for an external
 * table; `relation` for a type this list does not name; undefined when the
 * answer has no `type`. The one mapping of `tables.get`'s `type`: a table
 * read with `include=collations` and the stats route both name a relation
 * by it. `__TABLES__` and `INFORMATION_SCHEMA.TABLES` are other catalogs,
 * with maps of their own.
 */
export function bigqueryRelationKind(
   type: string | undefined,
): RelationKind | undefined {
   switch (type) {
      case "TABLE":
      case "SNAPSHOT":
      case "CLONE":
         return "table";
      case "VIEW":
         return "view";
      case "MATERIALIZED_VIEW":
         return "materialized_view";
      case "EXTERNAL":
         return "foreign_table";
      case undefined:
         return undefined;
      default:
         return "relation";
   }
}
