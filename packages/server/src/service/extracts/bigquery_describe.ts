// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as BigQuery types them, from a dry run
 * (which reads no rows and bills no bytes): the result schema's type names,
 * modes and nested fields, which tell `NUMERIC` from `BIGNUMERIC` from
 * `FLOAT64` where Malloy's own types do not, and each string's collation.
 *
 * Each string field's collation is read from the result schema itself,
 * field by field: the engine resolves it there through views, authorized
 * views included, through `COLLATE` and through propagation
 * (`serve/collation/bigquery.ts`, `DryRunResult`), so a collation the
 * schema names is the verdict whatever else holds. The list of referenced
 * tables is not: it names a view's base tables rather than the view and
 * leaves an authorized view out, so it can be partial. A string the schema
 * names no collation for is therefore byte-wise only when the dry run is
 * proved to report collation on this connection (the canary
 * materialization's reads use) and every table it lists is a base table
 * holding no collated column, each read with `tables.get` (a metadata call,
 * no query job). Short of that, a plain projection of a table column is read
 * from that table's own schema; anything else is unknown, with the reason.
 *
 * Every call to BigQuery is bounded by the describe's timeout.
 */

import type { Connection } from "@malloydata/malloy";
import type {
   BigQueryTableField,
   BigQueryTableResource,
} from "../bigquery_table_get";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import {
   bqPathSegments,
   canaryPassed,
   catalogIO,
   DRY_RUN_CANARY_SQL,
   dryRunResult,
} from "../materialization";
import { bigqueryNamesNoCollation } from "../materialization/domain/collation";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";
import type { OriginColumn, OriginType, TextComparison } from "./extract_types";

/** A field of a BigQuery result or table schema, as the API spells it. */
type SchemaField = BigQueryTableField;

/** BigQuery's legacy type names, as the standard ones. */
const STANDARD: Readonly<Record<string, string>> = {
   INTEGER: "INT64",
   FLOAT: "FLOAT64",
   BOOLEAN: "BOOL",
   RECORD: "STRUCT",
};

/** The scalar types an extract holds exactly, as DuckDB types them. */
const EXACT: Readonly<Record<string, string>> = {
   INT64: "BIGINT",
   FLOAT64: "DOUBLE",
   BOOL: "BOOLEAN",
   STRING: "VARCHAR",
   DATE: "DATE",
   TIMESTAMP: "TIMESTAMP",
   // A civil date and time, no zone, to the microsecond: DuckDB's TIMESTAMP.
   DATETIME: "TIMESTAMP",
};

/** The cast each unmapped type takes, and what it changes. */
const CASTS: Readonly<Record<string, { cast: string; note: string }>> = {
   BIGNUMERIC: {
      cast: '::"NUMERIC"',
      note: "rounds to 9 decimal places at the origin",
   },
};

/** A type's standard name. */
function standardType(field: SchemaField): string {
   const raw = (field.type ?? "").toUpperCase();
   return STANDARD[raw] ?? raw;
}

/** A field's type as BigQuery writes it: `INT64`, `STRUCT<a INT64>`, `ARRAY<STRING>`. */
function originName(field: SchemaField): string {
   const type = standardType(field);
   const inner =
      type === "STRUCT"
         ? `STRUCT<${(field.fields ?? []).map((f) => `${f.name ?? ""} ${originName(f)}`).join(", ")}>`
         : type;
   return field.mode?.toUpperCase() === "REPEATED" ? `ARRAY<${inner}>` : inner;
}

/** How a string leaf compares, given the collation the schema names for it. */
type Strings = (path: readonly string[], collation: unknown) => TextComparison;

/** `field` as an {@link OriginType}, each string leaf judged by `strings`. */
function originType(
   field: SchemaField,
   path: readonly string[],
   strings: Strings,
): OriginType {
   const origin = originName(field);
   const repeated = field.mode?.toUpperCase() === "REPEATED";
   const element = elementType(
      field,
      repeated ? [...path, "[]"] : path,
      strings,
   );
   return repeated ? { kind: "list", origin, element } : element;
}

function elementType(
   field: SchemaField,
   path: readonly string[],
   strings: Strings,
): OriginType {
   const type = standardType(field);
   const origin =
      type === "STRUCT" ? originName({ ...field, mode: undefined }) : type;
   if (type === "STRUCT") {
      return {
         kind: "struct",
         origin,
         fields: (field.fields ?? []).map((f) => ({
            name: f.name ?? "",
            type: originType(f, [...path, f.name ?? ""], strings),
         })),
      };
   }
   if (type === "NUMERIC") {
      const p = Number(field.precision);
      const s = field.scale === undefined ? 0 : Number(field.scale);
      const duckdb =
         field.precision !== undefined && p <= 38 && s >= 0 && s <= p
            ? `DECIMAL(${p},${s})`
            : "DECIMAL(38,9)";
      return { kind: "scalar", origin, duckdb };
   }
   const exact = EXACT[type];
   if (exact !== undefined) {
      return {
         kind: "scalar",
         origin,
         duckdb: exact,
         ...(type === "STRING" ? { text: strings(path, field.collation) } : {}),
      };
   }
   const cast = CASTS[type];
   return {
      kind: "unmapped",
      origin,
      fix: {
         cast: cast?.cast ?? '::"STRING"',
         changesValues: true,
         note:
            cast?.note ??
            "the extract holds the cast's values, not the original type",
      },
   };
}

/** Whether any field of `fields`, at any depth, names a collation. */
function anyCollated(fields: readonly SchemaField[] | undefined): boolean {
   return (fields ?? []).some(
      (f) => !bigqueryNamesNoCollation(f.collation) || anyCollated(f.fields),
   );
}

/** Table types whose schema states their columns' collations. */
const BASE_TABLES = new Set(["TABLE", "SNAPSHOT"]);

/** Why the dry run's binary strings are not proved byte-wise, in words. */
const GAP_WORDS: Readonly<Record<string, string>> = {
   canary: "this connection's dry runs are not proved to report collation",
   no_statistics: "the dry run returned no query statistics",
   not_select: "the dry run is not of a SELECT",
   no_referenced_tables: "the dry run lists no table the query reads",
   too_many_tables:
      "the query reads 50 or more tables, which the dry run may not list",
   routines:
      "the query calls a routine, which may read a table the dry run does not list",
   table_without_name: "the dry run lists a table with no name",
   referenced_table_unread: "a table the query reads could not be read",
   referenced_table_unsupported:
      "a table the query reads is not a base table (a view, an external table)",
   referenced_table_collated: "a table the query reads holds a collated column",
};

/** A string leaf's comparison from the collation a schema names for it. */
function named(collation: unknown): TextComparison | undefined {
   if (bigqueryNamesNoCollation(collation)) return undefined;
   return {
      kind: "equality",
      reason: `compares under the collation ${String(collation).trim()}`,
   };
}

/** The field of `fields` at `path` (`[]` steps into a repeated field's element). */
function fieldAt(
   fields: readonly SchemaField[] | undefined,
   path: readonly string[],
): SchemaField | undefined {
   let found: SchemaField | undefined;
   let level = fields;
   for (const segment of path) {
      if (segment === "[]") continue;
      found = (level ?? []).find(
         (f) => (f.name ?? "").toLowerCase() === segment.toLowerCase(),
      );
      if (!found) return undefined;
      level = found.fields;
   }
   return found;
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a BigQuery origin)
 * as a dry run on `connection` types it. `shapes` are the query's IR, by
 * output name. Throws when the dry run fails or returns no schema, and a
 * {@link DescribeTimeoutError} when any call outlasts `deadline`.
 */
export async function describeBigQueryColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   const io = catalogIO(connection);
   if (io.dryRun === undefined || io.tableGet === undefined) {
      throw new Error("the connection runs no dry run");
   }
   if (io.hasSetupSQL?.()) {
      throw new Error(
         "the connection prepends setup SQL, which makes a dry run describe a script rather than the query",
      );
   }
   const ioDryRun = io.dryRun.bind(io);
   const ioTableGet = io.tableGet.bind(io);
   const dryRun = (q: string) => deadline.bound("the dry run", ioDryRun(q));
   const tableGet = (parts: readonly string[]) =>
      deadline.bound(`tables.get of ${parts.join(".")}`, ioTableGet(parts));
   /** A failed read is the caller's to judge; running out of time is not. */
   const unlessTimeout =
      <T>(fallback: T) =>
      (err: unknown): T => {
         if (err instanceof DescribeTimeoutError) throw err;
         return fallback;
      };
   // A dry run reads no row and runs nothing; it is also BigQuery's own
   // parse, so anything it reads as other than one SELECT (a script, a DML
   // or DDL statement) is refused before any further step.
   const statistics = await dryRun(sql);
   if (statistics?.statementType !== "SELECT") {
      throw new Error(
         `the extract query is not one SELECT: BigQuery reads it as ${String(statistics?.statementType ?? "nothing it can describe")}`,
      );
   }
   const fields = (statistics?.schema as { fields?: unknown } | undefined)
      ?.fields;
   if (!Array.isArray(fields)) {
      throw new Error("the dry run returned no result schema");
   }

   const canary = await dryRun(DRY_RUN_CANARY_SQL).then(
      canaryPassed,
      unlessTimeout(false),
   );
   // The tables the dry run (BigQuery's own parse) lists the query reading.
   const referenced = dryRunResult(statistics);
   let gap: string | undefined = canary ? undefined : "canary";
   if (gap === undefined) {
      const result = referenced;
      if (typeof result === "string") {
         gap = result;
      } else {
         for (const t of result.tables) {
            let resource: BigQueryTableResource;
            try {
               resource = await tableGet([t.project, t.dataset, t.table]);
            } catch (err) {
               if (err instanceof DescribeTimeoutError) throw err;
               gap = "referenced_table_unread";
               break;
            }
            if (!BASE_TABLES.has((resource.type ?? "").toUpperCase())) {
               gap = "referenced_table_unsupported";
               break;
            }
            if (
               !bigqueryNamesNoCollation(resource.defaultCollation) ||
               anyCollated(resource.schema?.fields)
            ) {
               gap = "referenced_table_collated";
               break;
            }
         }
      }
   }

   // A projection's table is read only when the dry run lists it: a
   // caller's shape never names a table to read that the query does not. A
   // two-part path names a table of the connection's own project, and only
   // one resolved (no `{{projectId}}` placeholder) can match.
   const ownProject = (connection as unknown as { projectId?: unknown })
      .projectId;
   const project =
      typeof ownProject === "string" &&
      ownProject !== "" &&
      !ownProject.includes("{{")
         ? ownProject
         : undefined;
   const readByQuery = (segments: readonly string[]) =>
      typeof referenced !== "string" &&
      referenced.tables.some((t) =>
         segments.length === 3
            ? segments[0] === t.project &&
              segments[1] === t.dataset &&
              segments[2] === t.table
            : segments.length === 2 &&
              project !== undefined &&
              t.project === project &&
              segments[0] === t.dataset &&
              segments[1] === t.table,
      );
   const tables = new Map<string, Promise<BigQueryTableResource | undefined>>();
   const projectionTable = (tablePath: string) => {
      if (!readByQuery(bqPathSegments(tablePath))) {
         return Promise.resolve(undefined);
      }
      let t = tables.get(tablePath);
      if (!t) {
         t = tableGet(bqPathSegments(tablePath)).catch(
            unlessTimeout<BigQueryTableResource | undefined>(undefined),
         );
         tables.set(tablePath, t);
      }
      return t;
   };

   const out: OriginColumn[] = [];
   for (const raw of fields as SchemaField[]) {
      const name = raw.name ?? "";
      const shape = shapes.get(name);
      const projection =
         shape?.projection?.kind === "table" ? shape.projection : undefined;
      const table = projection
         ? await projectionTable(projection.tablePath)
         : undefined;
      const strings: Strings = (path, collation) => {
         const fromSchema = named(collation);
         if (fromSchema) return fromSchema;
         if (gap === undefined) return { kind: "bytewise" };
         if (
            table &&
            projection &&
            BASE_TABLES.has((table.type ?? "").toUpperCase())
         ) {
            const column = fieldAt(table.schema?.fields, [
               projection.column,
               ...path.slice(1),
            ]);
            if (column) {
               return (
                  named(column.collation) ??
                  (bigqueryNamesNoCollation(table.defaultCollation)
                     ? { kind: "bytewise" }
                     : {
                          kind: "unknown",
                          reason: "its table names a default collation",
                       })
               );
            }
         }
         return { kind: "unknown", reason: GAP_WORDS[gap] ?? gap };
      };
      out.push({
         name,
         type: originType(raw, [name], strings),
         ...(shape?.code !== undefined ? { code: shape.code } : {}),
      });
   }
   return out;
}
