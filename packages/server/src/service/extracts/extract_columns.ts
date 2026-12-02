// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns an extract's table will hold, predicted before its first
 * build, so its readers compile and the package loads with no table yet.
 *
 * This is a seam. The predictor here reads Malloy's own result types, which
 * cannot tell `NUMERIC` from `FLOAT64` and drop a Postgres typmod, so a
 * `numeric(12,2)` column is predicted `DOUBLE` where its build writes
 * `DECIMAL(12,2)`: harmless to a reader's compile, and replaced by the built
 * table's own columns once it exists. The origin describe and the exact type
 * map replace it behind {@link ExtractColumnPredictor}, with no change to the
 * binding.
 *
 * A column it cannot map refuses the extract: the readers compile against a
 * stand-in column (`VARCHAR`), and every query that reads the extract fails
 * `EXTRACT_REFUSED` with the reason, while the rest of the file serves.
 */

import type { FieldDef } from "@malloydata/malloy";
import type { ExtractDeclaration } from "./extract_scan";

/** One column of an extract's table, as DuckDB declares it. */
export interface ExtractColumn {
   name: string;
   duckdbType: string;
}

/** The extract query compiled at its origin: what a predictor reads. */
export interface CompiledExtractQuery {
   /** The SQL the origin runs. */
   sql: string;
   /** The origin connection's name. */
   connectionName: string;
   /** The query's output fields, as Malloy types them. */
   fields: readonly FieldDef[];
}

/** A prediction, or a refusal with the stand-in columns readers compile against. */
export type ExtractColumnPrediction =
   | { columns: ExtractColumn[] }
   | {
        refused: { code: string; message: string };
        standIn: ExtractColumn[];
     };

/** Predicts an extract's table before its first build. */
export interface ExtractColumnPredictor {
   predict(
      query: CompiledExtractQuery,
      declaration: ExtractDeclaration,
   ): Promise<ExtractColumnPrediction>;
}

/** A Malloy type's DuckDB column type, or undefined when none holds it. */
function duckdbTypeOf(field: FieldDef): string | undefined {
   switch (field.type) {
      case "number": {
         const numberType = (field as { numberType?: string }).numberType;
         return numberType === "integer" || numberType === "bigint"
            ? "BIGINT"
            : "DOUBLE";
      }
      case "string":
         return "VARCHAR";
      case "boolean":
         return "BOOLEAN";
      case "date":
         return "DATE";
      case "timestamp":
         return "TIMESTAMP";
      case "timestamptz":
         return "TIMESTAMPTZ";
      case "json":
         return "JSON";
      default:
         return undefined;
   }
}

/** The predictor that reads Malloy's result types. */
export const malloyTypePredictor: ExtractColumnPredictor = {
   async predict(query, declaration) {
      const columns: ExtractColumn[] = [];
      const unmapped: string[] = [];
      for (const field of query.fields) {
         const duckdbType = duckdbTypeOf(field);
         if (duckdbType === undefined)
            unmapped.push(`${field.name} (${field.type})`);
         columns.push({
            name: field.name,
            duckdbType: duckdbType ?? "VARCHAR",
         });
      }
      if (unmapped.length === 0) return { columns };
      return {
         refused: {
            code: "extract-type-unmapped",
            message: `${declaration.queryName} selects ${unmapped.join(", ")}, which no DuckDB column holds exactly: cast it in the extract query to a type that does`,
         },
         standIn: columns,
      };
   },
};
