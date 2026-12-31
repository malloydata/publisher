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
 * `SOURCE_REFUSED` (its own `extract-*` finding) with the reason, while the rest of the file serves.
 */

import type { FieldDef } from "@malloydata/malloy";
import type { PreparedQueryView } from "../model/ir/prepared_query";
import type { ExtractDeclaration } from "./extract_scan";
import { quoteIdentifier } from "../core/quoting";
import {
   changed,
   storedText,
   type UntypedAs,
   untypedAs,
} from "../materialization/domain/ducklake_type";

/** One column of an extract's table, as DuckDB declares it. */
export interface ExtractColumn {
   name: string;
   duckdbType: string;
}

/** The extract query compiled at its origin. */
export interface CompiledExtractQuery {
   /** The SQL the origin runs. */
   sql: string;
   /** The origin connection's name. */
   connectionName: string;
   /** The query's output fields, as Malloy types them. */
   fields: readonly FieldDef[];
   /** Its final stage's ordering: each output, by name or 1-based position, and its direction. */
   orderBy?: readonly { field: string | number; dir?: "asc" | "desc" }[];
   /** The time zone it computes in, when one is set (its own or its head's). */
   queryTimezone?: string;
   /**
    * The source its compiled query reads (its `structRef`), named as the
    * query path names a run target's source; absent when it reads none by
    * name.
    */
   runTargetSource?: string;
   /** The query as compiled, which tells the arguments it reads a source with. */
   view?: PreparedQueryView;
}

/** What a predictor reads of it. */
export type PredictedFrom = Pick<
   CompiledExtractQuery,
   "sql" | "connectionName" | "fields"
>;

/**
 * A notice the describe reports on one output column: refuses nothing, and
 * is reported as a `warn` package load warning (`extract-collation-order`).
 * A `#(column) compare="exact"` on the column acknowledges it, and it is not
 * reported.
 */
export interface ExtractNotice {
   code: string;
   /** The output column it is on. */
   column: string;
   message: string;
   why: string;
}

/** A prediction, or a refusal with the stand-in columns readers compile against. */
type ExtractColumnPrediction = (
   | { columns: ExtractColumn[] }
   | {
        refused: {
           code: string;
           message: string;
           /** Every refusal of its kind, itself first: one per column. */
           findings?: { code: string; message: string }[];
        };
        standIn: ExtractColumn[];
     }
) & { notices?: ExtractNotice[] };

/** Predicts an extract's table before its first build. */
export interface ExtractColumnPredictor {
   predict(
      query: PredictedFrom,
      declaration: ExtractDeclaration,
   ): Promise<ExtractColumnPrediction>;
}

/** A Malloy type, as a field, a record's member or an array's element declares it. */
interface TypeDef {
   type: string;
   numberType?: string;
   rawType?: string;
   elementTypeDef?: TypeDef;
   fields?: readonly (TypeDef & { name: string })[];
}

/**
 * A Malloy type's DuckDB column type, or undefined when none holds it: a
 * scalar, an array, a record or an array of records at any depth, and a
 * DuckDB `TIMESTAMP_NS`, `TIMESTAMPTZ_NS`, untyped `NULL` or a JSON file's
 * `JSON` (a field null in every row reads as one), which Malloy reads as
 * `sql native` and the copy stores as `TIMESTAMP`, as `TIMESTAMP WITH TIME
 * ZONE`, as `untyped` and as `JSON` (duckdb_describe.ts maps each the same).
 */
function duckdbTypeOf(def: TypeDef, untyped: UntypedAs): string | undefined {
   switch (def.type) {
      case "number":
         return def.numberType === "integer" || def.numberType === "bigint"
            ? "BIGINT"
            : "DOUBLE";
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
      case "sql native": {
         const raw = def.rawType;
         if (raw === undefined) return undefined;
         if (raw.toUpperCase() === "TIMESTAMP_NS") return "TIMESTAMP";
         if (raw === "JSON" && untyped === "JSON") return "JSON";
         const type = changed(raw);
         return (
            type &&
            storedText(type, untyped, (name) => quoteIdentifier(name, "duckdb"))
         );
      }
      case "array": {
         const element =
            def.elementTypeDef?.type === "record_element"
               ? duckdbTypeOf({ type: "record", fields: def.fields }, untyped)
               : def.elementTypeDef &&
                 duckdbTypeOf(def.elementTypeDef, untyped);
         return element === undefined ? undefined : `${element}[]`;
      }
      case "record": {
         const members = (def.fields ?? []).map((f) => {
            const t = duckdbTypeOf(f, untyped);
            return t === undefined
               ? undefined
               : `${quoteIdentifier(f.name, "duckdb")} ${t}`;
         });
         return members.length > 0 && members.every((m) => m !== undefined)
            ? `STRUCT(${members.join(", ")})`
            : undefined;
      }
      default:
         return undefined;
   }
}

/** Whether `field` is a `nest:` result, which no extract stores. */
function isNestResult(field: FieldDef): boolean {
   return (
      (field as { resultMetadata?: { fieldKind?: string } }).resultMetadata
         ?.fieldKind === "struct"
   );
}

/**
 * `field`'s type as a refusal names it: a native column by the origin's own
 * type (`GEOGRAPHY`), as the describe's refusal names it, else Malloy's.
 */
function typeNameOf(field: FieldDef): string {
   const def = field as unknown as TypeDef;
   return def.type === "sql native" && def.rawType
      ? def.rawType.toUpperCase()
      : String(def.type);
}

/** The predictor that reads Malloy's result types. */
export const malloyTypePredictor: ExtractColumnPredictor = {
   async predict(query, declaration) {
      const columns: ExtractColumn[] = [];
      const unmapped: { name: string; type: string }[] = [];
      const untyped = untypedAs(query.sql);
      for (const field of query.fields) {
         const duckdbType = duckdbTypeOf(field as unknown as TypeDef, untyped);
         // A nest: result is refused, but its stand-in keeps its record
         // type, so a reader through its rows compiles and is refused.
         if (duckdbType === undefined || isNestResult(field)) {
            unmapped.push({ name: field.name, type: typeNameOf(field) });
         }
         columns.push({
            name: field.name,
            duckdbType: duckdbType ?? "VARCHAR",
         });
      }
      if (unmapped.length === 0) return { columns };
      // The contract's wording (docs/extracts.md), one per column; the
      // refusal is the first's. Phase 2 reads the origin's own type instead
      // of Malloy's.
      const findings = unmapped.map((u) => ({
         code: "extract-type-unmapped",
         message: `${declaration.queryName}.${u.name} is ${u.type} on ${query.connectionName}; no DuckDB type holds it exactly`,
      }));
      return {
         refused: { ...findings[0], findings },
         standIn: columns,
      };
   },
};
