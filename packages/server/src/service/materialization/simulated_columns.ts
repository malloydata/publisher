// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns a simulated build predicts a table holds, from the build's own
 * stored-type rules (`stored_column_types.ts`), never a table: what
 * simulated materialization binds, holds to a contract and serves over in
 * place of a table it never creates.
 *
 * The input is the build SQL's output as the warehouse describes it without
 * running it (`fetchSchemaForSQLStruct`: a `DESCRIBE`, or a `LIMIT 0`), or,
 * when that read fails, the build source's own declared output. A database
 * table is a `CREATE TABLE AS` of that SQL in the source's warehouse, so its
 * columns are that output as the build's schema capture spells them
 * ({@link storedColumnsOfOutput}). A `storage=` table is the same output read
 * into DuckDB, then cast to the declared types the build casts to
 * ({@link buildCastTarget}, {@link keepsWarehouseType}), each 128-bit integer
 * stored as the build stores it ({@link storedTypesAsBuilt}).
 *
 * One prediction feeds both the table's contract and the columns the bind
 * observes, so the bind holds the table to exactly what the contract
 * records.
 *
 * Pure.
 */

import { getDialect } from "@malloydata/malloy";
import {
   BINARY_COLLATION,
   type Collation,
   postgresColumnCollation,
   type TableCollations,
} from "./domain/collation";
import { type ColumnContract, deriveContract } from "./domain/column_contract";
import { capabilitiesOf, STORAGE_DIALECT } from "./domain/dialect";
import type { ObservedColumns } from "./domain/types";
import type { Tier } from "./domain/vocabulary";
import {
   buildCastTarget,
   isStringNativeType,
   keepsWarehouseType,
   spelledNativeType,
   storedColumnsOfOutput,
   storedTypesAsBuilt,
} from "./stored_column_types";

/** One column a simulated build predicts its table holds. */
export interface PredictedColumn {
   name: string;
   /** Its type in DuckDB's spelling, as a bind's read reports it. */
   type: string;
   /** Its type as the holding engine's catalog would name it. */
   nativeType: string;
   /** The Malloy type the build source declares for it. */
   declaredType: string;
   isString: boolean;
}

/** How a prediction read the build's output. */
export type PredictionMethod = "described" | "declared";

/** One output field of the build SQL, as Malloy describes it. */
type OutputField = {
   name?: unknown;
   as?: unknown;
   type?: unknown;
   rawType?: unknown;
};

/** The name a field's column is stored under. */
function fieldName(f: OutputField): string | undefined {
   const name = f.as ?? f.name;
   return typeof name === "string" && name !== "" ? name : undefined;
}

/**
 * The native type a field's column holds in `dialect`: the type the
 * warehouse described it as when it says one, else the dialect's own
 * spelling of its Malloy type.
 */
function nativeTypeOf(f: OutputField, dialect: string): string | undefined {
   if (typeof f.rawType === "string" && f.rawType !== "") return f.rawType;
   try {
      return getDialect(dialect).malloyTypeToSQLType(
         f as Parameters<
            ReturnType<typeof getDialect>["malloyTypeToSQLType"]
         >[0],
      );
   } catch {
      return undefined;
   }
}

/**
 * The columns a database table built from `fields` holds in its warehouse,
 * spelled as the build's schema capture spells them; a field with no
 * faithful spelling is left out, as the capture leaves it.
 */
function databaseColumns(
   fields: readonly OutputField[],
   dialect: string,
   declared: ReadonlyMap<string, string>,
): PredictedColumn[] {
   const out: PredictedColumn[] = [];
   for (const f of fields) {
      const name = fieldName(f);
      if (!name) continue;
      const [spelled] = storedColumnsOfOutput([f], {
         nested: capabilitiesOf(dialect).nestedColumns,
         bigint: true,
         timestamptz: true,
      });
      if (!spelled) continue;
      const nativeType = nativeTypeOf(f, dialect) ?? spelled.type;
      out.push({
         name,
         type: spelledNativeType(nativeType, dialect) ?? spelled.type,
         nativeType,
         declaredType: declared.get(name) ?? String(f.type ?? ""),
         isString: isStringNativeType(nativeType, dialect),
      });
   }
   return out;
}

/**
 * The columns a `storage=` table built from `fields` holds in its DuckDB
 * destination: the output as DuckDB reads it, each declared `string`,
 * `boolean` or `date` cast as the build casts it, a binary or interval kept
 * as the warehouse's, and a 128-bit integer stored as `DECIMAL(38,0)`.
 */
function storageColumns(
   fields: readonly OutputField[],
   declared: ReadonlyMap<string, string>,
   queryTimezone: string | undefined,
): PredictedColumn[] {
   const out: PredictedColumn[] = [];
   for (const f of fields) {
      const name = fieldName(f);
      if (!name) continue;
      const [spelled] = storedColumnsOfOutput([f], {
         nested: true,
         bigint: true,
         timestamptz: true,
      });
      if (!spelled) continue;
      const declaredType = declared.get(name) ?? String(f.type ?? "");
      const cast = keepsWarehouseType(spelled.type, declaredType)
         ? undefined
         : buildCastTarget(declaredType, { queryTimezone });
      const [stored] = storedTypesAsBuilt(cast ?? spelled.type);
      out.push({
         name,
         type: stored,
         nativeType: stored,
         declaredType,
         isString: isStringNativeType(stored, STORAGE_DIALECT),
      });
   }
   return out;
}

/**
 * The columns a simulated build of `fields` predicts, for `tier`. `fields`
 * is the build SQL's output as the warehouse described it, or the build
 * source's declared output; `declared` the Malloy type the build source
 * declares for each column, by name.
 */
export function predictStoredColumns(args: {
   tier: Tier;
   /** The source's warehouse dialect. */
   dialect: string;
   fields: readonly unknown[];
   declared: ReadonlyMap<string, string>;
   queryTimezone?: string;
}): PredictedColumn[] {
   const fields = args.fields.filter(
      (f): f is OutputField => f !== null && typeof f === "object",
   );
   return args.tier === "storage"
      ? storageColumns(fields, args.declared, args.queryTimezone)
      : databaseColumns(fields, args.dialect, args.declared);
}

/**
 * The collations a simulated table's columns would read with. A `storage=`
 * table is a DuckDB `CREATE TABLE AS` with no `COLLATE`: every column
 * compares bytes, under the destination's binary default. A database table
 * keeps each column's collation from the build SQL (`CREATE TABLE AS`): each
 * string column holds the identity a read of that SQL names (Postgres), or,
 * where a dialect's identities are not read off a statement, the live
 * judgement of it (binary is `binary` on every engine, anything else named
 * as a prediction); one neither read answers has none, and compares `none`.
 */
export function predictedCollations(args: {
   tier: Tier;
   columns: readonly PredictedColumn[];
   /** Each string column's live collation, read off the build SQL. */
   live?: ReadonlyMap<string, Collation>;
   /** Each string column's Postgres collation identity, read off the build SQL. */
   identities?: ReadonlyMap<string, string | null>;
}): TableCollations {
   if (args.tier === "storage") {
      return {
         byColumn: new Map(),
         otherwise: BINARY_COLLATION,
         defaultCollation: BINARY_COLLATION,
      };
   }
   const byColumn = new Map<string, string | null>();
   for (const c of args.columns) {
      if (!c.isString) {
         byColumn.set(c.name, null);
         continue;
      }
      if (args.identities) {
         // Named as a Postgres catalog read names a column's collation.
         const id = args.identities.get(c.name) ?? null;
         byColumn.set(
            c.name,
            id === null
               ? null
               : postgresColumnCollation(
                    id,
                    args.live?.get(c.name) ?? "unknown",
                 ),
         );
         continue;
      }
      const judged = args.live?.get(c.name);
      byColumn.set(
         c.name,
         judged === undefined
            ? null
            : judged === "binary"
              ? BINARY_COLLATION
              : `predicted:${judged}`,
      );
   }
   return { byColumn, otherwise: null };
}

/** The dialect a simulated table's columns are read in. */
function holdingDialect(tier: Tier, sourceDialect: string): string {
   return tier === "storage" ? STORAGE_DIALECT : sourceDialect;
}

/**
 * The column contract a build of the predicted table would record: the real
 * contract writer ({@link deriveContract}) over the predicted columns and
 * collations, with the predicted key checks.
 */
export function simulatedContract(args: {
   tier: Tier;
   sourceDialect: string;
   columns: readonly PredictedColumn[];
   collations: TableCollations;
   live?: ReadonlyMap<string, Collation>;
   upstreamTypes?: ReadonlyMap<string, { dialect: string; nativeType: string }>;
   keys?: ColumnContract["keys"];
   producer: string;
}): ColumnContract {
   const dialect = holdingDialect(args.tier, args.sourceDialect);
   return deriveContract({
      tier: args.tier,
      stored: {
         dialect,
         columns: args.columns.map((c) => ({
            name: c.name,
            nativeType: c.nativeType,
            isString: c.isString,
         })),
         collations: args.collations,
         ...(args.collations.defaultCollation
            ? { defaultCollation: args.collations.defaultCollation }
            : {}),
      },
      // A `storage=` table's strings compare as its source's do live; one
      // the live read did not judge records the fail-closed `unread`.
      ...(args.tier === "storage" ? { live: args.live ?? new Map() } : {}),
      declared: args.columns.map((c) => ({
         name: c.name,
         type: c.declaredType,
      })),
      ...(args.upstreamTypes ? { upstreamTypes: args.upstreamTypes } : {}),
      ...(args.keys && Object.keys(args.keys).length > 0
         ? { keys: args.keys }
         : {}),
      producer: args.producer,
   });
}

/**
 * The columns a bind's read would observe of the predicted table: what the
 * seam answers in place of a read of a table that does not exist.
 */
export function predictedObservedColumns(args: {
   tier: Tier;
   sourceDialect: string;
   columns: readonly PredictedColumn[];
   collations: TableCollations;
}): ObservedColumns {
   return {
      dialect: holdingDialect(args.tier, args.sourceDialect),
      columns: args.columns.map((c) => ({
         name: c.name,
         type: c.type,
         nativeType: c.nativeType,
      })),
      collations: args.collations,
   };
}
