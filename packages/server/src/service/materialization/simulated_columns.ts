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
import {
   type ColumnContract,
   deriveContract,
   gateExactThrough,
} from "./domain/column_contract";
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

/** The native types a prediction reads, by column. */
interface NativeTypes {
   /** Each column's type as the warehouse types the build SQL's output. */
   described?: ReadonlyMap<string, string>;
   /**
    * Each column that is a plain copy of a warehouse column: that column's
    * catalog type, modifier and all (`numeric(10,2)`), which a
    * `CREATE TABLE AS` keeps.
    */
   upstream?: ReadonlyMap<string, { dialect: string; nativeType: string }>;
}

/** A column's native type as the warehouse typed the output, when it said one. */
function readNativeTypeOf(
   f: OutputField,
   name: string,
   natives: NativeTypes,
): string | undefined {
   const described = natives.described?.get(name);
   if (described) return described;
   return typeof f.rawType === "string" && f.rawType !== ""
      ? f.rawType
      : undefined;
}

/**
 * The native type a field's column holds in `dialect`: a plain copy's
 * catalog type, else the type the warehouse typed the build SQL's output
 * as, else the one Malloy's description names, else the dialect's own
 * spelling of its Malloy type (which loses a decimal or a float4).
 */
function nativeTypeOf(
   f: OutputField,
   name: string,
   dialect: string,
   natives: NativeTypes,
): string | undefined {
   const upstream = natives.upstream?.get(name);
   if (upstream && upstream.dialect === dialect) return upstream.nativeType;
   const read = readNativeTypeOf(f, name, natives);
   if (read !== undefined) return read;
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
   natives: NativeTypes,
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
      const nativeType =
         nativeTypeOf(f, name, dialect, natives) ?? spelled.type;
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
   dialect: string,
   declared: ReadonlyMap<string, string>,
   queryTimezone: string | undefined,
   natives: NativeTypes,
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
      // Only a type the warehouse named: a Malloy type's spelling would
      // lose a decimal's or an integer's width the session reads.
      const upstream = natives.upstream?.get(name);
      const native =
         upstream && upstream.dialect === dialect
            ? upstream.nativeType
            : readNativeTypeOf(f, name, natives);
      const read =
         (native !== undefined
            ? destinationTypeOf(native, dialect)
            : undefined) ?? spelled.type;
      const cast = keepsWarehouseType(read, declaredType)
         ? undefined
         : buildCastTarget(declaredType, { queryTimezone });
      const [stored] = storedTypesAsBuilt(cast ?? read);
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
 * A warehouse type as a `storage=` build's DuckDB session reads the column:
 * DuckDB's own as it is; a Postgres type as the scanner reads it, a
 * `numeric(p,s)` that fits as `DECIMAL(p,s)` and an unconstrained one as the
 * `DECIMAL(38,s)` a build stores it as (its scale set by the values it reads,
 * so predicted as 0); undefined for a type with no rule here, which then
 * reads as its Malloy type's DuckDB spelling.
 */
function destinationTypeOf(
   native: string,
   dialect: string,
): string | undefined {
   if (dialect === STORAGE_DIALECT) return native.toUpperCase();
   const type = native.trim().toLowerCase();
   const decimal = /^numeric\((\d+)\s*(?:,\s*(\d+))?\)$/.exec(type);
   if (decimal) {
      const precision = Number(decimal[1]);
      return precision <= 38
         ? `DECIMAL(${precision},${decimal[2] ?? 0})`
         : "DECIMAL(38,0)";
   }
   return POSTGRES_READ_AS[type.replace(/\(.*\)$/, "")];
}

/** The Postgres types a DuckDB session reads as another spelling. */
const POSTGRES_READ_AS: Readonly<Record<string, string>> = {
   smallint: "SMALLINT",
   integer: "INTEGER",
   bigint: "BIGINT",
   real: "FLOAT",
   "double precision": "DOUBLE",
   numeric: "DECIMAL(38,0)",
   text: "VARCHAR",
   "character varying": "VARCHAR",
   character: "VARCHAR",
   boolean: "BOOLEAN",
   date: "DATE",
   "timestamp without time zone": "TIMESTAMP",
   "timestamp with time zone": "TIMESTAMP WITH TIME ZONE",
   uuid: "UUID",
   bytea: "BLOB",
   interval: "INTERVAL",
};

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
   /** The native types read of the build SQL's output, and the plain copies'. */
   natives?: NativeTypes;
}): PredictedColumn[] {
   const fields = args.fields.filter(
      (f): f is OutputField => f !== null && typeof f === "object",
   );
   const natives = args.natives ?? {};
   return args.tier === "storage"
      ? storageColumns(
           fields,
           args.dialect,
           args.declared,
           args.queryTimezone,
           natives,
        )
      : databaseColumns(fields, args.dialect, args.declared, natives);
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
   /**
    * The contracts of the stored tables a `storage=` build stacks on, when
    * it does: as the real capture, only the upstream types every one of
    * them records gate-exact are kept ({@link gateExactThrough}).
    */
   stackedOn?: readonly (ColumnContract | undefined)[];
   keys?: ColumnContract["keys"];
   producer: string;
   /**
    * The string columns whose collation read did not answer (it failed or
    * ran out of time): recorded `compare: none, compareFrom: unread`, as a
    * build records a read that failed, which a rebuild may read.
    */
   collationsUnread?: ReadonlySet<string>;
   /**
    * The columns whose native type was guessed from their Malloy type, the
    * warehouse's own read having failed: never recorded gate-exact, since
    * the guess may name a wider type than the column holds.
    */
   typesGuessed?: ReadonlySet<string>;
}): ColumnContract {
   const contract = derivedContract(args);
   const unread = args.collationsUnread;
   const guessed = args.typesGuessed;
   if (!unread?.size && !guessed?.size) return contract;
   return {
      ...contract,
      columns: contract.columns.map((c) => ({
         ...c,
         ...(unread?.has(c.name)
            ? { compare: "none" as const, compareFrom: "unread" as const }
            : {}),
         ...(guessed?.has(c.name) ? { gateExact: false } : {}),
      })),
   };
}

/** {@link simulatedContract}'s contract, as the contract writer derives it. */
function derivedContract(
   args: Parameters<typeof simulatedContract>[0],
): ColumnContract {
   const dialect = holdingDialect(args.tier, args.sourceDialect);
   const upstreamTypes = args.stackedOn
      ? gateExactThrough(args.upstreamTypes, args.stackedOn)
      : args.upstreamTypes;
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
      ...(upstreamTypes ? { upstreamTypes } : {}),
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
