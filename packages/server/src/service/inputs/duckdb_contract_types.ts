// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB input's contract and what the check read of it, with the types
 * DuckDB 2.0 names otherwise than 1.x (duckdb/duckdb_type_names.ts) named one
 * way on both sides, so a contract captured on either release holds on the
 * other. Only a name is aligned: a column whose type did change still differs.
 *
 * `TIMESTAMPTZ_NS` is always `TIMESTAMP WITH TIME ZONE`: 1.x had no such
 * type. The other names both releases have, so each is read as 1.x's only
 * where that makes the live column what the contract holds, and a `TIME_NS`
 * never in a table, where another type is another column.
 *
 * A JSON file's time with a zone, a `TIMESTAMP` in 1.x and a `TIMESTAMP WITH
 * TIME ZONE` in 2.0, is not aligned: as text it now ends in its zone, and in
 * a session of another time zone it compares otherwise, so an old version's
 * filter or access rule over it could let more rows through. It is refused
 * until a new version is published.
 */

import {
   DuckDBDialect,
   mkFieldDef,
   type AtomicTypeDef,
} from "@malloydata/malloy";
import { columnNamed } from "../materialization/domain/column_diff";
import { releaseSpelling } from "../materialization/domain/native_synonyms";
import { ZONED } from "../materialization/domain/ducklake_type";
import { isTableHandle } from "../duckdb/duckdb_file_names";
import { renamedColumnsOf, renamedTypes } from "../duckdb/duckdb_type_names";
import {
   contractColumnOf,
   nativeTypeOf,
   type ContractColumn,
   type ContractRelease,
   type InputContract,
} from "./contract";

const DIALECT = new DuckDBDialect();

/** What 1.x called each type, by 2.0's name. */
type Names = Readonly<Record<string, string>>;

/**
 * Whether a version published on DuckDB 1.x keeps answering over a Parquet
 * file's nanosecond times (`TIMESTAMPTZ_NS`, `TIME_NS`), whose digits past
 * the microsecond 1.x cut and 2.0 keeps. False refuses it until a new version
 * is published.
 */
const NANOSECONDS_HOLD: boolean = true;

/** The names read with no contract to say more. */
const PLAIN: Names = {
   NULL: "INTEGER",
   ...(NANOSECONDS_HOLD ? { TIMESTAMPTZ_NS: ZONED } : {}),
};

/** Whether `release`, a contract's, ran DuckDB 1.x: Publisher before 0.30.0. */
export function ranDuckdb1(release: ContractRelease | undefined): boolean {
   const [major, minor] = (release?.publisher ?? "0.1").split(".").map(Number);
   // A build from source is 0.0.0.
   return major === 0 && minor > 0 && minor < 30;
}

export interface Field {
   name?: unknown;
   type?: unknown;
   numberType?: unknown;
   rawType?: unknown;
   fields?: unknown;
   elementTypeDef?: unknown;
}

/** Columns that a describe lists, as Malloy's fields. */
export const duckdbFields = (
   columns: readonly { name: string; nativeType: string }[],
): Field[] =>
   columns.map(({ name, nativeType }) =>
      mkFieldDef(DIALECT.parseDuckDBType(nativeType), name),
   );

/** `type`, a native type's text, as DuckDB 1.x named it. */
export function duckdb1TypeName(type: string): string {
   return renamedTypes(type, PLAIN);
}

/** `field` with every type in it that `names` renames, as Malloy types the new name. */
function renamed(field: Field, names: Names): Field {
   if (field.type === "sql native" && typeof field.rawType === "string") {
      const text = renamedTypes(field.rawType, names);
      if (text === field.rawType) return field;
      const def: AtomicTypeDef = DIALECT.parseDuckDBType(text);
      return typeof field.name === "string" ? mkFieldDef(def, field.name) : def;
   }
   if (!Array.isArray(field.fields) && field.elementTypeDef === undefined) {
      return field;
   }
   return {
      ...field,
      ...(Array.isArray(field.fields)
         ? { fields: (field.fields as Field[]).map((f) => renamed(f, names)) }
         : {}),
      ...(field.elementTypeDef !== undefined
         ? { elementTypeDef: renamed(field.elementTypeDef as Field, names) }
         : {}),
   };
}

/** `field`'s type and its members', by name, as text; its own name left out. */
export function shapeOf(field: Field, top = true): string {
   return JSON.stringify([
      top ? null : field.name,
      field.type,
      field.numberType,
      field.rawType,
      Array.isArray(field.fields)
         ? (field.fields as Field[]).map((f) => shapeOf(f, false))
         : null,
      field.elementTypeDef !== undefined
         ? shapeOf(field.elementTypeDef as Field)
         : null,
   ]);
}

/** What the contract holds for `column`: its captured field, or its type alone. */
export function contractField(
   captured: unknown,
   column: ContractColumn,
): Field {
   const field = Array.isArray(captured)
      ? columnNamed(captured as { name: string }[], column.name)
      : undefined;
   return field && (field as Field).type === column.type
      ? field
      : {
           name: column.name,
           type: column.type,
           numberType: column.numberKind,
           rawType:
              column.type === "sql native" ? column.nativeType : undefined,
        };
}

/** A contract column as it is compared: its field, and its native type when it has one. */
interface Wanted {
   field: Field;
   native?: string;
}

/** Whether two native types are one, or either is not known. */
function sameNative(a: string | undefined, b: string | undefined): boolean {
   return (
      a === undefined ||
      b === undefined ||
      releaseSpelling(a, "duckdb") === releaseSpelling(b, "duckdb")
   );
}

/** `input` with each column in `wanted` read as the field given for it. */
function withFields(
   input: InputContract,
   wanted: ReadonlyMap<string, Wanted>,
): InputContract {
   const schema = input.schema as { fields?: unknown } | undefined;
   return {
      ...input,
      columns: input.columns.map((column) => {
         const want = wanted.get(column.name);
         return (want && contractColumnOf(want.field, want.native)) ?? column;
      }),
      ...(Array.isArray(schema?.fields)
         ? {
              schema: {
                 ...schema,
                 fields: (schema.fields as Field[]).map(
                    (f) => wanted.get(String(f.name))?.field ?? f,
                 ),
              },
           }
         : {}),
   };
}

/** What the check read of an input, as far as this module reads it. */
interface Live {
   schema?: unknown;
   nativeTypes?: ReadonlyMap<string, string>;
}

/** Every reading of the live names worth trying, fewest renames first. */
function readings(inTable: boolean, nanoseconds: boolean): Names[] {
   const out: Names[] = [];
   for (const NULL of ["INTEGER", "JSON"]) {
      if (!nanoseconds) {
         out.push({ NULL });
         continue;
      }
      const base = { NULL, TIMESTAMPTZ_NS: ZONED };
      out.push(base);
      if (!inTable) out.push({ ...base, TIME_NS: "TIME" });
   }
   return out;
}

/**
 * `input` and `live` with DuckDB's type names aligned; each is the one given
 * when nothing in it is renamed, or it is not DuckDB's.
 */
export function alignDuckdbTypes<L extends Live>(
   input: InputContract,
   live: L,
   /** The release that captured the contract, when it recorded one. */
   capturedBy?: ContractRelease,
): { input: InputContract; live: L } {
   const schema = live.schema as
      | { dialect?: unknown; fields?: unknown }
      | undefined;
   if (!schema || !Array.isArray(schema.fields)) return { input, live };
   if (schema.dialect !== undefined && schema.dialect !== "duckdb") {
      return { input, live };
   }
   const tries = readings(
      input.kind !== "sql" && isTableHandle(input.handle),
      NANOSECONDS_HOLD || !ranDuckdb1(capturedBy),
   );
   const renamedHere = renamedColumnsOf(schema);
   const captured = (input.schema as { fields?: unknown } | undefined)?.fields;
   const wanted = new Map<string, Wanted>();
   const nativeTypes = new Map(live.nativeTypes);
   const fields = (schema.fields as Field[]).map((read): Field => {
      if (typeof read.name !== "string") return read;
      const name = read.name;
      const raw = renamedHere?.get(name);
      const field: Field =
         raw === undefined ? read : { name, type: "sql native", rawType: raw };
      const column = columnNamed(input.columns, name, (c) => c.name);
      const native = nativeTypeOf(live.nativeTypes, name);
      const nativeAs = (names: Names) =>
         native === undefined ? undefined : renamedTypes(native, names);
      if (!column) return read;
      const want = contractField(captured, column);
      // One spelling on both sides: nothing to align.
      if (
         shapeOf(want) === shapeOf(field) &&
         (native ?? column.nativeType) === column.nativeType
      ) {
         return field;
      }
      const wants = [PLAIN, { ...PLAIN, NULL: "JSON" }].map((names) => ({
         field: renamed(want, names),
         native: column.nativeType && renamedTypes(column.nativeType, names),
      }));
      const matched = tries
         .flatMap((names) => wants.map((w) => ({ names, want: w })))
         .find(
            ({ names, want: w }) =>
               shapeOf(renamed(field, names)) === shapeOf(w.field) &&
               sameNative(nativeAs(names), w.native),
         );
      const names = matched?.names ?? PLAIN;
      const wantAs = matched?.want ?? wants[0];
      if (wantAs.field !== want || wantAs.native !== column.nativeType) {
         wanted.set(column.name, wantAs);
      }
      const now = nativeAs(names);
      if (now !== undefined && now !== native) nativeTypes.set(name, now);
      return renamed(field, names);
   });
   return {
      input: wanted.size === 0 ? input : withFields(input, wanted),
      live: {
         ...live,
         schema: { ...schema, fields },
         ...(live.nativeTypes ? { nativeTypes } : {}),
      },
   };
}
