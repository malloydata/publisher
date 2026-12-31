// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a publish says of the columns whose type is another than in the version
 * published last before it (docs/inputs.md, §2). Pure: two contracts go in, and
 * no database is read.
 */

import type { components } from "../../api";
import { sharedDialect, withoutSharedNames } from "./binding_check";
import type {
   ContractColumn,
   InputContract,
   VersionContract,
} from "./contract";
import { contractField, shapeOf } from "./duckdb_contract_types";
import { shownInput } from "./missing_inputs";
import { nativeRelation } from "./native_relation";

/** `PackageWarning.code` of an input whose columns have other types than in the version before. */
const INPUT_TYPE_CHANGED = "load-input-type-changed";

/** The most columns that one warning names. */
const COLUMNS_NAMED = 10;

/** The most characters of one type that a warning shows: a record spells all its members. */
const TYPE_SHOWN = 100;

/**
 * One warning for each input of `now` that `before`, the contract of
 * `versionBefore`, holds with another type of some column. An input or a column
 * that only one of the two holds is no change of a type.
 */
export function inputTypeChanges(
   now: VersionContract,
   before: VersionContract,
   versionBefore: string,
): components["schemas"]["PackageWarning"][] {
   const keyOf = ({ connectionName, kind, handle }: InputContract) =>
      JSON.stringify([connectionName, kind, handle]);
   const inputsBefore = new Map(before.inputs.map((i) => [keyOf(i), i]));
   return now.inputs.flatMap((input) => {
      const was = inputsBefore.get(keyOf(input));
      const changes = was ? columnChanges(input, was) : [];
      if (changes.length === 0) return [];
      const { connectionName, handle } = shownInput({
         connectionName: input.connectionName,
         kind: input.kind === "sql" ? "sql" : "table",
         asked: input.handle,
      });
      const more = changes.length - COLUMNS_NAMED;
      return {
         code: INPUT_TYPE_CHANGED,
         severity: "warn" as const,
         subject: handle,
         message:
            `${input.kind === "sql" ? "An SQL text" : `Table "${handle}"`} on connection "${connectionName}" has columns of another type than in version ${versionBefore}, the one published before this: ` +
            `${changes.slice(0, COLUMNS_NAMED).join(", ")}${more > 0 ? ` and ${more} more` : ""}. ` +
            `Check what this version computes from them.`,
      };
   });
}

function columnChanges(input: InputContract, was: InputContract): string[] {
   const columnBefore = finderOf(withoutSharedNames(was).columns);
   const dialect = sharedDialect(was.schema, input.schema);
   const shapes = [shapesOf(input), shapesOf(was)];
   return withoutSharedNames(input).columns.flatMap((column) => {
      const before = columnBefore(column.name);
      if (!before) return [];
      const types = typesIfOther([column, before], shapes, dialect);
      if (!types) return [];
      const [now, then] = shown(types);
      return [`"${column.name}" (${then}, now ${now})`];
   });
}

/** The shape that Malloy gives each column of `input`, by its captured schema. */
function shapesOf({ schema }: InputContract) {
   const { fields } = (schema ?? {}) as { fields?: unknown };
   const fieldNamed = finderOf(
      Array.isArray(fields) ? (fields as { name: string }[]) : [],
   );
   return (column: ContractColumn) => {
      const field = fieldNamed(column.name);
      return shapeOf(contractField(field && [field], column));
   };
}

/**
 * Finds one of `columns` by its name, else by the only one that differs in case alone, as
 * `columnNamed` does, but reads `columns` once: a table may have thousands.
 */
function finderOf<T extends { name: string }>(columns: readonly T[]) {
   const exact = new Map(columns.map((column) => [column.name, column]));
   const folded = new Map<string, T | undefined>();
   for (const column of columns) {
      const name = column.name.toLowerCase();
      folded.set(name, folded.has(name) ? undefined : column);
   }
   return (name: string) => exact.get(name) ?? folded.get(name.toLowerCase());
}

/** `types`, the two of one column, each long one cut to where they first differ. */
function shown(types: string[]): string[] {
   const [a, b] = types;
   let differs = 0;
   while (differs < a.length && a[differs] === b[differs]) differs++;
   // Some of what both begin with says where in the type that is.
   const from = differs < TYPE_SHOWN / 2 ? 0 : differs - TYPE_SHOWN / 4;
   return types.map((type) =>
      type.length > TYPE_SHOWN
         ? `${from > 0 ? "…" : ""}${type.slice(from, from + TYPE_SHOWN)}${from + TYPE_SHOWN < type.length ? "…" : ""} [cut, ${type.length} characters]`
         : type,
   );
}

/**
 * The two types as text, where they are not one. The database's own types say it
 * where both contracts have them, and two spellings of one type are one: a contract
 * keeps those of the release that captured it. Else Malloy's types do, with the
 * members of a record. Each pair is this version's, then the one before's.
 */
function typesIfOther(
   columns: ContractColumn[],
   shapes: ((column: ContractColumn) => string)[],
   dialect: string | undefined,
): string[] | undefined {
   const native = columns.map((c) => c.nativeType ?? c.nativeText);
   if (native.every((type) => type !== undefined)) {
      const relation = nativeRelation(native[1], native[0], dialect);
      return relation === "same" || relation === "remapped"
         ? undefined
         : native;
   }
   const [now, before] = columns.map((column, i) => shapes[i](column));
   if (now === before) return undefined;
   const said = columns.map(({ numberKind, type, nativeType }) =>
      type === "sql native" && nativeType ? nativeType : (numberKind ?? type),
   );
   return said[0] === said[1] ? [`another ${said[0]}`, said[1]] : said;
}
