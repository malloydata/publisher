// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a publish says of the columns whose type is another than in the version
 * published last before it (docs/inputs.md, §2). Pure: two contracts go in, and
 * no database is read.
 */

import type { components } from "../../api";
import { columnNamed } from "../materialization/domain/column_diff";
import { withoutSharedNames } from "./binding_check";
import type {
   ContractColumn,
   InputContract,
   VersionContract,
} from "./contract";
import { contractField, shapeOf } from "./duckdb_contract_types";
import { shownInput } from "./missing_inputs";

/** `PackageWarning.code` of an input whose columns have other types than in the version before. */
const INPUT_TYPE_CHANGED = "load-input-type-changed";

/** The most columns that one warning names. */
const COLUMNS_NAMED = 10;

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
   const columnsBefore = withoutSharedNames(was).columns;
   return withoutSharedNames(input).columns.flatMap((column) => {
      const before = columnNamed(columnsBefore, column.name);
      if (!before) return [];
      const types = typesIfOther([input, column], [was, before]);
      return types ? [`"${column.name}" (${types[1]}, now ${types[0]})`] : [];
   });
}

/**
 * The two types as text, where they are not one. The database's own types say it
 * where both contracts have them. Else Malloy's do, with the members of a record.
 */
function typesIfOther(
   ...sides: [InputContract, ContractColumn][]
): string[] | undefined {
   const native = sides.map(([, c]) => c.nativeType ?? c.nativeText);
   if (native.every((type) => type !== undefined)) {
      const [now, before] = native.map((type) =>
         type.replace(/\s+/g, "").toLowerCase(),
      );
      return now === before ? undefined : native;
   }
   const [now, before] = sides.map(([{ schema }, column]) =>
      shapeOf(contractField((schema as { fields?: unknown })?.fields, column)),
   );
   if (now === before) return undefined;
   const said = sides.map(([, { numberKind, type, nativeType }]) =>
      type === "sql native" && nativeType ? nativeType : (numberKind ?? type),
   );
   return said[0] === said[1] ? [`another ${said[0]}`, said[1]] : said;
}
