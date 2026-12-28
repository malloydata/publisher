// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the plan of a version's stored tables is made from, beside its models. All
 * of it is in the version's inputs hash, for what is planned is in the version's
 * own file.
 */

import type { components } from "../../../api";
import type { ExtractReaderStoredSource } from "../../materialization/domain/plan_input";
import {
   upstreamTableKey,
   type UpstreamSchemaReading,
   type UpstreamSchemaReadings,
   type UpstreamTable,
} from "../../materialization/domain/upstream_schemas";
import type {
   RefusingDeclaration,
   StoredTables,
} from "../../materialization/plan/stored_tables";
import type { storedAddressFilesOf } from "../../package/stored_address_files";
import type { GivenInput } from "./given_schemas";

export interface StoredTablesJob {
   /** The `materialization` of the package's `publisher.json`. */
   materialization:
      | components["schemas"]["PackageMaterializationConfig"]
      | null;
   /** The package names its tables for each version. */
   versionScoped: boolean;
   /**
    * The version was published before 0.31.0, so its tables keep the addresses they
    * have (`keepsUntyped` of `inputs/contract.ts`). A table input then has the
    * `types` that 0.30 read, and a table that 0.30 did not ask for has none.
    */
   keepsUntyped?: true;
   /** The stored sources over an extract's reader that the extract scan found. */
   extractReaderStored: readonly ExtractReaderStoredSource[];
   /** Absent: it is no published version, so its files can change. */
   version?: {
      id: string;
      /** The files it was published with. Absent: none were kept. */
      files?: Parameters<typeof storedAddressFilesOf>[0]["files"];
   };
}

/** `failed`: they could not be planned, though every model compiled. */
export type PlannedTables =
   | StoredTables
   | { failed: string; refusing: RefusingDeclaration[] };

/**
 * What of a reading an address holds. Not what an earlier read stood in for, nor
 * a failed read's own words, which would stay in the version's file for good.
 */
function readOf(types: UpstreamSchemaReading): UpstreamSchemaReading {
   if ("unread" in types) return { unread: types.unread };
   const { columns, dialect } = types;
   return { columns, ...(dialect !== undefined && { dialect }) };
}

/** Each name that a plan may know the table by. */
function namesOf({
   connection: connectionName,
   name,
   schema,
}: Extract<GivenInput, { kind: "table" }>): UpstreamTable[] {
   return [name, schema?.tablePath ?? name].map((table) => ({
      connectionName,
      table,
   }));
}

/** The types of `inputs`, by each name a plan may know the table by. */
export function typesOf(inputs: readonly GivenInput[]) {
   const types = new Map<string, UpstreamSchemaReading>();
   for (const input of inputs) {
      if (input.kind !== "table" || !input.types) continue;
      const read = readOf(input.types);
      for (const table of namesOf(input)) {
         types.set(upstreamTableKey(table), read);
      }
   }
   return (table: UpstreamTable) => types.get(upstreamTableKey(table));
}

/**
 * `inputs` with the types that `readings` holds for their tables. A start gives
 * the job the same ones, from the contract: they are in the version's key.
 */
export const withTypes = (
   inputs: readonly GivenInput[],
   readings: UpstreamSchemaReadings,
): GivenInput[] =>
   inputs.map((input) => {
      if (input.kind !== "table") return input;
      const { types: _, ...untyped } = input;
      const types =
         readings[
            upstreamTableKey({
               connectionName: input.connection,
               table: input.schema?.tablePath ?? input.name,
            })
         ];
      return types ? { ...untyped, types } : untyped;
   });

/**
 * What of `job` and `inputs` is in the version's inputs hash. The plan holds the
 * types of the tables it `asked` for alone. A start has a word on every table and a
 * capture may not, so what is said of another table is left out.
 */
export function hashedOf(
   { version, ...job }: StoredTablesJob,
   inputs: readonly GivenInput[],
   asked: readonly UpstreamTable[],
): object {
   const planned = new Set(asked.map(upstreamTableKey));
   const byContent = version?.files && !version.files.overCaps;
   return {
      ...job,
      // The content hash holds its files. Where their hashes are not at hand, a
      // table's address holds the version's id in their place.
      version: version ? { id: byContent ? null : version.id } : null,
      types: inputs
         .flatMap((input) =>
            input.kind === "table" &&
            input.types &&
            namesOf(input).some((table) => planned.has(upstreamTableKey(table)))
               ? [[input.connection, input.name, readOf(input.types)] as const]
               : [],
         )
         .sort(([a, b], [c, d]) =>
            a === c ? (b < d ? -1 : 1) : a < c ? -1 : 1,
         ),
   };
}
