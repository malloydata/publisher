// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the plan of a version's stored tables is made from, beside its models. All
 * of it is in the version's inputs hash, for what is planned is in the version's
 * own file.
 */

import type { components } from "../../../api";
import { SAVED_TARGET_SCHEMA } from "../../core/saved_target";
import type { UnplannedTables } from "../../materialization/domain/package_plan";
import type { ExtractReaderStoredSource } from "../../materialization/domain/plan_input";
import {
   upstreamTableKey,
   type UpstreamSchemaReading,
   type UpstreamTable,
} from "../../materialization/domain/upstream_schemas";
import type { StoredTables } from "../../materialization/plan/stored_tables";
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
export type PlannedTables = StoredTables | UnplannedTables;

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
 * Whether the table that a version asks for by `name` is an extract's target: it is
 * given back under another name, that of a target, only where the package declares it.
 * Here and not in `core/saved_target.ts`, whose hash is in the key of every version's
 * file: this is no rule of what a load may serve.
 */
const isSavedTarget = (name: string, tablePath: string): boolean =>
   name !== tablePath && tablePath.startsWith(`${SAVED_TARGET_SCHEMA}.`);

/** Of the tables that a plan asks for: whether `inputs` has it as an extract's target. */
export function targetsIn(inputs: readonly GivenInput[]) {
   const targets = new Set(
      inputs.flatMap(({ connection: connectionName, ...input }) => {
         const table = input.kind === "table" && input.schema?.tablePath;
         return table && isSavedTarget(input.name, table)
            ? [upstreamTableKey({ connectionName, table })]
            : [];
      }),
   );
   return (table: UpstreamTable) => targets.has(upstreamTableKey(table));
}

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
