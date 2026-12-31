// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Records in a table's contract which columns its build read are real (`domain/real_tables.ts`). */

import { readRealColumns } from "../../connections/real_columns";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import { TablePath } from "../../core/quoting";
import { isStringNativeType } from "../stored_column_types";
import { inMetadataLane } from "../../sessions/scope";
import { sourceDefOf } from "../../model/ir/compiled_model";
import { tablesHeldBy } from "../../model/ir/prepared_query";
import {
   type ColumnContract,
   mergesSpellings,
   parseContract,
} from "../domain/column_contract";
import { readsCollationsPerDataset } from "../domain/dialect";
import {
   type RealTables,
   realInBoth,
   isTextUnproved,
   TEXT_IS_PROVED,
} from "../domain/real_tables";
import type { ManifestEntry } from "../domain/types";
import type { DatabaseBuildRequest } from "./tier";

/** The entry of `build`, whose contract says what was real both before and after it. */
export async function recordingRealColumns(
   request: DatabaseBuildRequest,
   build: () => Promise<ManifestEntry>,
): Promise<ManifestEntry> {
   const { persistSource, incrementalRefresh } = request;
   const { connectionName, sourceID } = persistSource;
   const held = tablesHeldBy(
      sourceDefOf(persistSource),
      undefined,
      connectionName,
   );
   if (held.length === 0) return build();
   const before = await realNow(request, held);
   const entry = await build();
   const contract = parseContract(entry.contract);
   if (!contract) return entry;
   const text = await keepsText(request, entry, contract);
   let realColumns = realInBoth(
      held,
      before,
      await realNow(request, held, text),
   );
   if (entry.refresh !== undefined && entry.refresh !== "full") {
      // The rows that a refresh left alone are of the builds before it.
      const { context, lineage } = incrementalRefresh ?? {};
      const known = [context?.referenceEntries, context?.boundEntries];
      for (const entries of known) {
         const prior = entries?.get(lineage?.sourceEntityId ?? sourceID);
         const then = parseContract(prior?.contract)?.realColumns;
         if (!then) continue;
         const now = new Map(Object.entries(realColumns));
         realColumns = realInBoth(held, new Map(Object.entries(then)), now);
      }
   }
   const recorded: ColumnContract = { ...contract, realColumns };
   return { ...entry, contract: recorded };
}

/**
 * Whether the text of the table just built compares as what it was built from: the
 * dataset or schema that holds it can give a column a collation of its own.
 */
async function keepsText(
   request: DatabaseBuildRequest,
   { physicalTableName }: ManifestEntry,
   contract: ColumnContract,
): Promise<boolean> {
   const { dialectName } = request.connection;
   if (readsCollationsPerDataset(dialectName))
      return !mergesSpellings(contract);
   if (!isTextUnproved(dialectName) || !TEXT_IS_PROVED) return true;
   const built = TablePath.renderManifest(physicalTableName, dialectName);
   const real = (await realNow(request, [built])).get(built) ?? [];
   return contract.columns
      .filter(({ nativeType }) => isStringNativeType(nativeType, dialectName))
      .every(({ name }) => real.includes(name));
}

function realNow(
   { connection, runOptions }: DatabaseBuildRequest,
   tables: readonly string[],
   text = true,
): Promise<RealTables> {
   const ask = async (sql: string) => {
      const { rows } = await runAsInternalStatement(sql, () =>
         inMetadataLane("upstream", () =>
            connection.runSQL(sql, { ...runOptions, rowLimit: MOST_COLUMNS }),
         ),
      );
      return rows as Record<string, unknown>[];
   };
   return readRealColumns(connection.dialectName, tables, ask, { text });
}

/** Past it the columns that are left out are taken for none. */
const MOST_COLUMNS = 100_000;
