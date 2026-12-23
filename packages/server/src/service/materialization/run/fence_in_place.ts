// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The host's fence at an in-place write on Postgres or DuckDB: a
 * delta, or the swap of a full refresh onto the serving name. The fence
 * table sits in the written table's schema ({@link FENCE_TABLE}); its
 * statements run first inside the write's own transaction
 * (domain/fence.ts {@link fenceStatements}), so the epoch and the write
 * commit, or roll back, together. Nothing for an unfenced run or another
 * warehouse.
 */

import {
   FENCE_TABLE,
   fenceStatements,
   fenceTableSql,
   fencesInPlace,
   isFenceStaleFailure,
   runFence,
} from "../domain/fence";
import { TablePath } from "../../core/quoting";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import {
   inOneTransaction,
   passesUnless,
   transactionKeywords,
} from "./warehouse_sql";
import { FenceStaleError } from "../../../errors";

/**
 * The statements to run first in the transaction that writes
 * `physicalTableName` in place, once the schema's fence table is made; or
 * undefined when the run is unfenced or the dialect is not fenced in place.
 */
export async function inPlaceFence(args: {
   dialect: string;
   physicalTableName: string;
   run: (sql: string) => Promise<unknown>;
}): Promise<string[] | undefined> {
   const { dialect, physicalTableName } = args;
   const fence = runFence();
   if (fence === undefined || !fencesInPlace(dialect)) return undefined;
   const parts = TablePath.manifestParts(physicalTableName, dialect);
   const quotedFenceTable = TablePath.render(
      [...parts.slice(0, -1), FENCE_TABLE],
      dialect,
   );
   const make = fenceTableSql(dialect, quotedFenceTable);
   // Two workers' first fenced writes into one schema can race to create
   // it (a Postgres catalog unique violation): the loser's second try
   // finds it made.
   await runAsInternalStatement(make, () =>
      (async () => args.run(make))().catch(() => args.run(make)),
   );
   return fenceStatements({
      dialect,
      quotedFenceTable,
      table: physicalTableName,
      fence,
      passesUnless: (failing, message) =>
         passesUnless(dialect, failing, message),
   });
}

/**
 * `body` with `fence` run first in the same transaction: after its BEGIN
 * when it opens with one, otherwise with a transaction made around both (a
 * one-statement delta, such as a merge, has none, and DuckDB commits each
 * statement of a call on its own).
 */
export function withFenceFirst(
   dialect: string,
   body: readonly string[],
   fence: readonly string[] | undefined,
): string[] {
   if (!fence?.length) return [...body];
   const { begin } = transactionKeywords(dialect);
   return body[0] === begin
      ? [body[0], ...fence, ...body.slice(1)]
      : inOneTransaction(dialect, [...fence, ...body]);
}

/** A write's failure as the fence's refusal, when a newer epoch wrote the table. */
export function fenceStaleOf(
   err: unknown,
   physicalTableName: string,
): FenceStaleError | undefined {
   const fence = runFence();
   if (fence === undefined || !isFenceStaleFailure(err)) return undefined;
   return new FenceStaleError(
      `${physicalTableName} was not written: a run with a newer fence than ${fence} has written it, so a newer owner of the package exists`,
      fence,
   );
}
