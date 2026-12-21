// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A built table's column contract (`ManifestEntry.contract`,
 * `domain/column_contract.ts`), captured once its build wrote it.
 *
 * The stored side is read by the bind's own reads (`readOneTable`: its
 * columns, then its collations), over the table the build just wrote,
 * through the warehouse connection that holds it. A table straight out of a
 * build therefore reads, at its next bind, as its contract recorded it.
 *
 * Also how a query's strings compare where live reads them
 * ({@link liveCollationsOf}), read from its SQL without running it
 * (Postgres: `pg_collation_for` of each column under `WHERE false`; DuckDB:
 * the instance's collation setting and definitions), for a simulated build.
 * Any other dialect reads unknown here; a simulated BigQuery build reads
 * its strings from a dry run instead (`simulated_build.ts`).
 *
 * A capture whose stored read fails records no contract: the table is then
 * never served from, and the next build rebuilds it (`contract_missing`).
 */

import type { Connection } from "@malloydata/malloy";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import { SERVER_VERSION } from "../../../version";
import type { Collation, TableCollations } from "../domain/collation";
import {
   type ColumnContract,
   deriveContract,
   dialectReadsCollations,
} from "../domain/column_contract";
import { recordContractCapture } from "./run_telemetry";
import { isStringNativeType } from "../stored_column_types";
import { readOneTable } from "./database_column_read";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import {
   builtCollationIdentityReads,
   describedNativeTypeReads,
   liveCollationReads,
} from "./warehouse_sql";
import { ContractCaptureFailedError } from "../../../errors";
import { assertTestSeam } from "../../../test_seam";

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;

/**
 * A spec's stand-in for a build's contract reads, over a fake connection or
 * session that answers no catalog query (`test_helpers/contract_fixture.ts`):
 * each read then answers this table's columns and collations. Never set in
 * production.
 */
let fakeReads: { collations: TableCollations } | undefined;

/** Install {@link fakeReads} for a spec; returns its removal. */
export function fakeContractReadsForTests(): () => void {
   assertTestSeam("fakeContractReadsForTests");
   fakeReads = { collations: { byColumn: new Map(), otherwise: null } };
   return () => {
      fakeReads = undefined;
   };
}

/** The collations a fake read answers, when a spec installed one. */
export function fakedCollations(): TableCollations | undefined {
   return fakeReads?.collations;
}

/**
 * The engine holding a table, read as the bind reads it, or what did not
 * read: its columns, or, on an engine whose collations are read, its
 * collations.
 */
async function storedFacts(
   connection: ReadConnection,
   tableName: string,
): Promise<
   | { stored: Parameters<typeof deriveContract>[0]["stored"] }
   | { failed: string }
> {
   const { columns: read, collations: tableCollations } = await readOneTable(
      connection,
      tableName,
   );
   if ("unread" in read) {
      return { failed: `its columns did not read: ${read.unread}` };
   }
   const dialect = connection.dialectName;
   if (!tableCollations && dialectReadsCollations(dialect) === true) {
      return { failed: "its column collations did not read" };
   }
   return {
      stored: {
         dialect,
         columns: read.columns.map((c) => ({
            name: c.name,
            nativeType: c.nativeType ?? c.type ?? "",
            isString: isStringNativeType(c.nativeType ?? c.type ?? "", dialect),
            ...(c.storedAsDouble ? { storedAsDouble: true } : {}),
         })),
         ...(tableCollations ? { collations: tableCollations } : {}),
      },
   };
}

/**
 * The contract of a database table a build just wrote, read on `connection`
 * (the warehouse's) over `tableName`: its staging table, before the swap,
 * so a capture that fails leaves the previous table serving. Throws
 * {@link ContractCaptureFailedError} when the table does not read back.
 */
export async function captureDatabaseContract(args: {
   connection: ReadConnection;
   /** The table to read, unquoted: the staging table the swap renames. */
   tableName: string;
   /** The served name, for the failure's message. */
   physicalTableName: string;
   /** The Malloy type the build source declares for each column. */
   declared?: readonly { name: string; type: string }[];
}): Promise<ColumnContract> {
   if (fakeReads) {
      return deriveContract({
         stored: { dialect: args.connection.dialectName, columns: [] },
      });
   }
   const read = await storedFacts(args.connection, args.tableName);
   recordContractCapture("database", "stored" in read ? "captured" : "unread");
   if (!("stored" in read)) {
      throw new ContractCaptureFailedError(args.physicalTableName, read.failed);
   }
   return deriveContract({
      stored: read.stored,
      producer: SERVER_VERSION,
      ...(args.declared ? { declared: args.declared } : {}),
   });
}

/**
 * The contract of a table read whole on `connection`, the engine that holds
 * it, as a bind reads it: the capture of a build that writes a table outside
 * a build session (the conformance runner's stand-in build). Throws
 * {@link ContractCaptureFailedError} when it does not read.
 */
export async function captureTableContract(args: {
   connection: ReadConnection;
   tableName: string;
}): Promise<ColumnContract> {
   const read = await storedFacts(args.connection, args.tableName);
   if (!("stored" in read)) {
      throw new ContractCaptureFailedError(args.tableName, read.failed);
   }
   return deriveContract({ stored: read.stored });
}

/**
 * How each of `columns` compares where live reads `sql` on `connection`
 * (a simulated build's warehouse SQL). A column left out of the answer was not read: its read failed, and its
 * contract records the fallback as such (`compareFrom: unread`).
 */
export function liveCollationsOf(
   connection: ReadConnection,
   sql: string,
   /**
    * Whether a failed read of another dialect fails the same way on every
    * retry (the run's `classifyBuildError` answering false), so its `none`
    * is settled rather than unread. Absent, every failure is unread.
    */
   failsEveryRetry?: (err: unknown) => boolean,
): (columns: string[]) => Promise<Map<string, Collation>> {
   return async (columns) => {
      return liveCollations(connection, sql, columns, failsEveryRetry);
   };
}

/**
 * The native type of each of `columns` of `sql`, read without running it
 * (`describedNativeTypeReads`): what a simulated table's columns hold.
 * Undefined when the dialect's are not read this way; throws when the read
 * fails, for the caller to note.
 */
export async function describedNativeTypes(
   connection: ReadConnection,
   sql: string,
   columns: readonly string[],
   abortSignal?: AbortSignal,
): Promise<Map<string, string> | undefined> {
   const read = describedNativeTypeReads(connection.dialectName, sql, columns);
   if (!read) return undefined;
   const result = await runAsInternalStatement(read.statement, () =>
      connection.runSQL(read.statement, {
         ...(abortSignal ? { abortSignal } : {}),
         rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
      }),
   );
   return read.typesOf(result.rows as Record<string, unknown>[]);
}

/**
 * The collation identity each of `columns` of `sql` would hold in a
 * database table built from it (`builtCollationIdentityReads`), read without
 * running it: what a simulated database table's contract and its bind read
 * name its strings by. Undefined when the dialect's are not read this way;
 * throws when the read fails, for the caller to note.
 */
export async function builtCollationIdentities(
   connection: ReadConnection,
   sql: string,
   columns: readonly string[],
   abortSignal?: AbortSignal,
): Promise<Map<string, string | null> | undefined> {
   const read = builtCollationIdentityReads(
      connection.dialectName,
      sql,
      columns,
   );
   if (!read) return undefined;
   const result = await runAsInternalStatement(read.statement, () =>
      connection.runSQL(read.statement, {
         ...(abortSignal ? { abortSignal } : {}),
         rowLimit: 1,
      }),
   );
   const row = result.rows[0] as { row?: unknown } | undefined;
   const value =
      row && typeof row.row === "object" && row.row !== null
         ? (row.row as Record<string, unknown>)
         : (row as Record<string, unknown> | undefined);
   return read.identities(value);
}

/**
 * How each of `columns` compares where live reads `sql` (the build's own
 * warehouse SQL), read without running it (`liveCollationReads`). Unknown
 * for a dialect whose collation is not read there, and for a read that
 * fails in a way every retry fails too (`failsEveryRetry`: a rejected
 * credential, a missing privilege, the warehouse's own error for a
 * statement wrong in itself); none of them, so each reads as unread, for
 * any other failure.
 */
async function liveCollations(
   connection: ReadConnection,
   sql: string,
   columns: readonly string[],
   failsEveryRetry: ((err: unknown) => boolean) | undefined,
): Promise<Map<string, Collation>> {
   if (columns.length === 0) return new Map();
   const reads = liveCollationReads(connection.dialectName, sql, columns);
   if (!reads) return new Map(columns.map((c) => [c, "unknown" as const]));
   try {
      const results: Record<string, unknown>[][] = [];
      for (const statement of reads.statements) {
         const result = await runAsInternalStatement(statement, () =>
            connection.runSQL(statement, { rowLimit: NATIVE_SCHEMA_ROW_LIMIT }),
         );
         results.push(result.rows as Record<string, unknown>[]);
      }
      return reads.judge(results);
   } catch (err) {
      return failsEveryRetry?.(err)
         ? new Map(columns.map((c) => [c, "unknown" as const]))
         : new Map();
   }
}
