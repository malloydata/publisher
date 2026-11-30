// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A built table's column contract (`ManifestEntry.contract`,
 * `domain/column_contract.ts`), captured once its build wrote it.
 *
 * The stored side is read by the bind's own reads (`readOneTable`: its
 * columns, then its collations), over the table the build just wrote,
 * through the engine that holds it: the warehouse connection for a database
 * table, a destination session for a `storage=` one. A table straight out
 * of a build therefore reads, at its next bind, as its contract recorded it.
 *
 * The live side, for a `storage=` table only: how its source's strings
 * compare where live reads them. Read from the build's own warehouse SQL
 * without running it (Postgres: `pg_collation_for` of each column under
 * `WHERE false`; DuckDB: the instance's collation setting and definitions),
 * or, for a table stacked on stored tables, the weakest compare their
 * contracts recorded. Any other dialect reads unknown. Each string column
 * records whether its verdict came from that read or from the fail-closed
 * fallback of a read that failed (`compareFrom`).
 *
 * A capture whose stored read fails records no contract: the table is then
 * never served from, and the next build rebuilds it (`contract_missing`).
 */

import type { Connection } from "@malloydata/malloy";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import { SERVER_VERSION } from "../../../version";
import type { Collation, TableCollations } from "../domain/collation";
import {
   type ColumnContract,
   deriveContract,
   dialectReadsCollations,
   parseContract,
   weakestStringVerdict,
} from "../domain/column_contract";
import type { ManifestEntry } from "../domain/types";
import { capabilitiesOf, STORAGE_DIALECT } from "../domain/dialect";
import type { Tier } from "../domain/vocabulary";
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
   /** Read types as the catalog names them (a `storage=` table's `DESCRIBE`). */
   asDescribed = false,
): Promise<
   | { stored: Parameters<typeof deriveContract>[0]["stored"] }
   | { failed: string }
> {
   const { columns: read, collations: tableCollations } = await readOneTable(
      connection,
      tableName,
      asDescribed,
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
         tier: "database",
         stored: { dialect: args.connection.dialectName, columns: [] },
      });
   }
   const read = await storedFacts(args.connection, args.tableName);
   recordContractCapture("database", "stored" in read ? "captured" : "unread");
   if (!("stored" in read)) {
      throw new ContractCaptureFailedError(args.physicalTableName, read.failed);
   }
   return deriveContract({
      tier: "database",
      stored: read.stored,
      producer: SERVER_VERSION,
      ...(args.declared ? { declared: args.declared } : {}),
   });
}

/**
 * The contract of a table read whole on `connection`, the engine that holds
 * it, as a bind reads it: the capture of a build that writes a table outside
 * a build session (the conformance runner's stand-in build). A `storage=`
 * table reads its types as described and takes its strings' live judgement
 * from `live`. Throws {@link ContractCaptureFailedError} when it does not read.
 */
export async function captureTableContract(args: {
   connection: ReadConnection;
   tableName: string;
   tier: Tier;
   live?: (columns: string[]) => Promise<Map<string, Collation>>;
   /** See {@link storageContract}'s `upstreamTypes`. */
   upstreamTypes?: ReadonlyMap<string, UpstreamType>;
}): Promise<ColumnContract> {
   const read = await storedFacts(
      args.connection,
      args.tableName,
      args.tier === "storage",
   );
   if (!("stored" in read)) {
      throw new ContractCaptureFailedError(args.tableName, read.failed);
   }
   if (args.tier === "database") {
      return deriveContract({ tier: "database", stored: read.stored });
   }
   // As a storage build records it, its session's default collation with it.
   return storageContract({
      table: args.tableName,
      schema: read.stored.columns.map((c) => ({
         name: c.name,
         type: c.nativeType,
      })),
      collations: read.stored.collations,
      ...(args.live ? { live: args.live } : {}),
      ...(args.upstreamTypes ? { upstreamTypes: args.upstreamTypes } : {}),
   });
}

/**
 * The contract of a `storage=` table a build just wrote, from what its
 * build session read of it (its `DESCRIBE` and its definition's
 * collations, the reads a bind makes). Throws
 * {@link ContractCaptureFailedError} when its collations were not read. `stackedOn` names the stored tables it read in place of
 * its source; otherwise `live` judges its source's strings.
 */
export async function storageContract(args: {
   /** The table, for a failure's message. */
   table: string;
   schema: readonly { name?: string; type?: string }[];
   collations: TableCollations | undefined;
   stackedOn?: readonly (ManifestEntry | undefined)[];
   /**
    * Beside `stackedOn`, by position: whether each table's source is on a
    * dialect whose collations are read; undefined when not known.
    */
   stackedOnReadsCollations?: readonly (boolean | undefined)[];
   live?: (columns: string[]) => Promise<Map<string, Collation>>;
   /** The Malloy type the build source declares for each column. */
   declared?: readonly { name: string; type: string }[];
   /**
    * The warehouse type of each column that is a plain copy of one
    * warehouse column, by stored name, which its `gateExact` is judged by.
    */
   upstreamTypes?: ReadonlyMap<string, UpstreamType>;
}): Promise<ColumnContract> {
   const columns = args.schema.flatMap((c) =>
      c.name && c.type
         ? [
              {
                 name: c.name,
                 nativeType: c.type,
                 isString: isStringNativeType(c.type, STORAGE_DIALECT),
              },
           ]
         : [],
   );
   const collations = args.collations ?? fakeReads?.collations;
   const captured =
      collations !== undefined && (columns.length > 0 || !!fakeReads);
   recordContractCapture("storage", captured ? "captured" : "unread");
   if (!captured) {
      throw new ContractCaptureFailedError(
         args.table,
         columns.length === 0
            ? "its columns did not read"
            : "its column collations did not read",
      );
   }
   const stored = {
      dialect: STORAGE_DIALECT,
      columns,
      collations,
      ...(collations.defaultCollation
         ? { defaultCollation: collations.defaultCollation }
         : {}),
   };
   if (args.stackedOn) {
      const contracts = args.stackedOn.map((e) => parseContract(e?.contract));
      const upstreamTypes = gateExactThrough(args.upstreamTypes, contracts);
      return deriveContract({
         tier: "storage",
         stored,
         stackedOn: weakestStringVerdict(
            args.stackedOn.map((e, i) => ({
               contract: contracts[i],
               sourceEntityId: e?.sourceEntityId ?? "",
               sourceReadsCollations: args.stackedOnReadsCollations?.[i],
            })),
         ),
         producer: SERVER_VERSION,
         ...(args.declared ? { declared: args.declared } : {}),
         ...(upstreamTypes ? { upstreamTypes } : {}),
      });
   }
   const live = await args.live?.(
      columns.filter((c) => c.isString).map((c) => c.name),
   );
   return deriveContract({
      tier: "storage",
      stored,
      ...(live ? { live } : {}),
      producer: SERVER_VERSION,
      ...(args.declared ? { declared: args.declared } : {}),
      ...(args.upstreamTypes ? { upstreamTypes: args.upstreamTypes } : {}),
   });
}

/** A warehouse column's type, with the dialect it is named in. */
type UpstreamType = { dialect: string; nativeType: string };

/**
 * `types` kept only for the columns the stored tables a build read in place
 * of its source copied exactly: each column some table's contract lists
 * under its name, and every contract that lists it records gate-exact. A
 * table with no contract, or one that does not list a column, leaves that
 * column with no type, so its own gate reads as not exact.
 */
function gateExactThrough(
   types: ReadonlyMap<string, UpstreamType> | undefined,
   contracts: readonly (ColumnContract | undefined)[],
): ReadonlyMap<string, UpstreamType> | undefined {
   if (!types || contracts.some((c) => c === undefined)) return undefined;
   const kept = new Map<string, UpstreamType>();
   for (const [name, type] of types) {
      const listed = contracts.flatMap((c) =>
         (c?.columns ?? []).filter(
            (col) => col.name.toLowerCase() === name.toLowerCase(),
         ),
      );
      if (listed.length > 0 && listed.every((col) => col.gateExact)) {
         kept.set(name, type);
      }
   }
   return kept.size > 0 ? kept : undefined;
}

/**
 * How each of `columns` compares where live reads `sql` on `connection`
 * (a `storage=` build's warehouse SQL), for {@link storageContract}. A
 * column left out of the answer was not read: its read failed, and its
 * contract records the fallback as such (`compareFrom: unread`).
 */
export function liveCollationsOf(
   connection: ReadConnection,
   sql: string,
   /**
    * BigQuery's read (the host port's `bigqueryBuildCompareBinary`): whether
    * every string the SQL reads compares byte-exact, read from the catalog;
    * `unread` when the read failed, was refused or saw too little. Absent,
    * BigQuery's strings compare unknown.
    */
   bigqueryBinary?: () => Promise<boolean | "unread">,
   /**
    * Whether a failed read of another dialect fails the same way on every
    * retry (the run's `classifyBuildError` answering false), so its `none`
    * is settled rather than unread. Absent, every failure is unread.
    */
   failsEveryRetry?: (err: unknown) => boolean,
): (columns: string[]) => Promise<Map<string, Collation>> {
   return async (columns) => {
      if (
         bigqueryBinary &&
         capabilitiesOf(connection.dialectName).stringCollation === "dataset"
      ) {
         // Query-wide, as an answer's check reads BigQuery: every table the
         // build reads holds no collated column, or nothing is known.
         const binary = await bigqueryBinary().catch(() => "unread" as const);
         if (binary === "unread") return new Map();
         const judged: Collation = binary ? "binary" : "unknown";
         return new Map(columns.map((c) => [c, judged]));
      }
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
         rowLimit: NATIVE_SCHEMA_ROW_LIMIT,
         ...(abortSignal ? { abortSignal } : {}),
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
         rowLimit: 1,
         ...(abortSignal ? { abortSignal } : {}),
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
