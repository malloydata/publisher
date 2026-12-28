// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The upstream column types an incremental table's build reads, live from
 * the database (`LedgerEntry.upstreamTypes`). A published version's plan
 * takes its types from the version's contract, which never changes, so a
 * column retyped upstream moves no address: the refresh compares the live
 * types with those its table's last full build recorded, and rebuilds the
 * table in full when they differ (incremental_build.ts).
 *
 * The value is spelled as the text address's own upstream fold
 * (`upstreamFold`): what the source reads of each table, and the output
 * columns of each `.sql()` read, so a column the source does not read changes
 * nothing. A `.sql()` read's types are the database's own where it can say
 * them without running the SQL (DuckDB; Postgres, which names no precision),
 * which the address, folding Malloy's, does not tell apart.
 *
 * Effects: catalog reads on the source's connections, never cached.
 */

import type { SourceColumnRead } from "../../address/source_column_reads";
import {
   type UpstreamColumns,
   upstreamFold,
} from "../../address/stored_address";
import {
   describesSql,
   nextRefreshTimestamp,
   readSqlSchema,
   type SqlSchemaReader,
} from "../../inputs/schema_reader";
import {
   hasUncachedSchemaRead,
   uncachedReader,
} from "../../inputs/uncached_schema_read";
import { inMetadataLane } from "../../sessions/scope";
import type { PlannedReads } from "../domain/compiled_build_plan";
import { isFailedRead } from "../domain/types";
import {
   type ExtractBoundLookup,
   sqlOutputColumns,
   type UpstreamReadConnection,
   type UpstreamSchemaReading,
   type UpstreamSchemaReadings,
   type UpstreamTableSchema,
   type UpstreamTypes,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import { errMessage } from "../../../utils";
import { redactConnectionSecrets } from "./connection_redaction";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import {
   type DescribeUnlisted,
   readUpstreamSchemas,
} from "./upstream_schema_read";
import { describedNativeTypeReads } from "./warehouse_sql";

/** A connection a live read runs on: its catalog and its `.sql()` describes. */
type LiveConnection = UpstreamReadConnection & Partial<SqlSchemaReader>;

/**
 * The types `planned` reads, live now. Throws when one could not be read,
 * naming it: the refresh then fails, and its table's rows and record stay. A
 * table no catalog can describe (a BigQuery wildcard table) is no failure:
 * it is recorded as unread.
 */
export async function readLiveUpstreamTypes(args: {
   planned: PlannedReads;
   connection: (connectionName: string) => Promise<LiveConnection>;
   extractBound?: ExtractBoundLookup;
   describeUnlisted?: DescribeUnlisted;
   movesBack?: boolean;
   packageName?: string;
}): Promise<UpstreamTypes> {
   const { planned, connection } = args;
   const tables = planned.reads
      .filter((read) => read.kind === "table")
      .map((read) => ({
         connectionName: read.connectionName,
         table: read.handle,
      }));
   const readings = await readUpstreamSchemas({
      tables,
      connection,
      refresh: true,
      // The live answer or a failure, never an earlier reading; and nothing
      // a plan reads is replaced by it.
      keepLastOnFailure: false,
      recordReading: false,
      ...(args.extractBound ? { extractBound: args.extractBound } : {}),
      ...(args.describeUnlisted
         ? { describeUnlisted: args.describeUnlisted }
         : {}),
      ...(args.movesBack ? { movesBack: true } : {}),
      ...(args.packageName ? { packageName: args.packageName } : {}),
   });
   for (const table of tables) {
      const reading = readings[upstreamTableKey(table)];
      if (reading && "unread" in reading && isFailedRead(reading.unread)) {
         throw unreadTypes(
            `"${table.table}" on connection ${table.connectionName}`,
            reading.detail ?? reading.unread,
         );
      }
   }
   const outputs = new Map<
      string,
      { columns: UpstreamColumns; dialect?: string }
   >();
   for (const read of planned.reads) {
      if (read.kind !== "sql") continue;
      outputs.set(
         read.handle,
         await liveSqlOutput(
            await connection(read.connectionName),
            read,
            planned.sqlOutputs[read.handle]?.selectStr,
         ),
      );
   }
   return foldOf(planned.reads, readings, (read) => outputs.get(read.handle));
}

/** A `.sql()` read's output columns, described now, past the schema cache. */
async function liveSqlOutput(
   conn: LiveConnection,
   read: SourceColumnRead,
   selectStr: string | undefined,
): Promise<{ columns: UpstreamColumns; dialect?: string }> {
   const what = `the SQL source on connection ${read.connectionName}`;
   if (selectStr === undefined) {
      throw unreadTypes(what, "its SQL was not recorded");
   }
   const sentence = { selectStr, connection: read.connectionName };
   const answer = await inMetadataLane("upstream", async () => {
      const uncached = uncachedReader(conn);
      if (uncached) return uncached.sql(sentence);
      if (hasUncachedSchemaRead(conn)) return conn.uncachedSqlRead(sentence);
      if (!describesSql(conn)) {
         return { error: "the connection describes no SQL" };
      }
      // A fetch of its own: a refresh stamp newer than any entry it caches.
      return readSqlSchema(conn, sentence, {
         refreshTimestamp: nextRefreshTimestamp(),
      });
   });
   const output = answer.structDef
      ? sqlOutputColumns(answer.structDef)
      : undefined;
   if (!output) {
      throw unreadTypes(
         what,
         redactConnectionSecrets(answer.error ?? "no schema", conn),
      );
   }
   return withOutputTypes(output, conn, selectStr).catch((err: unknown) => {
      throw unreadTypes(what, redactConnectionSecrets(errMessage(err), conn));
   });
}

/**
 * `output` with each column's type as the database itself names it, where it
 * says so without running the SQL (`describedNativeTypeReads`): Malloy's own
 * types make one `number` of every decimal, and one of a float and a double.
 * Elsewhere `output`. Sent as the author's SQL, which a locked connection
 * judges as it judges the describe above.
 */
async function withOutputTypes(
   output: { columns: UpstreamColumns; dialect?: string },
   conn: LiveConnection,
   selectStr: string,
): Promise<{ columns: UpstreamColumns; dialect?: string }> {
   const names = output.columns.map((c) => c.name);
   const read = describedNativeTypeReads(conn.dialectName, selectStr, names);
   if (!read) return output;
   const { rows } = await inMetadataLane("upstream", () =>
      conn.runSQL(read.statement, { rowLimit: NATIVE_SCHEMA_ROW_LIMIT }),
   );
   const types = read.typesOf(rows as Record<string, unknown>[]);
   return {
      ...output,
      columns: output.columns.map((c) => ({
         ...c,
         nativeType: types.get(c.name) ?? c.nativeType,
      })),
   };
}

function unreadTypes(what: string, why: string): Error {
   return new Error(
      `The column types of ${what} could not be read, so whether they ` +
         `changed since the table's last full build is unknown; the table ` +
         `is left as it is, and the next refresh reads them again: ${why}`,
   );
}

/**
 * The types a bound entry's `upstreamSchemas` records, as
 * {@link readLiveUpstreamTypes} spells them, for a table whose ledger entry
 * records none (one 0.29.x built). Undefined when the entry does not cover
 * every read: it names upstream tables only, so never a source that reads
 * through `.sql()` or uses a raw SQL expression.
 */
export function typesOfEntry(
   planned: PlannedReads,
   schemas: readonly UpstreamTableSchema[] | undefined,
): UpstreamTypes | undefined {
   if (!schemas) return undefined;
   const readings: Record<string, UpstreamSchemaReading> = {};
   for (const schema of schemas) {
      const { connectionName, table, columns, dialect, unread } = schema;
      if (columns) {
         readings[upstreamTableKey({ connectionName, table })] = {
            columns,
            ...(dialect ? { dialect } : {}),
         };
      } else if (unread && !isFailedRead(unread)) {
         readings[upstreamTableKey({ connectionName, table })] = { unread };
      }
   }
   const covered = planned.reads.every(
      (read) =>
         read.kind === "table" && upstreamTableKey(tableOf(read)) in readings,
   );
   return covered
      ? foldOf(planned.reads, readings, () => undefined)
      : undefined;
}

function tableOf(read: SourceColumnRead): {
   connectionName: string;
   table: string;
} {
   return { connectionName: read.connectionName, table: read.handle };
}

function foldOf(
   reads: readonly SourceColumnRead[],
   readings: UpstreamSchemaReadings,
   sqlOutput: (
      read: SourceColumnRead,
   ) => { columns: UpstreamColumns; dialect?: string } | undefined,
): UpstreamTypes {
   return upstreamFold(reads, (read) => {
      if (read.kind === "sql") return sqlOutput(read);
      const reading = readings[upstreamTableKey(tableOf(read))];
      return reading && "columns" in reading
         ? { columns: reading.columns, dialect: reading.dialect }
         : undefined;
   });
}
