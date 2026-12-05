// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's build read from a Databricks origin, exactly.
 *
 * The Databricks driver (`@databricks/sql`) hands a `decimal` over as a
 * JavaScript float, a `bigint` as a `Number` (wrong past 2^53) and a
 * `timestamp` or `timestamp_ntz` as a `Date` (milliseconds), nested values
 * included. So the read never takes those from the driver:
 * {@link databricksExactSelect} writes each such value as its text at the
 * origin (a number by `CAST(… AS STRING)`, which Spark writes plainly for a
 * decimal and as a round-trip text for a double, `NaN` and `Infinity`
 * included; a date by its ISO text; a timestamp to the microsecond with
 * `date_format`), reaching into arrays and structs, and the staged load
 * reads each text back into its described DuckDB type
 * (`staged_origin_read.ts`).
 *
 * The rows are streamed in pages ({@link streamDatabricksRows}) on a
 * session the build opens for itself from the connection's configuration,
 * set up exactly as Malloy's live session is (`@malloydata/db-databricks`:
 * `SET TIME ZONE 'UTC'`, `USE CATALOG`, `USE SCHEMA`, then the connection's
 * `setupSQL`), so it reads what the connection's identity names. The time
 * zone is then read back: a session that is not in UTC (a `setupSQL` that
 * moves it) fails the build, since a timestamp's text and a day bucket
 * would otherwise differ from live's.
 */

import type { components } from "../../api";
import type { ExtractOriginRead } from "../materialization/run/extract_origin_read";
import { quoteIdentifier } from "../quoting";
import {
   parseDatabricksType,
   type DatabricksType,
} from "./databricks_describe";

type DatabricksConfig = NonNullable<
   components["schemas"]["Connection"]["databricksConnection"]
>;

/** One output column of the extract query, as the describe typed it. */
export interface DatabricksReadColumn {
   readonly name: string;
   /** The origin's type, as the describe wrote it (`decimal(12,2)`). */
   readonly originType: string;
}

/** The types the driver does not hand over exactly, each written as text. */
const AS_TEXT = new Set([
   "bigint",
   "long",
   "decimal",
   "dec",
   "numeric",
   "float",
   "real",
   "double",
   "date",
]);

const TIMESTAMPS = new Set(["timestamp", "timestamp_ltz", "timestamp_ntz"]);

const q = (name: string) => quoteIdentifier(name, "databricks");

/**
 * `ref` (a value of type `t`) written so the driver hands it over exactly;
 * undefined when it already does.
 */
function exactExpression(
   t: DatabricksType,
   ref: string,
   depth: number,
): string | undefined {
   if (AS_TEXT.has(t.base)) return `CAST(${ref} AS STRING)`;
   if (TIMESTAMPS.has(t.base)) {
      return `date_format(${ref}, 'yyyy-MM-dd HH:mm:ss.SSSSSS')`;
   }
   if (t.element) {
      const x = `__x${depth}`;
      const inner = exactExpression(t.element, x, depth + 1);
      return inner === undefined
         ? undefined
         : `transform(${ref}, ${x} -> ${inner})`;
   }
   if (t.fields) {
      const members = t.fields.map((f) => {
         const member = `${ref}.${q(f.name)}`;
         return { f, value: exactExpression(f.type, member, depth) ?? member };
      });
      if (members.every((m) => m.value === `${ref}.${q(m.f.name)}`)) {
         return undefined;
      }
      // A NULL struct stays NULL: named_struct alone would build one of
      // NULL members.
      return `CASE WHEN ${ref} IS NULL THEN NULL ELSE named_struct(${members
         .map(
            (m) =>
               `'${m.f.name.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}', ${m.value}`,
         )
         .join(", ")}) END`;
   }
   return undefined;
}

/**
 * The SQL that reads `sql` (the extract query) with every column the driver
 * would hand over inexactly written as its text, under its own name. The
 * query is closed on a line of its own, so a trailing `--` comment in it
 * ends there.
 */
export function databricksExactSelect(
   sql: string,
   columns: readonly DatabricksReadColumn[],
): string {
   const list = columns.map((c) => {
      const ref = `__o.${q(c.name)}`;
      const t = parseDatabricksType(c.originType);
      const expr = t ? exactExpression(t, ref, 0) : undefined;
      return expr === undefined ? ref : `${expr} AS ${q(c.name)}`;
   });
   return `SELECT ${list.join(", ")} FROM (\n${sql}\n) AS __o`;
}

/**
 * The exact read of an extract's query (extract_origin_read.ts), from the
 * columns the staged build `described` at the origin: it wraps the SQL it is
 * given (the query as planned, or its delta, bounded on the origin's own
 * types) so every value the driver would hand over inexactly is written as
 * text ({@link databricksExactSelect}). It checks nothing more: a
 * Databricks timestamp holds microseconds and a decimal no NaN, so every
 * value the describe maps is one the copy holds.
 */
export function databricksOriginRead(
   _planned: unknown,
   described?: readonly DatabricksReadColumn[],
): ExtractOriginRead {
   if (described === undefined) {
      throw new Error(
         "a Databricks origin is read only by a staged read, which describes its columns first",
      );
   }
   return {
      wrap: (sql) => databricksExactSelect(sql, described),
      checks: [],
      findings: () => [],
   };
}

/**
 * The statements that set a build session up as Malloy's live Databricks
 * session is, in its order.
 */
export function databricksSessionStatements(
   config: DatabricksConfig,
): string[] {
   return [
      "SET TIME ZONE 'UTC'",
      ...(config.defaultCatalog
         ? [`USE CATALOG ${config.defaultCatalog}`]
         : []),
      ...(config.defaultSchema ? [`USE SCHEMA ${config.defaultSchema}`] : []),
      ...(config.setupSQL ?? "")
         .split(";\n")
         .map((s) => s.trim())
         .filter((s) => s !== ""),
   ];
}

/** The part of a driver operation the read uses. */
export interface DatabricksOperation {
   fetchAll(): Promise<object[]>;
   fetchChunk(options: { maxRows: number }): Promise<object[]>;
   hasMoreRows(): Promise<boolean>;
   cancel(): Promise<unknown>;
   close(): Promise<unknown>;
}

/** The part of a driver session the read uses. */
export interface DatabricksSession {
   executeStatement(sql: string): Promise<DatabricksOperation>;
   close(): Promise<unknown>;
}

/** Opens a driver session on a workspace, and closes its client. */
export type DatabricksConnect = (
   config: DatabricksConfig,
) => Promise<{ session: DatabricksSession; close(): Promise<unknown> }>;

/** The driver's own connect, with the credentials as Malloy's connection passes them. */
const driverConnect: DatabricksConnect = async (config) => {
   const { DBSQLClient, DBSQLLogger, LogLevel } = await import(
      "@databricks/sql"
   );
   const client = new DBSQLClient({
      logger: new DBSQLLogger({ level: LogLevel.error }),
   });
   if (!config.host || !config.path) {
      throw new Error("the connection names no host or HTTP path");
   }
   await client.connect({
      host: config.host,
      path: config.path,
      ...(config.oauthClientId && config.oauthClientSecret
         ? {
              authType: "databricks-oauth" as const,
              oauthClientId: config.oauthClientId,
              oauthClientSecret: config.oauthClientSecret,
           }
         : { token: config.token ?? "" }),
   });
   try {
      const session = await client.openSession();
      return {
         session: session as unknown as DatabricksSession,
         close: () => client.close(),
      };
   } catch (error) {
      await client.close().catch(() => undefined);
      throw error;
   }
};

/** Rows fetched per page. */
const PAGE_ROWS = 10_000;

/** Time zones `SET TIME ZONE 'UTC'` may read back as. */
const UTC = new Set(["utc", "etc/utc"]);

/**
 * The rows of `sql` on a session of `config`'s workspace, set up as Malloy's
 * live session is and checked to be in UTC, a page at a time. The operation,
 * the session and the client are closed at the end, on a failure and on
 * abort (which cancels the statement).
 */
export async function* streamDatabricksRows(
   config: DatabricksConfig,
   sql: string,
   signal?: AbortSignal,
   connect: DatabricksConnect = driverConnect,
): AsyncGenerator<Record<string, unknown>> {
   const { session, close } = await connect(config);
   let operation: DatabricksOperation | undefined;
   const onAbort = () => void operation?.cancel().catch(() => undefined);
   signal?.addEventListener("abort", onAbort, { once: true });
   const run = async (statement: string) => {
      const op = await session.executeStatement(statement);
      try {
         return await op.fetchAll();
      } finally {
         await op.close().catch(() => undefined);
      }
   };
   try {
      for (const statement of databricksSessionStatements(config)) {
         await run(statement);
      }
      const [zone] = (await run("SELECT current_timezone() AS tz")) as {
         tz?: unknown;
      }[];
      const tz = String(zone?.tz ?? "");
      if (!UTC.has(tz.toLowerCase())) {
         throw new Error(
            `the build's Databricks session is in the time zone ${tz || "(not reported)"}, not UTC, after the connection's setupSQL: its timestamps and day buckets would differ from live's`,
         );
      }
      if (signal?.aborted) throw new Error("the build was cancelled");
      operation = await session.executeStatement(sql);
      for (;;) {
         if (signal?.aborted) throw new Error("the build was cancelled");
         const rows = await operation.fetchChunk({ maxRows: PAGE_ROWS });
         for (const row of rows) yield row as Record<string, unknown>;
         if (!(await operation.hasMoreRows())) break;
      }
   } finally {
      signal?.removeEventListener("abort", onAbort);
      await operation?.close().catch(() => undefined);
      await session.close().catch(() => undefined);
      await close().catch(() => undefined);
   }
}

/**
 * The staged read's row streamer for a Databricks origin
 * (`staged_origin_read.ts`): {@link streamDatabricksRows} on the
 * connection's own configuration. A connection the environment does not
 * configure has none to open a session from, and is refused.
 */
export function databricksRowStream(
   connection: { readonly name: string },
   config: components["schemas"]["Connection"] | undefined,
   sql: string,
   signal?: AbortSignal,
): AsyncIterable<Record<string, unknown>> {
   const databricks = config?.databricksConnection;
   if (databricks === undefined) {
      throw new Error(
         `${connection.name} has no Databricks configuration to open a build session from`,
      );
   }
   return streamDatabricksRows(databricks, sql, signal);
}
