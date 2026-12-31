// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The session an extract's build reads a Databricks origin on.
 *
 * Malloy's Databricks connection does not stream (`runSQLStream`), so the
 * staged read (`staged_origin_read.ts`) streams a Databricks origin's rows
 * in pages ({@link streamDatabricksRows}) on a session the build opens for
 * itself from the connection's configuration, set up exactly as Malloy's
 * live session is (`@malloydata/db-databricks`: `SET TIME ZONE 'UTC'`,
 * `USE CATALOG`, `USE SCHEMA`, then the connection's `setupSQL`), so it
 * reads what the connection's identity names. The time zone is then read
 * back: a session that is not in UTC (a `setupSQL` that moves it) fails the
 * build, since a timestamp's text and a day bucket would otherwise differ
 * from live's. What the session reads is written exactly by the origin's
 * read (materialization/run/databricks_origin_read.ts).
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { connectionConfigOf } from "../../connections/connection_type";
import { databricksDriver } from "../../connections/databricks_driver";
import { StagedOriginRefusedError } from "./staged_origin_refusal";
import type { QueryMetadata } from "../../connections/query_metadata";

type DatabricksConfig = NonNullable<
   components["schemas"]["Connection"]["databricksConnection"]
>;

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
interface DatabricksSession {
   executeStatement(sql: string): Promise<DatabricksOperation>;
   close(): Promise<unknown>;
}

/** Opens a driver session on a workspace, and closes its client. */
export type DatabricksConnect = (
   config: DatabricksConfig,
) => Promise<{ session: DatabricksSession; close(): Promise<unknown> }>;

/** The driver's own connect, with the credentials as Malloy's connection passes them. */
const driverConnect: DatabricksConnect = async (config) => {
   const { DBSQLClient, DBSQLLogger, LogLevel } = databricksDriver;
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
   // The statement running now, setup included, which an abort cancels.
   let active: DatabricksOperation | undefined;
   let operation: DatabricksOperation | undefined;
   const onAbort = () => void active?.cancel().catch(() => undefined);
   signal?.addEventListener("abort", onAbort, { once: true });
   const cancelled = () => new Error("the build was cancelled");
   // A statement submitted while the abort fired is cancelled once its
   // handle arrives.
   const submit = async (statement: string) => {
      if (signal?.aborted) throw cancelled();
      const op = await session.executeStatement(statement);
      active = op;
      if (signal?.aborted) {
         await op.cancel().catch(() => undefined);
         await op.close().catch(() => undefined);
         active = undefined;
         throw cancelled();
      }
      return op;
   };
   const run = async (statement: string) => {
      const op = await submit(statement);
      try {
         return await op.fetchAll();
      } finally {
         active = undefined;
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
         throw new StagedOriginRefusedError(
            `the build's Databricks session is in the time zone ${tz || "(not reported)"}, not UTC: its timestamps and day buckets would differ from live's`,
         );
      }
      operation = await submit(sql);
      for (;;) {
         if (signal?.aborted) throw cancelled();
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
 * configuration the connection was resolved from, the query metadata as the
 * leading comment the connection's live queries carry. A connection with no
 * recorded configuration has none to open a session from, and is refused.
 */
export function databricksRowStream(
   connection: Connection,
   sql: string,
   signal?: AbortSignal,
   queryMetadata?: QueryMetadata,
): AsyncIterable<Record<string, unknown>> {
   const config = connectionConfigOf(connection) as
      | components["schemas"]["Connection"]
      | undefined;
   const databricks = config?.databricksConnection;
   if (databricks === undefined) {
      throw new Error(
         `${connection.name} has no Databricks configuration to open a build session from`,
      );
   }
   // The connection's own rendering (Malloy's BaseConnection), so a build
   // is tagged as the connection's live queries are.
   const tagged = (
      connection as {
         sqlWithQueryMetadata?: (sql: string, meta?: QueryMetadata) => string;
      }
   ).sqlWithQueryMetadata;
   const statement =
      queryMetadata !== undefined && typeof tagged === "function"
         ? tagged.call(connection, sql, queryMetadata)
         : sql;
   return streamDatabricksRows(databricks, statement, signal);
}
