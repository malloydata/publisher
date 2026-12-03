// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's columns, described at load, before any build: for each
 * output column, the origin's own type, the DuckDB type an extract stores it
 * as (which holds every value exactly), and how each text leaf compares at
 * the origin; and the findings that refuse a column no DuckDB type holds, a
 * numeric with no fixed scale, or text whose equality changes once it
 * compares exactly and that `#(column) compare="exact"` does not acknowledge.
 *
 * Postgres, BigQuery and Snowflake describe; any other origin is refused with
 * `extract-origin-unsupported`, and an origin that cannot describe the query
 * with `extract-origin-unreachable`, so an extract never falls back to
 * Malloy's own types.
 *
 * The one entry is {@link describeExtractColumns}; {@link extractQueryOf}
 * reads what it needs from a compiled query.
 */

import * as crypto from "crypto";
import type { Connection } from "@malloydata/malloy";
import {
   type ExtractColumnShape,
   extractColumnShapes,
} from "../governance/ir/extract_query_shape";
import { describeBigQueryColumns } from "./bigquery_describe";
import {
   DEFAULT_DESCRIBE_TIMEOUT_MS,
   DescribeDeadline,
} from "./describe_timeout";
import {
   type OriginColumn,
   type ExtractDescription,
   judgeExtractColumns,
} from "./extract_types";
import {
   describePostgresColumns,
   type PgDescribeSession,
} from "./postgres_describe";
import {
   describeSnowflakeColumns,
   type SnowflakeDescribeSession,
} from "./snowflake_describe";

export type {
   DescribedExtractColumn,
   ExtractDescription,
   ExtractStringPath,
   TextComparison,
} from "./extract_types";
export type {
   ExtractEdit,
   ExtractFinding,
   ExtractFindingCode,
   ExtractFix,
   ExtractNotice,
   ExtractTarget,
} from "./extract_findings";
import {
   type ExtractTarget,
   targetFields,
   targetText,
} from "./extract_findings";

/** An extract query, compiled against its origin connection. */
export interface ExtractQuery {
   /** The SQL Malloy compiled for the origin. */
   readonly sql: string;
   /** What the query's IR says of each output column ({@link extractColumnShapes}). */
   readonly columns: readonly ExtractColumnShape[];
}

/** Where the extract is declared, and the text it acknowledges. */
export interface DescribeExtractOptions {
   /** The model file declaring the extract, for findings. */
   readonly file?: string;
   /** The extract's target, as the plan names it, for findings and fixes. */
   readonly target?: ExtractTarget;
   /**
    * The output columns declared `#(column) compare="exact"` (the plan's
    * `exactCompare`): each accepts that the stored copy compares its text
    * exactly, every text value in a record or array column included.
    */
   readonly exactCompare?: readonly string[];
   /**
    * The most the describe waits on its origin, in milliseconds
    * ({@link DEFAULT_DESCRIBE_TIMEOUT_MS} unless given): the connect, a lock,
    * each statement, a dry run and each `tables.get`. Past it the extract is
    * refused as an unreachable origin.
    */
   readonly timeoutMs?: number;
}

/**
 * The {@link ExtractQuery} of `prepared`, a query's `getPreparedQuery()`
 * compiled against its origin connection.
 */
export function extractQueryOf(prepared: {
   getPreparedResult(): { sql: string };
}): ExtractQuery {
   return {
      sql: prepared.getPreparedResult().sql,
      columns: extractColumnShapes(prepared),
   };
}

/**
 * A Postgres session of `connection`'s own, from its pool where it has one,
 * every step within `deadline`. A session whose connect outlasts it is
 * ended once the connect settles; one whose describe does is ended at once,
 * which ends what it was running.
 */
async function withPostgresSession<T>(
   connection: Connection,
   deadline: DescribeDeadline,
   run: (session: PgDescribeSession) => Promise<T>,
): Promise<T> {
   const c = connection as unknown as {
      getClient?: () => Promise<
         PgDescribeSession & { connect(): Promise<void>; end(): Promise<void> }
      >;
      connectionSetup?: (client: unknown) => Promise<void>;
   };
   if (typeof c.getClient !== "function") {
      throw new Error("the connection holds no Postgres client");
   }
   const getClient = c.getClient.bind(connection);
   const client = await deadline.bound("the connection", getClient());
   const connecting = client.connect();
   try {
      await deadline.bound("the connection", connecting);
   } catch (err) {
      connecting.then(
         () => client.end().catch(() => undefined),
         () => undefined,
      );
      throw err;
   }
   try {
      if (typeof c.connectionSetup === "function") {
         await deadline.bound(
            "the connection's setup",
            c.connectionSetup.call(connection, client),
         );
      }
      return await deadline.bound("the describe", run(client));
   } finally {
      await client.end().catch(() => undefined);
   }
}

/** The part of `@malloydata/db-snowflake`'s executor a describe uses. */
interface SnowflakeExecutorPart {
   pool_?: { use<T>(run: (conn: unknown) => Promise<T>): Promise<T> };
   ensureSessionInitialized?: (
      conn: unknown,
      options: undefined,
      timeoutMs: number,
   ) => Promise<void>;
   _execute?: (
      sql: string,
      conn: unknown,
      options: undefined,
      timeoutMs: number,
      binds?: readonly string[],
   ) => Promise<Record<string, unknown>[]>;
}

/**
 * One pooled session of `connection`'s own, with Malloy's session settings
 * (UTC, Sunday weeks, case-sensitive quoted identifiers: the executor sets
 * them on every session it hands out), every statement on that one session
 * and each cancelled past the describe's budget.
 */
async function withSnowflakeSession<T>(
   connection: Connection,
   deadline: DescribeDeadline,
   run: (session: SnowflakeDescribeSession) => Promise<T>,
): Promise<T> {
   const ex = (connection as unknown as { executor?: SnowflakeExecutorPart })
      .executor;
   const pool = ex?.pool_;
   const init = ex?.ensureSessionInitialized;
   const execute = ex?._execute;
   if (
      !ex ||
      !pool ||
      typeof init !== "function" ||
      typeof execute !== "function"
   ) {
      throw new Error("the connection holds no Snowflake session pool");
   }
   return deadline.bound(
      "the describe",
      pool.use(async (conn) => {
         await init.call(ex, conn, undefined, deadline.ms);
         return run({
            query: (sql, binds) =>
               execute.call(ex, sql, conn, undefined, deadline.ms, binds),
         });
      }),
   );
}

/**
 * The columns of `query` as its origin `connection` types them, judged for
 * an extract under `options` (see the module comment). Never throws: an
 * origin that cannot describe the query is a finding.
 */
export async function describeExtractColumns(
   connection: Connection,
   query: ExtractQuery,
   options: DescribeExtractOptions = {},
): Promise<ExtractDescription> {
   const ctx = {
      connectionName: connection.name,
      ...(options.file !== undefined ? { file: options.file } : {}),
      ...(options.target !== undefined ? { target: options.target } : {}),
      exactCompare: options.exactCompare ?? [],
   };
   const location = {
      ...(options.file !== undefined ? { file: options.file } : {}),
      ...targetFields(options.target),
   };
   const shapes = new Map(query.columns.map((c) => [c.name, c]));
   const dialect = connection.dialectName;
   const deadline = new DescribeDeadline(
      options.timeoutMs ?? DEFAULT_DESCRIBE_TIMEOUT_MS,
   );
   let described: OriginColumn[];
   try {
      if (dialect === "postgres") {
         const statement = `extract_describe_${crypto.randomBytes(6).toString("hex")}`;
         described = await withPostgresSession(
            connection,
            deadline,
            (session) =>
               describePostgresColumns(
                  session,
                  query.sql,
                  shapes,
                  statement,
                  deadline.ms,
               ),
         );
      } else if (dialect === "standardsql") {
         described = await describeBigQueryColumns(
            connection,
            query.sql,
            shapes,
            deadline,
         );
      } else if (dialect === "snowflake") {
         described = await withSnowflakeSession(
            connection,
            deadline,
            (session) =>
               describeSnowflakeColumns(session, query.sql, shapes, deadline),
         );
      } else {
         return {
            columns: [],
            notices: [],
            findings: [
               {
                  code: "extract-origin-unsupported",
                  severity: "error",
                  location,
                  message: `${connection.name} is a ${dialect} connection, which an extract cannot read from`,
                  why: "an extract's columns are described from its origin, which this dialect cannot do yet",
                  fix: [],
               },
            ],
         };
      }
   } catch (err) {
      return {
         columns: [],
         notices: [],
         findings: [
            {
               code: "extract-origin-unreachable",
               severity: "error",
               location,
               message: `${connection.name} could not describe ${options.target !== undefined ? targetText(options.target) : "the extract query"}: ${err instanceof Error ? err.message : String(err)}`,
               why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
               fix: [],
            },
         ],
      };
   }
   return judgeExtractColumns(described, ctx);
}
