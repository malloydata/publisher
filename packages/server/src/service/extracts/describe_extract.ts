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
 * Postgres, BigQuery and DuckDB describe; a `publisher` proxy is described
 * by its remote (`proxy_describe.ts`); MotherDuck and any other origin is
 * refused with `extract-origin-unsupported`, and an origin that cannot
 * describe the query with `extract-origin-unreachable`, so an extract never
 * falls back to Malloy's own types.
 *
 * The one entry is {@link describeExtractColumns}; {@link extractQueryOf}
 * reads what it needs from a compiled query.
 */

import type { Connection } from "@malloydata/malloy";
import {
   type ExtractDescribeColumn,
   extractColumnShapes,
} from "../governance/ir/extract_query_shape";
import { describeBigQueryColumns } from "./bigquery_describe";
import { connectionTypeOf } from "../connection_type";
import { describeDuckdbColumns } from "./duckdb_describe";
import {
   describeThroughProxy,
   ProxyOriginRefused,
   proxyConfigOf,
} from "./proxy_describe";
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

export type {
   ExtractDescribedColumn,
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

/** The contract's `why` of `extract-origin-unsupported` for MotherDuck. */
const MOTHERDUCK_UNSUPPORTED =
   "MotherDuck cannot be an extract origin yet: Publisher cannot tell which organization its token reaches, and an extract's table name hashes the dataset it reads";

/**
 * The `why` of `extract-origin-unsupported` for a proxy whose remote refused
 * its connection as an origin (`EXTRACT_DESCRIBE_ORIGIN_REFUSED`).
 */
const PROXY_DUCKDB_UNSUPPORTED =
   "a publisher proxy's remote never describes a DuckDB, DuckLake or MotherDuck connection: DuckDB reads a file at bind time to learn its columns, so a describe could return what a file holds. Retrying fails the same; extract from the data's own warehouse, or on the remote itself";

/** An extract query, compiled against its origin connection. */
export interface ExtractQuery {
   /** The SQL Malloy compiled for the origin. */
   readonly sql: string;
   /** What the query's IR says of each output column ({@link extractColumnShapes}). */
   readonly columns: readonly ExtractDescribeColumn[];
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
   const unsupported = (why: string): ExtractDescription => ({
      columns: [],
      notices: [],
      findings: [
         {
            code: "extract-origin-unsupported",
            severity: "error",
            location,
            message: `${connection.name} is a ${dialect} connection, which an extract cannot read from`,
            why,
            fix: [],
         },
      ],
   });
   const type = connectionTypeOf(connection);
   let described: OriginColumn[];
   try {
      if (proxyConfigOf(connection)) {
         return await describeThroughProxy(
            connection,
            {
               sql: query.sql,
               columns: query.columns,
               ...(options.target !== undefined
                  ? { target: options.target }
                  : {}),
               ...(options.file !== undefined ? { file: options.file } : {}),
               exactCompare: ctx.exactCompare,
               timeoutMs: deadline.ms,
            },
            deadline,
         );
      } else if (type === "motherduck") {
         return unsupported(MOTHERDUCK_UNSUPPORTED);
      } else if (dialect === "duckdb") {
         described = await describeDuckdbColumns(
            connection,
            query.sql,
            shapes,
            deadline,
         );
      } else if (dialect === "postgres") {
         described = await withPostgresSession(
            connection,
            deadline,
            (session) =>
               describePostgresColumns(session, query.sql, shapes, deadline.ms),
         );
      } else if (dialect === "standardsql") {
         described = await describeBigQueryColumns(
            connection,
            query.sql,
            shapes,
            deadline,
         );
      } else {
         return unsupported(
            "an extract's columns are described from its origin, which this dialect cannot do yet",
         );
      }
   } catch (err) {
      if (err instanceof ProxyOriginRefused) {
         return unsupported(PROXY_DUCKDB_UNSUPPORTED);
      }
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
