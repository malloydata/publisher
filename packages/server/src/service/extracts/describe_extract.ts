// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's columns, described at load, before any build: for each
 * output column, the origin's own type, the DuckDB type an extract stores it
 * as (which holds every value exactly), and how each text leaf compares at
 * the origin; and the findings that refuse a column no DuckDB type holds, a
 * numeric with no fixed scale, or text whose equality changes once it
 * compares bytes and that `bytewise=` does not acknowledge.
 *
 * Postgres and BigQuery describe; any other origin is refused with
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
} from "../governance/ir/extract_columns";
import { describeBigQueryColumns } from "./bigquery_describe";
import {
   type DescribedColumn,
   type ExtractDescription,
   judgeExtractColumns,
} from "./extract_types";
import {
   describePostgresColumns,
   type PgDescribeSession,
} from "./postgres_describe";

export type {
   ExtractColumn,
   ExtractDescription,
   ExtractStringPath,
   TextComparison,
} from "./extract_types";
export type {
   ExtractEdit,
   ExtractFinding,
   ExtractFindingCode,
   ExtractFix,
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
   /** The extract query's name, for findings and fixes. */
   readonly query?: string;
   /** The `bytewise=` list: text paths (`name`, `rec.field`, `tags[]`) acknowledged to compare byte-wise. */
   readonly bytewise?: readonly string[];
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

/** A Postgres session of `connection`'s own, from its pool where it has one. */
async function withPostgresSession<T>(
   connection: Connection,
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
   const client = await c.getClient.call(connection);
   await client.connect();
   try {
      if (typeof c.connectionSetup === "function") {
         await c.connectionSetup.call(connection, client);
      }
      return await run(client);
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
      ...(options.query !== undefined ? { query: options.query } : {}),
      bytewise: options.bytewise ?? [],
   };
   const location = {
      ...(options.file !== undefined ? { file: options.file } : {}),
      ...(options.query !== undefined ? { query: options.query } : {}),
   };
   const shapes = new Map(query.columns.map((c) => [c.name, c]));
   const dialect = connection.dialectName;
   let described: DescribedColumn[];
   try {
      if (dialect === "postgres") {
         const statement = `extract_describe_${crypto.randomBytes(6).toString("hex")}`;
         described = await withPostgresSession(connection, (session) =>
            describePostgresColumns(session, query.sql, shapes, statement),
         );
      } else if (dialect === "standardsql") {
         described = await describeBigQueryColumns(
            connection,
            query.sql,
            shapes,
         );
      } else {
         return {
            columns: [],
            findings: [
               {
                  code: "extract-origin-unsupported",
                  severity: "error",
                  location,
                  message: `${connection.name} is a ${dialect} connection; an extract reads from Postgres or BigQuery`,
                  why: "an extract's columns are described from its origin, which this dialect cannot do yet",
                  fix: [],
               },
            ],
         };
      }
   } catch (err) {
      return {
         columns: [],
         findings: [
            {
               code: "extract-origin-unreachable",
               severity: "error",
               location,
               message: `${connection.name} could not describe ${options.query ?? "the extract query"}: ${err instanceof Error ? err.message : String(err)}`,
               why: "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
               fix: [],
            },
         ],
      };
   }
   return judgeExtractColumns(described, ctx);
}
