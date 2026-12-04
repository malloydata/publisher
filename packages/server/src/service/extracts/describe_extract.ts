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
 * Each dialect that describes is one {@link OriginDescriber} in
 * {@link ORIGIN_DESCRIBERS} (Postgres, BigQuery, Snowflake): it reads the origin's
 * types, and {@link judgeExtractColumns} judges them the same for every
 * dialect. Any other origin is refused with `extract-origin-unsupported`,
 * and an origin that cannot describe the query with
 * `extract-origin-unreachable`, so an extract never falls back to Malloy's
 * own types.
 *
 * The one entry is {@link describeExtractColumns}; {@link extractQueryOf}
 * reads what it needs from a compiled query.
 */

import type { Connection } from "@malloydata/malloy";
import {
   type ExtractDescribeColumn,
   extractColumnShapes,
} from "../governance/ir/extract_query_shape";
import {
   BIGQUERY_CAST_TYPES,
   describeBigQueryColumns,
} from "./bigquery_describe";
import {
   DEFAULT_DESCRIBE_TIMEOUT_MS,
   DescribeDeadline,
} from "./describe_timeout";
import {
   type ExtractFindingCode,
   type ExtractTarget,
   targetFields,
   targetText,
} from "./extract_findings";
import {
   type CastFamily,
   type ExtractDescription,
   judgeExtractColumns,
   type OriginColumn,
} from "./extract_types";
import {
   describePostgresColumns,
   POSTGRES_CAST_TYPES,
} from "./postgres_describe";
import {
   describeSnowflake,
   SNOWFLAKE_CAST_TYPES,
   SNOWFLAKE_TEMPLATES,
} from "./snowflake_describe";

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

/** How one dialect's origin describes an extract query's columns. */
export interface OriginDescriber {
   /**
    * Each output column of `sql` (Malloy's compiled SQL for the origin) as
    * the origin types it, every call within `deadline`; `shapes` are the
    * query's IR, by output name. Throws when the origin cannot describe it.
    */
   describe(
      connection: Connection,
      sql: string,
      shapes: ReadonlyMap<string, ExtractDescribeColumn>,
      deadline: DescribeDeadline,
   ): Promise<OriginColumn[]>;
   /**
    * The type of every cast its fixes write (`::"<type>"`), by what it does
    * to the value; `p` and `s` stand for a precision and scale.
    */
   readonly castTypes: Readonly<Record<string, CastFamily>>;
   /**
    * Every Malloy expression its fixes write in place of a cast, `{}`
    * standing for the column (`st_aswkt!string({})`), by what it does to the
    * value.
    */
   readonly templates?: Readonly<Record<string, CastFamily>>;
   /**
    * The text comparisons it reports beyond `bytewise`, `order`, `equality`
    * and `unknown`: `unsupported`, which it reports as
    * `extract-collation-unsupported`.
    */
   readonly comparisons?: readonly "unsupported"[];
}

/** Each dialect that describes, by Malloy's dialect name. */
export const ORIGIN_DESCRIBERS: Readonly<Record<string, OriginDescriber>> = {
   postgres: {
      describe: describePostgresColumns,
      castTypes: POSTGRES_CAST_TYPES,
   },
   standardsql: {
      describe: describeBigQueryColumns,
      castTypes: BIGQUERY_CAST_TYPES,
   },
   snowflake: {
      describe: describeSnowflake,
      castTypes: SNOWFLAKE_CAST_TYPES,
      templates: SNOWFLAKE_TEMPLATES,
      comparisons: ["unsupported"],
   },
};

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
   const dialect = connection.dialectName;
   // Own entries only: a dialect named `constructor` is no describer.
   const describer = Object.hasOwn(ORIGIN_DESCRIBERS, dialect)
      ? ORIGIN_DESCRIBERS[dialect]
      : undefined;
   if (describer === undefined) {
      return refusal(
         "extract-origin-unsupported",
         options,
         `${connection.name} is a ${dialect} connection, which an extract cannot read from`,
         "an extract's columns are described from its origin, which this dialect cannot do yet",
      );
   }
   const deadline = new DescribeDeadline(
      options.timeoutMs ?? DEFAULT_DESCRIBE_TIMEOUT_MS,
   );
   let described: OriginColumn[];
   try {
      described = await describer.describe(
         connection,
         query.sql,
         new Map(query.columns.map((c) => [c.name, c])),
         deadline,
      );
   } catch (err) {
      return refusal(
         "extract-origin-unreachable",
         options,
         `${connection.name} could not describe ${options.target !== undefined ? targetText(options.target) : "the extract query"}: ${err instanceof Error ? err.message : String(err)}`,
         "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
      );
   }
   return judgeExtractColumns(described, ctx);
}

/** A description that refuses the whole extract query with one finding, which no edit fixes. */
export function refusal(
   code: ExtractFindingCode,
   at: { readonly file?: string; readonly target?: ExtractTarget },
   message: string,
   why: string,
): ExtractDescription {
   return {
      columns: [],
      notices: [],
      findings: [
         {
            code,
            severity: "error",
            location: {
               ...(at.file !== undefined ? { file: at.file } : {}),
               ...targetFields(at.target),
            },
            message,
            why,
            fix: [],
         },
      ],
   };
}
