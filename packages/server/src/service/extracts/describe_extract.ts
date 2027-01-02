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
 * {@link ORIGIN_DESCRIBERS} (Postgres, BigQuery, DuckDB, Snowflake, SQL Server,
 * MySQL, Databricks, Trino): it reads the
 * origin's types, and {@link judgeExtractColumns} judges them the same for
 * every dialect. A `publisher` proxy is described by its remote
 * (`proxy_describe.ts`). MotherDuck and any other origin is refused with
 * `extract-origin-unsupported`, and an origin that cannot describe the
 * query with `extract-origin-unreachable`, so an extract never falls back
 * to Malloy's own types.
 *
 * The one entry is {@link describeExtractColumns}. The extract binder hands
 * it a compiled query's SQL through an inspection's metadata read
 * (`../model/compile_facts.ts`, `readMetadata`), which keeps the SQL inside it.
 */

import { inMetadataLane } from "../sessions/scope";
import type { Connection } from "@malloydata/malloy";
import type { OutputTypes } from "../inputs/capture";
import type { ExtractDescribeColumn } from "../model/ir/extract_query_shape";
import {
   connectionConfigOf,
   connectionTypeOf,
} from "../connections/connection_type";
import { sessionBrokerRefusal } from "../../errors";
import { redactSecrets } from "../../redaction";
import { packageLoadDeadlineEpochMs } from "../sessions/package_load_deadline";
import { markTurnedAway } from "./describe_turned_away";
import {
   BIGQUERY_CAST_TYPES,
   describeBigQueryColumns,
} from "./bigquery_describe";
import {
   DATABRICKS_CAST_TYPES,
   DATABRICKS_TEMPLATES,
   describeDatabricksColumns,
} from "./databricks_describe";
import { describeDuckdbColumns, DUCKDB_CAST_TYPES } from "./duckdb_describe";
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
import { describeMysqlColumns, MYSQL_CAST_TYPES } from "./mysql_describe";
import {
   describePostgresColumns,
   POSTGRES_CAST_TYPES,
} from "./postgres_describe";
import { describeTrinoColumns, TRINO_CAST_TYPES } from "./trino_describe";
import {
   describeSqlServerColumns,
   SQLSERVER_CAST_TYPES,
   UnnamedColumnsError,
} from "./sqlserver_describe";
import {
   describeThroughProxy,
   ProxyOriginRefused,
   proxyConfigOf,
   type RelayTable,
} from "./proxy_describe";
import {
   describeSnowflake,
   SNOWFLAKE_CAST_TYPES,
   SNOWFLAKE_TEMPLATES,
} from "./snowflake_describe";

export type { ExtractDescription } from "./extract_types";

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
const ORIGIN_DESCRIBERS: Readonly<Record<string, OriginDescriber>> = {
   postgres: {
      describe: describePostgresColumns,
      castTypes: POSTGRES_CAST_TYPES,
   },
   standardsql: {
      describe: describeBigQueryColumns,
      castTypes: BIGQUERY_CAST_TYPES,
   },
   duckdb: {
      describe: describeDuckdbColumns,
      castTypes: DUCKDB_CAST_TYPES,
   },
   snowflake: {
      describe: describeSnowflake,
      castTypes: SNOWFLAKE_CAST_TYPES,
      templates: SNOWFLAKE_TEMPLATES,
      comparisons: ["unsupported"],
   },
   sqlserver: {
      describe: describeSqlServerColumns,
      castTypes: SQLSERVER_CAST_TYPES,
   },
   mysql: { describe: describeMysqlColumns, castTypes: MYSQL_CAST_TYPES },
   databricks: {
      describe: describeDatabricksColumns,
      castTypes: DATABRICKS_CAST_TYPES,
      templates: DATABRICKS_TEMPLATES,
   },
   trino: { describe: describeTrinoColumns, castTypes: TRINO_CAST_TYPES },
};

/** What every describer writes and reports, together: what a proxy may relay. */
export function describerRelayTable(): RelayTable {
   const describers = Object.values(ORIGIN_DESCRIBERS);
   return {
      castTypes: Object.assign({}, ...describers.map((d) => d.castTypes)),
      templates: Object.assign({}, ...describers.map((d) => d.templates ?? {})),
      comparisons: [...new Set(describers.flatMap((d) => d.comparisons ?? []))],
   };
}

/**
 * Whether {@link describeOutputTypes} can describe a SELECT on a connection of
 * configured `type` and Malloy `dialect`; it needs no open connection. Behind a
 * `publisher` proxy it cannot, which describes only an extract.
 */
export const describesOutput = (
   type: string | undefined,
   dialect: string,
): boolean => type !== "publisher" && Object.hasOwn(ORIGIN_DESCRIBERS, dialect);

/**
 * The columns of `sql` as `connection`'s database types them, in its own
 * words, by the describe its extracts use, which runs nothing. `unsupported`:
 * it has none ({@link describesOutput}). `failed`: it did not answer this time.
 *
 * DuckDB describes a subquery of `sql`, as Malloy does: only there does it name
 * two columns of one name apart (`id`, `id_1`).
 */
export async function describeOutputTypes(
   connection: Connection,
   sql: string,
   timeoutMs = DEFAULT_DESCRIBE_TIMEOUT_MS,
): Promise<OutputTypes> {
   const dialect = connection.dialectName;
   const config = connectionConfigOf(connection) as
      | { type?: string }
      | undefined;
   if (!describesOutput(config?.type, dialect)) return { unsupported: true };
   const typed = (columns: readonly OriginColumn[]) =>
      columns.map(({ name, type }) => ({ name, nativeType: type.origin }));
   try {
      const columns = await describeAtOrigin(
         ORIGIN_DESCRIBERS[dialect],
         connection,
         dialect === "duckdb" ? `SELECT * FROM (\n${sql}\n)` : sql,
         new Map(),
         new DescribeDeadline(timeoutMs),
      );
      return { columns: typed(columns) };
   } catch (err) {
      if (err instanceof UnnamedColumnsError) {
         return { columns: typed(err.named), unnamed: err.positions };
      }
      return { failed: err instanceof Error ? err.message : String(err) };
   }
}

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
   /** What the query's IR says of each output column (`extractColumnShapes`). */
   readonly columns: readonly ExtractDescribeColumn[];
}

/** Where the extract is declared, and the text it acknowledges. */
interface DescribeExtractOptions {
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
   const unsupported = (why: string) =>
      refusal(
         "extract-origin-unsupported",
         options,
         `${connection.name} is a ${dialect} connection, which an extract cannot read from`,
         why,
      );
   const unreachable = (err: unknown) =>
      refusal(
         "extract-origin-unreachable",
         options,
         `${connection.name} could not describe ${options.target !== undefined ? targetText(options.target) : "the extract query"}: ${redactSecrets(err instanceof Error ? err.message : String(err))}`,
         "an extract's types and collations are read from its origin; it never falls back to Malloy's own types",
      );
   const deadline = new DescribeDeadline(
      options.timeoutMs ?? DEFAULT_DESCRIBE_TIMEOUT_MS,
   );
   if (proxyConfigOf(connection)) {
      try {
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
            describerRelayTable(),
         );
      } catch (err) {
         return err instanceof ProxyOriginRefused
            ? unsupported(PROXY_DUCKDB_UNSUPPORTED)
            : unreachable(err);
      }
   }
   if (connectionTypeOf(connection) === "motherduck") {
      return unsupported(MOTHERDUCK_UNSUPPORTED);
   }
   // Own entries only: a dialect named `constructor` is no describer.
   const describer = Object.hasOwn(ORIGIN_DESCRIBERS, dialect)
      ? ORIGIN_DESCRIBERS[dialect]
      : undefined;
   if (describer === undefined) {
      return unsupported(
         "an extract's columns are described from its origin, which this dialect cannot do yet",
      );
   }
   let described: OriginColumn[];
   try {
      described = await describeAtOrigin(
         describer,
         connection,
         query.sql,
         new Map(query.columns.map((c) => [c.name, c])),
         deadline,
      );
   } catch (err) {
      const answer = unreachable(err);
      if (sessionBrokerRefusal(err) !== undefined) {
         for (const f of answer.findings) markTurnedAway(f);
      }
      return answer;
   }
   return judgeExtractColumns(described, ctx);
}

/** The pause between describes the session broker turned away. */
const BROKER_RETRY_DELAY_MS = 1_000;

/**
 * `describer`'s answer for `sql`, within `first`. A describe this server's
 * session broker turned away says nothing of the origin: it is sent again
 * until the load's deadline (less one describe's bound), else its own bound,
 * and only then thrown.
 */
async function describeAtOrigin(
   describer: OriginDescriber,
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   first: DescribeDeadline,
): Promise<OriginColumn[]> {
   const bound = first.ms;
   const until = Math.max(
      Date.now() + bound,
      (packageLoadDeadlineEpochMs() ?? 0) - bound,
   );
   for (let attempt = first; ; ) {
      try {
         // A catalog read of the origin: on its catalog connection, never
         // a query or build session (docs/database-sessions.md §4).
         return await inMetadataLane("describe", () =>
            describer.describe(connection, sql, shapes, attempt),
         );
      } catch (err) {
         const left = until - Date.now() - BROKER_RETRY_DELAY_MS;
         if (sessionBrokerRefusal(err) === undefined || left <= 0) throw err;
         await new Promise((resolve) =>
            setTimeout(resolve, BROKER_RETRY_DELAY_MS),
         );
         attempt = new DescribeDeadline(Math.min(bound, left));
      }
   }
}

/** A description that refuses the whole extract query with one finding, which no edit fixes. */
function refusal(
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
