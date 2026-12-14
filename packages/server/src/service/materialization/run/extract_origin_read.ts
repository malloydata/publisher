// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How an extract's rows are read from its origin, beyond the passthrough's
 * own conversion: which origins a build reads ({@link ORIGIN_BUILDS}), and
 * each origin's exact read ({@link originReadFor}), the SQL it runs, the
 * check columns it adds, and the findings those checks fail the build with
 * before anything commits ({@link refuseOnFindings}).
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../../api";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import { DUCKDB } from "../../dialects/duckdb";
import { MYSQL } from "../../dialects/mysql";
import { POSTGRES } from "../../dialects/postgres";
import { DATABRICKS } from "../../dialects/databricks";
import { SNOWFLAKE } from "../../dialects/snowflake";
import { SQLSERVER } from "../../dialects/sqlserver";
import { TRINO } from "../../dialects/trino";
import { quoteIdentifier } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import type {
   ExtractColumn,
   PlannedExtract,
} from "../domain/extract_generation";
import { extractTargetFormOf } from "../domain/extract_generation";
import { PASSTHROUGH_SOURCE_TYPES } from "../domain/source_connection_type";
import { subselectFor } from "../subselect";
import { resultRows } from "./build_read_cost";
import { databricksOriginRead } from "./databricks_origin_read";
import { duckdbOriginRead } from "./duckdb_origin_read";
import { mysqlOriginRead } from "./mysql_origin_read";
import { snowflakeOriginRead } from "./snowflake_origin_read";
import {
   ExtractBuildFindingError,
   ExtractBuildRefusedError,
} from "./extract_build_errors";
import { sqlserverOriginRead } from "./sqlserver_origin_read";
import { trinoOriginRead } from "./trino_origin_read";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/** The origin types whose rows a build reads: the passthrough warehouses. */
export const ORIGIN_BUILDS: ReadonlySet<string> = new Set(
   PASSTHROUGH_SOURCE_TYPES,
);

/** The prefix of every column a build's read adds beside the query's own. */
const RESERVED_PREFIX = "__publisher_";

/**
 * Throws, not retryable, when an output column of the extract is named
 * like a column a build's read adds (its checks and witnesses, a staged
 * read's total: all `__publisher_…`), which it would meet.
 */
export function refuseReservedOutputs(names: Iterable<string>): void {
   for (const name of names) {
      if (name.toLowerCase().startsWith(RESERVED_PREFIX)) {
         throw new ExtractBuildRefusedError(
            `its query outputs ${name}, a name the build's read reserves for the columns it adds (${RESERVED_PREFIX}…): give the output another name`,
         );
      }
   }
}

/**
 * The origin types a build reads through their Malloy connection and stages
 * (extract_staged_build.ts): those with no passthrough.
 */
export const STAGED_ORIGINS: ReadonlySet<string> = new Set([
   DUCKDB.type,
   SQLSERVER.type,
   DATABRICKS.type,
   TRINO.type,
]);

/**
 * The passthrough origin types whose read is built from the query's columns
 * as the origin describes them at build, each cast to its described type.
 */
export const DESCRIBED_PASSTHROUGHS: ReadonlySet<string> = new Set([
   SNOWFLAKE.type,
   MYSQL.type,
]);

/**
 * How one origin's rows are read exactly: the SQL the origin runs around a
 * query, which may add check columns the build reads and drops, and the
 * findings a row of those checks' first values fails the build with.
 */
export interface ExtractOriginRead {
   /**
    * The SQL the origin runs for `sql`, the extract's SQL as planned or its
    * delta (bounded on the planned SQL, so a bound compares the origin's
    * own types, never a read's rendering): its columns and any check column.
    */
   wrap(sql: string): string;
   /**
    * The check columns `wrap` adds, each an integer: 0 on a row holding a
    * value the copy cannot hold, 1 (or NULL) otherwise. Any other value
    * fails the build. Read, then left out of the copy.
    */
   readonly checks: readonly string[];
   /**
    * For a check, the column `wrap` adds that holds the flagged value's text
    * on a row the check flags (its finding names the value). Left out of the
    * copy too.
    */
   readonly witnesses?: Readonly<Record<string, string>>;
   /**
    * The findings the build fails with, from each check's least value (0
    * when any row is flagged; NULL when none was read) and, by its column
    * name, each witness's value on a flagged row.
    */
   findings(row: Record<string, unknown>): ExtractFinding[];
   /**
    * The DuckDB SELECT over what a passthrough delivered (`relation`) that
    * the build stores, checks and witnesses kept; absent, the rows as
    * delivered.
    */
   select?(relation: string): string;
}

/** Every column `read` adds beside the extract's own: its checks and witnesses. */
export function addedColumns(read: ExtractOriginRead): string[] {
   return [...read.checks, ...Object.values(read.witnesses ?? {})];
}

/**
 * Each origin type's exact read of an extract's SQL, where it has one:
 * given the plan's extract and, for a staged read, its columns as the
 * origin describes them at build (each with its `originType`), which a
 * check over a nested type reads.
 */
export type ExtractOriginReads = ReadonlyMap<
   string,
   (
      planned: PlannedExtract,
      described?: readonly ExtractDescribedColumn[],
   ) => ExtractOriginRead
>;

/** The read of an origin with no exact read of its own: the SQL as it is. */
export function plainRead(): ExtractOriginRead {
   return { wrap: (sql) => sql, checks: [], findings: () => [] };
}

/**
 * Postgres's read: the extract's SQL, plus a check column per numeric
 * output column that is 0 on a row holding NaN in a Postgres `numeric`,
 * which the copy's DECIMAL cannot hold (the passthrough would store it as
 * 0): the build fails `extract-precision-lost` before it commits. A
 * `double precision` NaN is held by the copy's DOUBLE, and passes.
 */
function postgresOriginRead(planned: PlannedExtract): ExtractOriginRead {
   // A number column, and an array of numbers: each may be a numeric.
   const watched = planned.columns.filter(
      (c) =>
         c.type === "number" ||
         (c.type === "array" && c.elementType === "number"),
   );
   if (watched.length === 0) return plainRead();
   // By position: an identifier is cut at 63 bytes, so a check named after
   // its column could be cut, or meet another's.
   const checkOf = (i: number) => `__publisher_nan_${i}`;
   const q = (name: string) => quoteIdentifier(name, POSTGRES.type);
   // Whether a NaN value may not be held: true unless its type is proven a
   // float at bottom (a float4 or float8, a domain over one followed to its
   // base type, or an array of either followed to its element type). A
   // chain not resolved within its depth fails closed.
   const notFloatAtBottom = (col: string) =>
      `(WITH RECURSIVE __t(oid, typtype, typbasetype, typelem, typcategory, depth) AS (` +
      `SELECT oid, typtype, typbasetype, typelem, typcategory, 0 FROM pg_catalog.pg_type WHERE oid = pg_typeof(${col}) ` +
      `UNION ALL SELECT p.oid, p.typtype, p.typbasetype, p.typelem, p.typcategory, __t.depth + 1 FROM pg_catalog.pg_type p JOIN __t ` +
      `ON p.oid = CASE WHEN __t.typtype = 'd' THEN __t.typbasetype WHEN __t.typcategory = 'A' THEN __t.typelem END WHERE __t.depth < 8) ` +
      `SELECT NOT coalesce(bool_or(oid IN ('pg_catalog.float4'::regtype, 'pg_catalog.float8'::regtype)), false) FROM __t)`;
   // CASE evaluates in order: the type is read only for a NaN value (a
   // double's NaN equals a numeric's, so the type decides).
   const nanCheck = (c: ExtractColumn) => {
      const col = `__o.${q(c.name)}`;
      const nan =
         c.type === "array"
            ? `'NaN'::numeric = ANY(${col})`
            : `${col} = 'NaN'::numeric`;
      return `CASE WHEN ${nan} THEN CASE WHEN ${notFloatAtBottom(col)} THEN 0 ELSE 1 END ELSE 1 END`;
   };
   const wrap = (sql: string) => {
      const nested = subselectFor(planned.originDialect)(sql, "__o");
      return `${nested.with}SELECT __o.*, ${watched
         .map((c, i) => `${nanCheck(c)} AS ${q(checkOf(i))}`)
         .join(", ")} ${nested.from}`;
   };
   const label = planned.label ?? planned.queryName;
   return {
      wrap,
      checks: watched.map((_, i) => checkOf(i)),
      findings: (row) =>
         watched
            // min() of an empty read is NULL: no row, no NaN.
            .filter((_, i) => {
               const v = row[checkOf(i)];
               return v !== null && v !== undefined && Number(v) === 0;
            })
            .map((c) => ({
               code: "extract-precision-lost",
               severity: "error",
               location: {
                  file: planned.modelPath,
                  line: planned.line,
                  ...extractTargetFormOf(planned),
               },
               message: `${label}.${c.name} holds NaN on ${planned.originConnection}, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN`,
               why: "an extract must hold every value exactly, and a DECIMAL holds no NaN",
               fix: [],
            })),
   };
}

/** The exact reads production builds use, by origin connection type. */
const ORIGIN_READS: ExtractOriginReads = new Map([
   [POSTGRES.type, postgresOriginRead],
   [DUCKDB.type, duckdbOriginRead],
   [SNOWFLAKE.type, snowflakeOriginRead],
   [SQLSERVER.type, sqlserverOriginRead],
   [MYSQL.type, mysqlOriginRead],
   [DATABRICKS.type, databricksOriginRead],
   [TRINO.type, trinoOriginRead],
]);

/**
 * `planned`'s read from an origin of connection type `type`: its exact read
 * (`reads`, production's by default), given its `described` columns when a
 * staged read described them, or its SQL as it is.
 */
export function originReadFor(
   type: string,
   planned: PlannedExtract,
   reads: ExtractOriginReads = ORIGIN_READS,
   described?: readonly ExtractDescribedColumn[],
): ExtractOriginRead {
   return reads.get(type)?.(planned, described) ?? plainRead();
}

/**
 * Fail the build with the first finding `read`'s checks raise over the rows
 * of `relation` (the table being written, or a delta's stage), in the
 * transaction that writes them, so nothing of it commits.
 */
export async function refuseOnFindings(
   session: DuckDBConnection,
   relation: string,
   read: ExtractOriginRead,
): Promise<void> {
   if (read.checks.length === 0) return;
   const q = (name: string) => quoteIdentifier(name, STORAGE_DIALECT);
   const reads = read.checks.flatMap((c, i) => {
      const witness = read.witnesses?.[c];
      return [
         `min(CAST(${q(c)} AS BIGINT)) AS ${q(c)}`,
         `bool_and(${q(c)} IS NULL OR CAST(${q(c)} AS BIGINT) IN (0, 1)) AS ${q(`__publisher_valid_${i}`)}`,
         ...(witness
            ? [
                 `min(${q(witness)}) FILTER (WHERE CAST(${q(c)} AS BIGINT) = 0) AS ${q(witness)}`,
              ]
            : []),
      ];
   });
   const [row] = resultRows(
      await session.runSQL(`SELECT ${reads.join(", ")} FROM ${relation}`, {
         rowLimit: 1,
      }),
   );
   read.checks.forEach((c, i) => {
      if (row?.[`__publisher_valid_${i}`] === false) {
         throw new ExtractBuildRefusedError(
            `its origin read's check ${c} holds a value other than 0 and 1`,
         );
      }
   });
   const [finding] = read.findings(row ?? {});
   if (finding) throw new ExtractBuildFindingError(finding);
}
