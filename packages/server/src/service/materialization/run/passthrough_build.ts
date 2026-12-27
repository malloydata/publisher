// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each passthrough source type's part in an extract build, keyed by the
 * source connection's configured type ({@link FederatedSourceType}), never by
 * Malloy's dialect: how a read is prepared and, where it can be, labelled;
 * what a session needs before the read and after the build; what a read
 * cost; how a cancelled build's warehouse jobs are cancelled; which columns
 * are read and stored as the warehouse holds them. The engines' own
 * modules (passthrough/) implement them; the build session and incremental
 * storage read them here, and never branch on a source type themselves.
 *
 * Looked up with `Object.hasOwn`, so a type string that names an
 * `Object.prototype` member is no entry; a caller keeps what it did for a
 * type with no entry.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../../api";
import type { FederatedSourceType } from "../../connections/types";
import type { QueryMetadata } from "../../connections/query_metadata";
import type { BuildReadCost } from "./build_read_cost";
import {
   postgresNumericColumns,
   recastPostgresNumerics,
} from "./passthrough/postgres";
import {
   clearSnowflakeSessionTag,
   snowflakeReadCostAfterBuild,
   tagSnowflakeSession,
} from "./passthrough/snowflake";
import {
   detachBigQuerySource,
   prepareBigQueryRead,
   splitBigQueryRead,
   trackBigQueryBuildJobs,
   type BigQueryJobListerFactory,
} from "./passthrough/bigquery";

type ApiConnection = components["schemas"]["Connection"];

/**
 * What the CTAS reads from, plus the warehouse's id for the read when its shape
 * yields one. `jobId` lets a build's cost be recovered by exact key rather than
 * by matching query text.
 */
export interface PassthroughRead {
   /** The SELECT the CTAS wraps. */
   selectSQL: string;
   /** The warehouse's id for the read, null when this shape does not produce one. */
   jobId: string | null;
   /**
    * What the read cost, when the shape that issued it also reported it. Read
    * from the same job record that located the result table: a script's child
    * job is reachable only through its parent, so no later lookup can find it.
    */
   cost: BuildReadCost | null;
}

/** Test seams a passthrough build reads; production passes none. */
export interface PassthroughDeps {
   /** The BigQuery jobs API a cancelled build cancels its reads through. */
   bigQueryJobs?: BigQueryJobListerFactory;
   /** The Postgres column-type read a build stores exact numerics by. */
   numericColumns?: typeof postgresNumericColumns;
}

/** One passthrough source type's part in a build. */
interface PassthroughBuild {
   /**
    * `sql` as this engine's read sends it, and the label a labelled read
    * applies; a label is returned only when the engine can issue the read
    * labelled ({@link splitRead}).
    */
   prepareRead(
      session: DuckDBConnection,
      handle: string,
      sql: string,
      queryMetadata?: QueryMetadata,
   ): Promise<{ sql: string; label?: string }>;
   /** The labelled read of a prepared `sql`, issued in its own shape. */
   splitRead?(
      session: DuckDBConnection,
      handle: string,
      sql: string,
      label: string,
   ): Promise<PassthroughRead>;
   /**
    * Set up the build session before the build reads (Snowflake's session
    * settings and query tag); may refuse the build.
    */
   beforeRead?(
      session: DuckDBConnection,
      handle: string,
      queryMetadata: QueryMetadata | undefined,
   ): Promise<void>;
   /**
    * What the build's read of `buildSQL` cost, asked after the read while the
    * session still holds the credentials, or null when it cannot be told; for
    * an engine whose read does not report its own cost.
    */
   readCost?(
      session: DuckDBConnection,
      handle: string,
      buildSQL: string,
      queryMetadata: QueryMetadata | undefined,
      connection: ApiConnection,
   ): Promise<BuildReadCost | null>;
   /** Undo what the session holds for the build before it is released. */
   release?(session: DuckDBConnection, handle: string): Promise<void>;
   /**
    * Run right after the CREATE that read the source, in its transaction,
    * once nothing more reads through `handle`: what the build reads of the
    * session's catalog after it (its column contract's `duckdb_tables()`)
    * then never reaches the source.
    */
   afterCreate?(session: DuckDBConnection, handle: string): Promise<void>;
   /**
    * Track the warehouse jobs the session's reads start, and cancel them when
    * `signal` aborts; the returned function stops tracking and waits for a
    * cancel in progress.
    */
   trackJobs?(
      session: DuckDBConnection,
      signal: AbortSignal | undefined,
      handle: string,
      connection: ApiConnection,
      deps: PassthroughDeps,
   ): () => Promise<void>;
   /**
    * The read of `buildSQL` that keeps exact a column the passthrough would
    * read inexactly (`readSQL`), the stage that stores each such column once
    * read, and each column as the session reads it; for a dialect whose
    * passthrough reads a numeric as DOUBLE (`passthroughNumericAsDouble`).
    */
   recastColumns?(
      session: DuckDBConnection,
      handle: string,
      buildSQL: string,
      sourceDialect: string,
      deps: PassthroughDeps,
   ): ReturnType<typeof recastPostgresNumerics>;
   /**
    * Whether a build describes its passthrough to keep a column whose
    * warehouse type the dialect declares `string` (a Postgres `bytea` or
    * `interval`), rather than cast it.
    */
   readonly keepsWarehouseTypes?: true;
}

/** A read sent as the build wrote it. */
async function readAsWritten(
   _session: DuckDBConnection,
   _handle: string,
   sql: string,
): Promise<{ sql: string; label?: string }> {
   return { sql };
}

/** Every passthrough source type's part in a build. */
const PASSTHROUGH_BUILDS: Readonly<
   Record<FederatedSourceType, PassthroughBuild>
> = Object.freeze({
   // A billed job the session's interrupt does not stop: marked, labelled
   // through the split, and cancelled in BigQuery.
   bigquery: {
      prepareRead: prepareBigQueryRead,
      splitRead: splitBigQueryRead,
      afterCreate: detachBigQuerySource,
      trackJobs: (session, signal, handle, connection, deps) =>
         trackBigQueryBuildJobs(
            session,
            signal,
            handle,
            connection,
            deps.bigQueryJobs,
         ),
   },
   // ONE session across the passthrough's calls, so a session tag reaches
   // the read, and its cost is read back from the session's history.
   snowflake: {
      prepareRead: readAsWritten,
      beforeRead: tagSnowflakeSession,
      readCost: snowflakeReadCostAfterBuild,
      release: clearSnowflakeSessionTag,
   },
   // Its numerics, and a column its dialect declares `string`, kept as the
   // warehouse holds them.
   postgres: {
      prepareRead: readAsWritten,
      recastColumns: (session, handle, buildSQL, sourceDialect, deps) =>
         recastPostgresNumerics(
            session,
            handle,
            buildSQL,
            sourceDialect,
            deps.numericColumns,
         ),
      keepsWarehouseTypes: true,
   },
   // An extract origin only: read as written.
   mysql: {
      prepareRead: readAsWritten,
   },
});

/** The build part of passthrough source type `type`, or undefined for any other value. */
export function passthroughBuildOf(
   type: unknown,
): PassthroughBuild | undefined {
   return typeof type === "string" && Object.hasOwn(PASSTHROUGH_BUILDS, type)
      ? PASSTHROUGH_BUILDS[type as FederatedSourceType]
      : undefined;
}
