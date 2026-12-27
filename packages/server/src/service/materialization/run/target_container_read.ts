// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a database table's container exists: the dataset or schema its
 * `name=` places it in ({@link readTargetContainers}, at plan;
 * {@link readTargetContainer}, one container, before a build writes
 * anything). No build creates a container (its owner does), so without this
 * a typo, or a dataset in another location, fails every build of the table
 * with the warehouse's own "not found".
 *
 * - BigQuery: the dataset's metadata (`dataset(id, {projectId}).getMetadata()`),
 *   in the project the container names, else the billing project, where the
 *   build's unqualified DDL lands (see {@link billingProject}). A dataset in
 *   another location than the connection declares reads `otherLocation`. A
 *   found dataset also names its default collation, when it sets one, and
 *   its location, which the plan also reads for the datasets a build reads
 *   (`cross_connection_location`).
 * - Postgres: `pg_namespace` (every schema, not only those the user holds a
 *   privilege on), in the connection's database.
 * - Snowflake: `information_schema.schemata`, of the database the container
 *   names, else the connection's.
 * - DuckDB: `duckdb_schemas()`, where a one-part container may also name an
 *   attached database, as `CREATE TABLE db.t` reads it.
 *
 * Names are compared as the build quotes them: exactly, except on DuckDB,
 * which resolves even a quoted identifier case-insensitively. Any other
 * dialect, and any shape this does not read (a Postgres container in another
 * database), is not checked. A read that fails, or outlives its timeout,
 * refuses nothing: it is logged, and the build finds out. Never throws.
 */

import { trackBackgroundWork } from "../../core/background_work";
import { runBounded } from "../domain/bounded_pool";
import type { RunSQLOptions } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { ConnectionPoolExhaustedError } from "../../../errors";
import { logger } from "../../../logger";
import { runAsInternalStatement } from "../../duckdb/duckdb_lockdown";
import {
   inMetadataLane,
   WAIT_DEADLINE_GRACE_MS,
   withSessionWaitDeadline,
   withStatementDeadline,
} from "../../sessions/scope";
import { capabilitiesOf } from "../domain/dialect";
import {
   type TargetContainer,
   type TargetContainerConnection,
   targetContainerKey,
   type TargetContainerReading,
   type TargetContainerReadings,
} from "../domain/target_containers";
import { doubledQuoteString, quoteIdentifier } from "../../core/quoting";

/** How long one container read may take: the upstream schema read's bound. */
const CONTAINER_READ_TIMEOUT_MS = 15_000;

/** Container reads in flight at once, across a plan's connections. */
const CONTAINER_READ_CONCURRENCY = 4;

/**
 * The reading of each of `containers`, by `targetContainerKey`: each read
 * once, a failed read (its connection included) read as `unread`.
 */
export async function readTargetContainers(args: {
   containers: readonly TargetContainer[];
   connection: (connectionName: string) => Promise<TargetContainerConnection>;
   /** Overrides the read's timeout (a test's). */
   timeoutMs?: number;
}): Promise<TargetContainerReadings> {
   const out: TargetContainerReadings = {};
   const distinct = new Map(
      args.containers.map((c) => [targetContainerKey(c), c]),
   );
   let started = 0;
   // Resolves as the last read starts: from then on no read needs a slot.
   let lastStarted!: () => void;
   const allStarted = new Promise<void>((r) => (lastStarted = r));
   const tasks = [...distinct].map(([key, target]) => async () => {
      started++;
      if (started === tasks.length) lastStarted();
      const { reading, settled } = await readHolding(
         () => args.connection(target.connectionName),
         target,
         { timeoutMs: args.timeoutMs },
      );
      out[key] = reading;
      // A read answered at its timeout may run on (a BigQuery getMetadata
      // takes no cancel): while reads are still to start, it keeps its slot
      // until it settles, so no more than CONTAINER_READ_CONCURRENCY run at
      // once. Once the last read has started, nothing waits for the slot,
      // so the batch answers as soon as every reading is known.
      await settled(allStarted);
   });
   await runBounded(tasks, CONTAINER_READ_CONCURRENCY);
   return out;
}

/** How {@link readTargetContainerOrUnread} reads one container. */
interface ContainerReadOptions {
   runOptions?: RunSQLOptions;
   timeoutMs?: number;
   /**
    * A build's precheck: the session broker refusing the read (no free
    * session) is thrown, so the build fails as retryable rather than
    * going on to its DDL as though the container were read.
    */
   throwPoolExhausted?: boolean;
}

/**
 * {@link readTargetContainer} under its timeout, a read that fails (its
 * connection included) logged and read as `unread`. Never throws.
 */
export async function readTargetContainerOrUnread(
   connection: () => Promise<TargetContainerConnection>,
   target: TargetContainer,
   options: ContainerReadOptions = {},
): Promise<TargetContainerReading> {
   return (await readHolding(connection, target, options)).reading;
}

/**
 * {@link readTargetContainerOrUnread}'s reading, and when the read itself
 * settles: at once, unless it was answered at its timeout and runs on.
 */
async function readHolding(
   connection: () => Promise<TargetContainerConnection>,
   target: TargetContainer,
   options: ContainerReadOptions,
): Promise<{
   reading: TargetContainerReading;
   /** When the read settles, or `stop` resolves first. */
   settled: (stop?: Promise<void>) => Promise<void>;
}> {
   const timeoutMs = options.timeoutMs ?? CONTAINER_READ_TIMEOUT_MS;
   const startedAt = performance.now();
   let read: Promise<TargetContainerReading> | undefined;
   try {
      // Counted for the memory governor until the read itself settles. At
      // the timeout, its statement on a brokered session is cancelled.
      const reading = await withTimeout(
         () =>
            (read = trackBackgroundWork(async () =>
               readTargetContainer(
                  await connection(),
                  target.container,
                  options.runOptions,
               ),
            )),
         timeoutMs,
      );
      return { reading, settled: () => Promise.resolve() };
   } catch (err) {
      if (options.throwPoolExhausted) {
         if (err instanceof ConnectionPoolExhaustedError) throw err;
         // Timed out still queued for a session: the pool was full too.
         if (err instanceof ContainerReadTimeout && err.waitingForSession) {
            throw new ConnectionPoolExhaustedError(
               `Connection '${target.connectionName}' has no free database session for its metadata lane: none came free within ${timeoutMs / 1000} s, so the build's container check could not run.`,
            );
         }
      }
      logger.warn(
         "A table's container could not be read; nothing is refused or stopped for it",
         { connectionName: target.connectionName, code: errorCodeOf(err) },
      );
      return {
         reading: { unread: true },
         settled: (stop) =>
            settledWithin(
               read,
               startedAt,
               timeoutMs,
               target.connectionName,
               stop,
            ),
      };
   }
}

/**
 * When `read` settles, or `stop` resolves (nothing waits for the slot any
 * more), or, with a warning, twice `timeoutMs` after it started if neither
 * has: a read on a dead connection must not keep its slot for good.
 */
function settledWithin(
   read: Promise<unknown> | undefined,
   startedAt: number,
   timeoutMs: number,
   connectionName: string,
   stop?: Promise<void>,
): Promise<void> {
   if (read === undefined) return Promise.resolve();
   const boundMs = 2 * timeoutMs;
   return new Promise<void>((resolve) => {
      const done = () => {
         clearTimeout(backstop);
         resolve();
      };
      const backstop = setTimeout(
         () => {
            logger.warn(
               "Releasing a container read's slot though its read has not settled: it may still be running in the database",
               {
                  connectionName,
                  boundMs,
                  elapsedMs: Math.round(performance.now() - startedAt),
               },
            );
            resolve();
         },
         Math.max(0, startedAt + boundMs - performance.now()),
      );
      // Never hold up graceful shutdown for the backstop alone.
      backstop.unref?.();
      read.then(done, done);
      void stop?.then(done);
   });
}

/**
 * Whether `connection` holds `container` (see the file comment). Throws when
 * the read itself fails; a dialect or shape it does not read is `unread`.
 */
export async function readTargetContainer(
   connection: TargetContainerConnection,
   container: string,
   runOptions?: RunSQLOptions,
): Promise<TargetContainerReading> {
   const parts = container.split(".").map(unquoted);
   if (parts.some((p) => p === "")) return { unread: true };
   const literal = doubledQuoteString;
   switch (capabilitiesOf(connection.dialectName).containerCatalog) {
      case "dataset":
         return readBigQueryDataset(connection, container);
      case "pg_namespace": {
         if (parts.length > 2) return { unread: true };
         const [database, schema] =
            parts.length === 2 ? parts : [undefined, parts[0]];
         const row = await countRow(
            connection,
            // Wrapped in row_to_json: Malloy's Postgres runSQL returns each
            // row's `row` column, as warehouse_sql.ts's catalog reads are.
            `SELECT row_to_json(p) AS "row" FROM (SELECT current_database() AS db, (SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname = ${literal(schema)}) AS n) AS p`,
            runOptions,
         );
         // A container in another database is not one this connection
         // writes to, and not this read's to judge.
         if (
            row === undefined ||
            (database !== undefined && String(row.db) !== database)
         ) {
            return { unread: true };
         }
         return answer(row);
      }
      case "schemata": {
         if (parts.length > 2) return { unread: true };
         const [database, schema] =
            parts.length === 2 ? parts : [undefined, parts[0]];
         const catalog =
            database === undefined
               ? "information_schema"
               : `${quoteIdentifier(database, connection.dialectName)}.information_schema`;
         return answer(
            await countRow(
               connection,
               `SELECT COUNT(*) AS n FROM ${catalog}.schemata WHERE schema_name = ${literal(schema)}`,
               runOptions,
            ),
         );
      }
      case "duckdb_schemas": {
         if (parts.length > 2) return { unread: true };
         const where =
            parts.length === 2
               ? `lower(database_name) = lower(${literal(parts[0])}) AND lower(schema_name) = lower(${literal(parts[1])})`
               : `(database_name = current_database() AND lower(schema_name) = lower(${literal(parts[0])})) OR lower(database_name) = lower(${literal(parts[0])})`;
         const sql = `SELECT COUNT(*) AS n FROM duckdb_schemas() WHERE ${where}`;
         return answer(
            await runAsInternalStatement(sql, () =>
               countRow(connection, sql, runOptions),
            ),
         );
      }
      default:
         return { unread: true };
   }
}

/** The BigQuery client fields a dataset read needs (private on the connection). */
interface BigQueryInternals {
   bigQuery?: {
      dataset(
         id: string,
         options?: { projectId?: string },
      ): {
         getMetadata(): Promise<
            [{ location?: unknown; defaultCollation?: unknown }, ...unknown[]]
         >;
      };
      projectId?: unknown;
   };
   billingProjectId?: unknown;
   location?: unknown;
}

/**
 * The project an unqualified dataset resolves to in the build's DDL: the
 * billing project. The connection's `projectId` (its configured default
 * project, else billing) is not it: db-bigquery runs every statement through
 * `createQueryJob` with no `projectId` and no `defaultDataset`, so the job
 * runs in the client's own project, and `CREATE TABLE ds.t` lands there.
 * The recorded `billingProjectId` first (the client's own field is swapped
 * while db-bigquery reads a table's schema), then the client's; undefined
 * while it is still the client library's unresolved placeholder.
 */
function billingProject(internals: BigQueryInternals): string | undefined {
   for (const p of [
      internals.billingProjectId,
      internals.bigQuery?.projectId,
   ]) {
      if (typeof p === "string" && p !== "" && !p.includes("{{")) return p;
   }
   return undefined;
}

/**
 * A BigQuery dataset's existence and location. The container is a dataset,
 * read in the billing project ({@link billingProject}), or a project and
 * dataset split on the last dot, so a `domain.com:proj` project id survives.
 */
async function readBigQueryDataset(
   connection: TargetContainerConnection,
   container: string,
): Promise<TargetContainerReading> {
   const internals = connection as unknown as BigQueryInternals;
   const client = internals.bigQuery;
   if (!client || typeof client.dataset !== "function") {
      return { unread: true };
   }
   const lastDot = container.lastIndexOf(".");
   const dataset = unquoted(container.slice(lastDot + 1));
   const named = lastDot > 0 ? unquoted(container.slice(0, lastDot)) : "";
   const project = named !== "" ? named : billingProject(internals);
   let metadata: { location?: unknown; defaultCollation?: unknown };
   try {
      [metadata] = await client
         .dataset(dataset, project !== undefined ? { projectId: project } : {})
         .getMetadata();
   } catch (err) {
      if (isNotFound(err)) {
         // Read again: the request resolves a placeholder billing project.
         const read = project ?? billingProject(internals);
         return {
            notFound: true,
            ...(named === "" && read !== undefined ? { project: read } : {}),
         };
      }
      throw err;
   }
   const expected =
      typeof internals.location === "string" ? internals.location : "";
   const location =
      typeof metadata?.location === "string" ? metadata.location : "";
   if (
      expected !== "" &&
      location !== "" &&
      expected.toLowerCase() !== location.toLowerCase()
   ) {
      return { otherLocation: { location, expected } };
   }
   const defaultCollation = metadata?.defaultCollation;
   return {
      found: true,
      ...(typeof defaultCollation === "string" && defaultCollation !== ""
         ? { defaultCollation }
         : {}),
      ...(location !== "" ? { location } : {}),
   };
}

/** Whether a Google API error says the resource does not exist. */
function isNotFound(err: unknown): boolean {
   const e = err as { code?: unknown; errors?: unknown };
   if (e?.code === 404) return true;
   return (
      Array.isArray(e?.errors) &&
      e.errors.some((x) => (x as { reason?: unknown })?.reason === "notFound")
   );
}

/**
 * The one row of a count query (`n`, the containers found), its column read
 * whatever case the warehouse spells it in; undefined when no row came back.
 */
async function countRow(
   connection: TargetContainerConnection,
   sql: string,
   runOptions: RunSQLOptions | undefined,
): Promise<Record<string, unknown> | undefined> {
   const result = await connection.runSQL(sql, {
      ...runOptions,
      rowLimit: 1,
   });
   const row = (result.rows ?? [])[0] as Record<string, unknown> | undefined;
   if (row === undefined) return undefined;
   return Object.fromEntries(
      Object.entries(row).map(([k, v]) => [k.toLowerCase(), v]),
   );
}

/**
 * A count row's reading: a count of none is `notFound`, of any `found`,
 * anything unreadable (no row, no count) `unread`.
 */
function answer(
   row: Record<string, unknown> | undefined,
): TargetContainerReading {
   const n = row === undefined ? NaN : Number(row.n);
   if (!Number.isFinite(n)) return { unread: true };
   return n > 0 ? { found: true } : { notFound: true };
}

/** A name segment without the quotes a `name=` may carry around it. */
function unquoted(segment: string): string {
   const s = segment.trim();
   return /^(`.*`|".*")$/.test(s) ? s.slice(1, -1) : s;
}

/** A read that outlived its bound. */
class ContainerReadTimeout extends Error {
   constructor(
      ms: number,
      /** Still waiting for a session of this server's own: the pool was full, not the database slow. */
      readonly waitingForSession = false,
   ) {
      super(`the container read timed out after ${ms}ms`);
      this.name = "ContainerReadTimeout";
   }
}

/**
 * `read`, in the `metadata` lane, or a {@link ContainerReadTimeout} after
 * `ms`, at which a statement on a brokered session is cancelled on the
 * database.
 */
function withTimeout<T>(read: () => Promise<T>, ms: number): Promise<T> {
   return withStatementDeadline(
      ms,
      () =>
         withSessionWaitDeadline(
            ms,
            () => inMetadataLane("container", read),
            WAIT_DEADLINE_GRACE_MS,
         ),
      (waitingForSession) => new ContainerReadTimeout(ms, waitingForSession),
   );
}
