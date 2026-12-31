// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Cancel the warehouse statements a dead process left running for a run,
 * found by what its target recorded before each statement started
 * (target_checkpoints.ts): the run's tag (`publisher_run`, a BigQuery job
 * label and a Snowflake `QUERY_TAG` property), and on Postgres the backend
 * (`pid` with `backend_start`) and the build session's `application_name`.
 *
 * {@link cancelOrphanedStatements} answers whether none is left running:
 * only then may a staging table the statement writes be dropped. A dialect
 * this cannot ask, a read that fails, or a statement still running after the
 * cancel answers false, and the staging name stays owed.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { bigQueryReasonOf, errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { applicationName } from "../../sessions/postgres_sessions";
import type {
   Materialization,
   StatementHandles,
} from "../../../storage/DatabaseInterface";
import { PUBLISHER_RUN_PROPERTY } from "./build_query_tag";
import { capabilitiesOf, type DialectRow } from "../domain/dialect";
import { inMetadataLane } from "../../sessions/scope";
import { probeSelect } from "./warehouse_sql";

/** The most statements of one run a read lists: far more than a run sends at once. */
const ORPHAN_ROW_LIMIT = 1000;

/** How often, and how many times, a cancel is checked before it counts as unconfirmed. */
const CONFIRM_TRIES = 10;
const CONFIRM_INTERVAL_MS = 500;

/**
 * How far back, by BigQuery's own clock, a job that has not finished can have
 * been created: a query runs for up to 6 hours, 18 with BigQuery's own
 * retries, so 7 days leaves days for one that waits in a queue.
 */
const BIGQUERY_JOB_WINDOW_DAYS = 7;

/**
 * How long before its run's recorded time a statement is looked for: more
 * than this server's clock, or a stored time read in another time zone, is
 * off from BigQuery's.
 */
const RUN_START_MARGIN_MS = 24 * 60 * 60 * 1000;

/** An interrupted run, as its statements are looked for. */
type InterruptedRun = Pick<Materialization, "id" | "createdAt" | "startedAt">;

type Run = (sql: string) => Promise<Record<string, unknown>[]>;

/** A SQL string literal: the value with its single quotes doubled. */
function literal(value: string): string {
   return `'${value.replace(/'/g, "''")}'`;
}

/** A column of a result row, whatever case the driver reports it in. */
function column(row: Record<string, unknown>, name: string): unknown {
   const key = Object.keys(row).find((k) => k.toLowerCase() === name);
   return key === undefined ? undefined : row[key];
}

/**
 * The `creation_time` filter of a BigQuery job lookup. The view keeps 180 days
 * of the project's jobs, partitioned by that column, and a read without the
 * filter scans them all: slow, billed, and refused under a connection's
 * `maximumBytesBilled`. Each bound is the bare column against a constant, so
 * BigQuery prunes on it, and neither leaves out a job that can still run:
 * none is older than the fixed window, and none of the run's was created
 * before the run. A run whose time cannot be read has the window alone.
 */
function bigQueryCreatedSince(run: InterruptedRun): string {
   const window = `creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${BIGQUERY_JOB_WINDOW_DAYS} DAY)`;
   const times = [run.createdAt, run.startedAt]
      .map((t) => t?.getTime())
      .filter((t): t is number => t !== undefined && Number.isFinite(t));
   if (times.length === 0) return window;
   const since = new Date(Math.min(...times) - RUN_START_MARGIN_MS);
   return `${window} AND creation_time >= TIMESTAMP ${literal(since.toISOString())}`;
}

/** A Postgres backend a target recorded (`backend`, target_checkpoints.ts). */
interface RecordedBackend {
   pid: number;
   backendStart: string;
}

function recordedBackend(
   handles: StatementHandles,
): RecordedBackend | undefined {
   const pg = handles.backend as
      | { pid?: unknown; backendStart?: unknown }
      | undefined;
   return typeof pg?.pid === "number" && typeof pg.backendStart === "string"
      ? { pid: pg.pid, backendStart: pg.backendStart }
      : undefined;
}

/**
 * Per dialect: the statements still running for `run` (`list`, each
 * row naming one), the cancel of one (`cancel`), and the key a row names it
 * by. Undefined for a dialect whose statements cannot be found.
 */
function orphanQueries(
   lookup: DialectRow["orphanStatements"],
   run: InterruptedRun,
   handles: StatementHandles,
   connection: MalloyConnection,
):
   | { list: string; cancel: (row: Record<string, unknown>) => string }
   | undefined {
   const runId = run.id;
   switch (lookup) {
      case "backend": {
         // The build session's name for this run, and the backend it
         // recorded: a backend is the same one only while both its pid and
         // its start agree, so a pid reused since is never cancelled.
         // As the service's build scope names it (runScopedPath).
         const name = applicationName("build", `build/${runId}`);
         const backend = recordedBackend(handles);
         const recorded = backend
            ? ` OR (pid = ${backend.pid} AND backend_start::text = ${literal(backend.backendStart)} AND application_name = ${literal(name)})`
            : "";
         return {
            list:
               `SELECT pid, backend_start::text AS backend_start FROM pg_stat_activity ` +
               `WHERE state <> 'idle' AND pid <> pg_backend_pid() ` +
               `AND (application_name = ${literal(name)}${recorded})`,
            cancel: (row) =>
               `SELECT pg_cancel_backend(pid) AS cancelled FROM pg_stat_activity ` +
               `WHERE pid = ${Number(column(row, "pid"))} ` +
               `AND backend_start::text = ${literal(String(column(row, "backend_start")))} ` +
               `AND application_name = ${literal(name)}`,
         };
      }
      case "job_labels": {
         const location = (connection as { location?: unknown }).location;
         if (typeof location !== "string" || location === "") return undefined;
         // The label value as BigQuery's labels spell it.
         const label = runId
            .toLowerCase()
            .replace(/[^a-z0-9_-]/g, "_")
            .slice(0, 63);
         return {
            list:
               `SELECT job_id FROM \`region-${location.toLowerCase()}\`.INFORMATION_SCHEMA.JOBS_BY_PROJECT ` +
               `WHERE ${bigQueryCreatedSince(run)} ` +
               `AND state != 'DONE' AND EXISTS (SELECT 1 FROM UNNEST(labels) AS l ` +
               `WHERE l.key = ${literal(PUBLISHER_RUN_PROPERTY)} AND l.value = ${literal(label)})`,
            cancel: (row) =>
               `CALL BQ.JOBS.CANCEL(${literal(String(column(row, "job_id")))})`,
         };
      }
      case "query_tag":
         return {
            list:
               `SELECT query_id FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(RESULT_LIMIT => 10000)) ` +
               `WHERE execution_status IN ('RUNNING', 'QUEUED', 'RESUMING_WAREHOUSE', 'BLOCKED') ` +
               `AND TRY_PARSE_JSON(query_tag):${PUBLISHER_RUN_PROPERTY}::STRING = ${literal(runId)}`,
            cancel: (row) =>
               `SELECT SYSTEM$CANCEL_QUERY(${literal(String(column(row, "query_id")))})`,
         };
      default:
         return undefined;
   }
}

/**
 * Cancel what `interrupted` left running on `connection` and confirm none
 * is: true when nothing is left (a DuckDB statement died with its
 * process), false when it cannot be confirmed. Never throws.
 */
export async function cancelOrphanedStatements(
   connection: MalloyConnection,
   interrupted: InterruptedRun,
   handles: StatementHandles,
   sleep: (ms: number) => Promise<void> = (ms) =>
      new Promise((resolve) => setTimeout(resolve, ms)),
): Promise<boolean> {
   const runId = interrupted.id;
   const dialect = connection.dialectName;
   const lookup = capabilitiesOf(dialect).orphanStatements;
   // In-process: its statements went with the process.
   if (lookup === "in_process") return true;
   const queries = orphanQueries(lookup, interrupted, handles, connection);
   if (!queries) return false;
   // Reads of committed state (and a cancel, which writes no data), on a
   // catalog session where the connection is brokered.
   const run: Run = async (sql) => {
      // As every catalog read is: Malloy's Postgres connection reads each
      // row's one `row` column. A CALL returns no rows to wrap.
      const statement = /^CALL\b/.test(sql) ? sql : probeSelect(dialect, sql);
      const result = await inMetadataLane("orphans", () =>
         connection.runSQL(statement, { rowLimit: ORPHAN_ROW_LIMIT }),
      );
      const rows = (result as { rows?: unknown } | undefined)?.rows;
      return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
   };
   try {
      let running = await run(queries.list);
      for (const row of running) await run(queries.cancel(row));
      for (let i = 0; running.length > 0 && i < CONFIRM_TRIES; i++) {
         await sleep(CONFIRM_INTERVAL_MS);
         running = await run(queries.list);
      }
      if (running.length > 0) {
         logger.warn(
            "A statement an interrupted run left running did not stop on its cancel; its staging table stays owed",
            { runId, dialect, running: running.length },
         );
      }
      return running.length === 0;
   } catch (err) {
      // Which refusal it was: a permission, or a byte limit.
      const reason = bigQueryReasonOf(err);
      logger.warn(
         "Could not find or cancel the statements an interrupted run left running; its staging table stays owed",
         {
            runId,
            dialect,
            code: errorCodeOf(err),
            ...(reason !== undefined ? { reason } : {}),
         },
      );
      return false;
   }
}
