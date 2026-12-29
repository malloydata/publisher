// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The execution core of a model query once it has decided WHAT to run:
 * prepare, cap rows, run, then serialize within the row and byte caps — and
 * the mapping of a run failure onto the status the caller sees. Everything
 * before that, the boundary, authorize and routing, stays with the caller.
 */

import { noteQueryDialect } from "../connections/statement_cancel";
import { withSpan } from "../../telemetry";
import { isRuntimeGivenError } from "../governance/givens";
import {
   EMPTY_BUILD_MANIFEST,
   Malloy as MalloyRun,
   MalloyError,
   type Connection,
   type LookupConnection,
   type PreparedResult,
   type QueryMaterializer,
   type RunSQLOptions,
   type Result,
} from "@malloydata/malloy";
import {
   callerMaterializer,
   checkedMaterializer,
   type CallerRunnable,
   type CheckedRunnable,
} from "../governance/governed_runnable";
import * as Malloy from "@malloydata/malloy-interfaces";
import { getDefaultQueryRowLimit } from "../../config";
import {
   BadRequestError,
   ConnectionError,
   databaseAccessFailure,
   DuckDBQueryCrashedError,
   SourceRefusedError,
   ResultShapeError,
   ServiceUnavailableError,
   storageAccessFailure,
   StoredDataMissingError,
   QueryResourcesExhaustedError,
} from "../../errors";
import { isDuckDBOutOfMemory, isMissingFile } from "../../driver_errors";
import { isDuckDBSpillRefusal } from "../duckdb/duckdb_spill";
import { redactSecrets } from "../../redaction";
import { settings } from "../../settings";
import {
   duckDBKillerOf,
   fatalLogFields,
   withheldFatalMessage,
} from "../../duckdb_fatal";
import { logger } from "../../logger";
import { type QueryCapSource } from "./query_cap_metrics";
import { bigIntReplacer } from "./json_utils";
import { wrapWithCorrectDrillMetadata } from "./drill_metadata";
import { fillDeclaredRecordKeys } from "./result_records";
import { resultTimezones, type ColumnTimezones } from "./result_timezones";
import {
   assertWithinModelByteLimit,
   assertWithinModelRowLimit,
   queryRowLimitSource,
   resolveModelQueryRowLimit,
   stringifyQueryResponse,
   type QueryRowLimitSource,
} from "./model_limits";
import { type QueryMetadata } from "../connections/query_metadata";
import {
   meterStatement,
   type MeteredSource,
   type PendingStatementUsage,
} from "../connections/statement_usage";
import { type StatementTiming } from "../duckdb/statement_timing";
import {
   beginStorageRead,
   storageReadStatsEnabled,
   type StorageReadOutcome,
} from "../duckdb/storage_read";

/**
 * How a run meters its statement: where a statement on a connection name is
 * metered (undefined when it is not), and the environment and package its
 * record names.
 */
export interface StatementUsageHook {
   source: (connectionName: string) => MeteredSource | undefined;
   environment: string;
   package?: string;
}

/**
 * The options prepare and run must agree on. Spread into both calls, so a key
 * the caller leaves out is left out of both.
 */
type PrepareOptions = NonNullable<
   Parameters<QueryMaterializer["getPreparedResult"]>[0]
>;

export interface PreparedRun {
   result: Result;
   /** The SQL the run executed: governed, the caller's own. Undefined where it cannot be shown. */
   sql: string | undefined;
   rowLimit: number;
   rowLimitSource: QueryRowLimitSource;
   queryMetadata: QueryMetadata | undefined;
   /**
    * The statement's usage record, when its connection is metered, waiting for
    * the size of the response. The caller emits it where it serializes the
    * result, and on every path that does not get there.
    */
   usage?: PendingStatementUsage;
   /**
    * What the statement read from storage on the logged instances it ran on
    * (storage_read.ts), when it was metered and `duckdb.storageReadStats` is
    * on: the block, or why there is none. The caller records it only for a
    * run that read an extract. It settles after the run
    * resolves, since the log is read once the result is handed back, while
    * the run still holds its session; never rejects.
    */
   storageRead?: Promise<StorageReadOutcome>;
}

/** SQL for a connection, as a person is shown it (`shownSQL`, extracts/extract_query_checks.ts). */
type ShownSQL = (of: {
   sql: string;
   connectionName: string;
}) => Promise<string | undefined>;

/**
 * Prepare `runnable`, derive the row cap from the prepared shape, resolve the
 * metadata to tag the statement with (it needs the executing connection's
 * name, which only the prepared result knows), then run.
 */
export async function prepareAndRun(
   /** Only a runnable governance returned runs (`../governance/governed_runnable`). */
   runnable: CallerRunnable,
   options: PrepareOptions,
   run: {
      abortSignal: AbortSignal | undefined;
      maxRows: number;
      queryMetadata: (
         connectionName: string,
      ) => QueryMetadata | undefined | Promise<QueryMetadata | undefined>;
      /** Emit a usage record when the executing connection is metered. */
      usage?: StatementUsageHook;
      shown: ShownSQL;
   },
): Promise<PreparedRun> {
   return withSpan("publisher.query.execute", {}, () =>
      prepareAndRunUntraced(callerMaterializer(runnable), options, run),
   );
}

/**
 * The SQL `runnable` would run under `options`, prepared and never run: what
 * a routed answer would have read when nothing runs it (simulated
 * materialization's placeholder tables). The manifest default is
 * {@link prepareAndRun}'s, so a read through `options.buildManifest` is
 * recorded the same way.
 */
export async function preparedSQL(
   runnable: CallerRunnable,
   options: PrepareOptions,
   shown: ShownSQL,
): Promise<string | undefined> {
   const prepared = await callerMaterializer(runnable).getPreparedResult({
      ...options,
      buildManifest: options.buildManifest ?? EMPTY_BUILD_MANIFEST,
   });
   return shown(prepared);
}

/**
 * The SQL `runnable` compiles to under `options`, exactly as given (no
 * manifest default: the runtime's own applies, as the query route's
 * compile sees it): `/compile`'s `sql`, from the {@link CheckedRunnable} its
 * check-only governance returned. Never run.
 */
export async function compiledSQL(
   runnable: CheckedRunnable,
   options: PrepareOptions,
   shown: ShownSQL,
): Promise<string | undefined> {
   const prepared =
      await checkedMaterializer(runnable).getPreparedResult(options);
   return shown(prepared);
}

/**
 * SPIKE for the 0.35.0 brief (docs/plans/0.35.0-brief.md, "Before the plan"):
 * Malloy compiled `prepared`, and Publisher runs its SQL. Malloy's own
 * `run()` looks the connection up and calls its `runSQL` with the compiled
 * text. Here Publisher looks the connection up and hands Malloy a connection
 * that runs one text, the one `prepared` compiled to, once. Malloy only wraps
 * the rows in its `Result`.
 */
async function runCompiled(
   connections: LookupConnection<Connection>,
   prepared: PreparedResult,
   options: RunSQLOptions,
): Promise<Result> {
   const target = await connections.lookupConnection(prepared.connectionName);
   let ran = false;
   const once = {
      runSQL(sql: string, runOptions?: RunSQLOptions) {
         if (ran || sql !== prepared.sql) {
            throw new Error(
               "Internal error: a compiled statement runs once, as compiled.",
            );
         }
         ran = true;
         // Malloy passes the options it was given, which carry the row limit.
         // eslint-disable-next-line no-restricted-syntax
         return target.runSQL(sql, runOptions);
      },
   };
   return MalloyRun.run({
      connection: once as unknown as Connection,
      preparedResult: prepared,
      options,
   });
}

/** {@link prepareAndRun}'s body, on the runnable behind the brand. */
async function prepareAndRunUntraced(
   runnable: QueryMaterializer,
   options: PrepareOptions,
   run: {
      abortSignal: AbortSignal | undefined;
      maxRows: number;
      queryMetadata: (
         connectionName: string,
      ) => QueryMetadata | undefined | Promise<QueryMetadata | undefined>;
      usage?: StatementUsageHook;
      shown: ShownSQL;
   },
): Promise<PreparedRun> {
   // Never undefined: Malloy reads an undefined `buildManifest` as "use the
   // Runtime's", and a host's manifest bind leaves the whole manifest on the
   // Runtime, unfiltered by freshness. A caller with nothing to substitute
   // (a strip that left nothing, the cutover's live leg, a serve shape) must
   // read no table at all.
   options = {
      ...options,
      buildManifest: options.buildManifest ?? EMPTY_BUILD_MANIFEST,
   };
   const prepared = await runnable.getPreparedResult(options);
   // For publisher_query_cancelled_total, read only if the query is cancelled.
   noteQueryDialect(async () => (await runnable.getPreparedQuery()).dialect);
   const preparedLimit = prepared.resultExplore.limit;
   const rowLimitSource = queryRowLimitSource(preparedLimit);
   const rowLimit = resolveModelQueryRowLimit(preparedLimit, {
      defaultLimit: getDefaultQueryRowLimit(),
      maxRows: run.maxRows,
   });
   const queryMetadata = await run.queryMetadata(prepared.connectionName);
   // Where the statement is metered, captured now.
   const usage = run.usage;
   const source = usage
      ? safeSource(usage.source, prepared.connectionName)
      : undefined;
   // A metered run may read an extract, whose statements run on sessions of
   // its storage destination (ExtractBoundConnection): measure what those
   // sessions read. Only a hold on an instance whose read log is on is read;
   // whether the run read an extract is known only after it, and decides
   // whether the access record carries the result (model_serving.ts).
   const ticket =
      source && storageReadStatsEnabled() ? beginStorageRead() : undefined;
   const execute = () => {
      // Inside the run's timing, so each hold it takes is measured as it ends.
      ticket?.watch();
      // SPIKE: Malloy compiled `prepared` above; Publisher runs its SQL.
      const runOptions = {
         rowLimit,
         abortSignal: run.abortSignal,
         queryMetadata,
      };
      const runtime = (
         runnable as unknown as {
            runtime?: { connections: LookupConnection<Connection> };
         }
      ).runtime;
      // SPIKE only: a spec's stand-in for a runnable has no Malloy runtime
      // behind it and models `run()`. Every real runnable has one.
      if (runtime === undefined)
         return runnable.run({ ...options, ...runOptions });
      return runCompiled(runtime.connections, prepared, runOptions);
   };
   try {
      let result: Result;
      let pending: PendingStatementUsage | undefined;
      let timing: StatementTiming | undefined;
      if (usage && source) {
         const metered = await meterStatement(
            {
               environment: usage.environment,
               connection: source.connection,
               surface: "serve",
               package: usage.package,
               catalog: source.catalog,
            },
            execute,
            (r) => r.data.rowCount,
         );
         result = metered.result;
         pending = metered.usage;
         timing = metered.timing;
      } else {
         result = await execute();
      }
      const measured = timing;
      const sql = await run.shown(result);
      return {
         result,
         sql,
         rowLimit,
         rowLimitSource,
         queryMetadata,
         ...(pending ? { usage: pending } : {}),
         ...(ticket && measured
            ? {
                 storageRead: ticket
                    .settled()
                    .then(() => ticket.outcome(measured)),
              }
            : {}),
      };
   } finally {
      // In flight until the run's log reads are done, which may be after the
      // run resolved: a truncation must not start while one is still to run.
      void ticket?.settled().then(() => ticket.end());
   }
}

/**
 * Check the row cap, wrap the result, serialize the shape the caller will
 * send, and check the byte cap. Rows first, and above `wrapResult`: a row
 * overflow is a `maxRows + 1`-row result by construction, and wrapping it
 * would build an object graph larger than its JSON only to refuse it.
 */
export function serializeWithinCaps(
   result: Result,
   caps: {
      /** The result's SQL as a caller is shown it; undefined to leave it out. */
      sql: string | undefined;
      maxRows: number;
      maxBytes: number;
      source: QueryCapSource;
      compact?: boolean;
      /** Work out the columns' zones; `stored`: a stored table answered. */
      timezones?: { stored: boolean };
   },
): {
   wrapped: Malloy.Result;
   serialized: string;
   timezones?: ColumnTimezones;
} {
   assertWithinModelRowLimit(result.totalRows, caps.maxRows, caps.source);
   fillDeclaredRecordKeys(result);
   const timezones = caps.timezones && resultTimezones(result, caps.timezones);
   const wrapped = { ...wrapResultShape(result), sql: caps.sql };
   const serialized = stringifyQueryResponse(
      caps.compact ? result.data.value : wrapped,
      result.totalRows,
      caps.maxBytes,
      caps.source,
      caps.compact ? bigIntReplacer : undefined,
   );
   assertWithinModelByteLimit(serialized, caps.maxBytes, caps.source);
   return { wrapped, serialized, timezones };
}

/**
 * Wrap the result, reading a value Malloy cannot convert as a row the
 * database returned that does not fit the result's schema
 * ({@link ResultShapeError}, a 502), not as a server crash or the caller's
 * bad query. Any other throw (a bug in Publisher's own drill-metadata code,
 * say) is rethrown unchanged.
 */
function wrapResultShape(result: Result): Malloy.Result {
   try {
      return wrapWithCorrectDrillMetadata(result);
   } catch (err) {
      if (!isValueConversionFailure(err)) throw err;
      logger.error("Query result does not fit its schema", {
         error: err instanceof Error ? err.message : String(err),
         connection: result.connectionName,
      });
      throw new ResultShapeError({ cause: err });
   }
}

/**
 * The messages Malloy's result wrapper (`API.util.wrapResult`, its
 * `mapValue` and `rowDataToNumber`) throws on a value its field's type
 * cannot hold.
 */
const VALUE_CONVERSION_MESSAGE =
   /^(?:Invalid (?:boolean|string|array) |Invalid record in result |Cannot convert \w+ to number: )/;

/**
 * The functions of Malloy's row mapping (`api/util.js`'s `mapData`,
 * `mapValue`, `mapRow`, and `row_data_utils.js`'s `rowDataTo*`), as a stack
 * frame names them.
 */
const ROW_MAPPING_FRAME = /\bat (?:mapData|mapValue|mapRow|rowDataTo\w+) /;

/**
 * Whether `err` is Malloy's wrapper refusing a value: one of its own
 * messages, the `RangeError` a date or timestamp no date parses raises
 * (`rowDataToDate(value).toISOString()`: "Invalid time value" in V8,
 * "Invalid Date" in Bun), or a `TypeError` its row mapping raised on a
 * value, told by the throwing frame rather than by the engine's wording.
 */
function isValueConversionFailure(err: unknown): boolean {
   if (!(err instanceof Error)) return false;
   if (err instanceof RangeError) {
      return /^Invalid (?:time value|Date)$/.test(err.message);
   }
   if (err instanceof TypeError) {
      return ROW_MAPPING_FRAME.test(throwingFrameOf(err));
   }
   return VALUE_CONVERSION_MESSAGE.test(err.message);
}

/** The first stack frame of `err`: the function that threw. */
function throwingFrameOf(err: Error): string {
   return (err.stack ?? "").split("\n").find((l) => /^\s*at /.test(l)) ?? "";
}

/**
 * What to raise, in the advice of a query that ran out of memory: a stored
 * table's reads run on its storage destination's instance, which
 * `duckdb.destinationMemoryLimit` sizes when it is set.
 */
function memoryLimitToRaise(readsStoredData: boolean | undefined): string {
   return readsStoredData &&
      settings.get("duckdb.destinationMemoryLimit") !== undefined
      ? "PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT"
      : "PUBLISHER_DUCKDB_MEMORY_LIMIT";
}

/**
 * The 503 for a query the database engine could not finish in the memory it
 * may use, or undefined when `err` is some other failure. The query is well
 * formed, so this is never the caller's 400.
 */
function resourcesExhaustedOf(
   err: unknown,
   prefix: string,
   readsStoredData?: boolean,
): QueryResourcesExhaustedError | undefined {
   const message = err instanceof Error ? err.message : String(err);
   if (isDuckDBSpillRefusal(err)) {
      // Only a package sandbox encrypts its temp files, and the general
      // limit sizes it.
      return new QueryResourcesExhaustedError(
         `${prefix}: this query needed more memory than the server allows, and the database ` +
            "engine could not spill to disk: a package's sandboxed DuckDB cannot write the " +
            "encrypted temp file a spill needs. Raise PUBLISHER_DUCKDB_MEMORY_LIMIT, or narrow " +
            "the query.",
         { exhaustion: "spill_refused", cause: err },
      );
   }
   if (isDuckDBOutOfMemory(message)) {
      return new QueryResourcesExhaustedError(
         `${prefix}: this query needed more memory than the server allows. Raise ` +
            `${memoryLimitToRaise(readsStoredData)}, or narrow the query.`,
         { exhaustion: "memory", cause: err },
      );
   }
   return undefined;
}

type ErrorClass = abstract new (...args: never[]) => Error;

interface RunErrorContext {
   packageName: string;
   modelPath: string;
   /** Prefix of the generic 400's message, e.g. `Query execution failed`. */
   failurePrefix: string;
   /**
    * What the caller read, in its own terms (the run target's source), for
    * an answer that may not quote the driver's text.
    */
   subject?: string;
   /**
    * The query read a stored table or an extract, so a data file missing
    * under it is that table's, never a path the query names.
    */
   readsStoredData?: boolean;
   /** Error classes that keep their own status rather than becoming a 400. */
   passThrough: readonly ErrorClass[];
   /** Logs an unclassified failure just before it becomes the generic 400. */
   logFailure: (errorMessage: string, err: unknown) => void;
}

/**
 * Map a failure from preparing or running a query onto the error the caller
 * sees. Bad client-supplied givens surface as a Malloy `runtime-given-*` error
 * and become a 400 carrying Malloy's message; a `MalloyError`, a
 * {@link ConnectionError} (a truncated page, a misshapen row, an exhausted
 * pool: 502 unless its row says otherwise), a
 * {@link ServiceUnavailableError} (503) and any `passThrough` class keeps its
 * own mapping; a database that could not be reached or refused the credentials
 * is a 502/424; anything else is a 400.
 */
export function mapRunError(err: unknown, ctx: RunErrorContext): never {
   // `runtime-given-` is pinned to Malloy's error codes (given_binding.ts /
   // runtime.ts) and read by governance/givens.ts; keep them in step, or
   // these degrade to the generic 400 and /compile silently omits `sql`.
   if (isRuntimeGivenError(err)) {
      logger.debug("Rejected client-supplied given", {
         packageName: ctx.packageName,
         modelPath: ctx.modelPath,
         error: err instanceof Error ? err.message : String(err),
      });
      throw new BadRequestError(
         err instanceof Error ? err.message : String(err),
      );
   }

   if (err instanceof MalloyError) throw err;
   // A classified database failure (truncated page, misshapen row, exhausted
   // pool, unreachable database) keeps its own status on every run path.
   if (err instanceof ConnectionError) throw err;
   // A source no binding satisfies keeps its 409 SOURCE_REFUSED: an extract
   // with no table here, refused at load or past its freshness bound is
   // refused as its statement is admitted (docs/inputs.md, §5), and that is
   // its answer, never a 400.
   if (err instanceof SourceRefusedError) throw err;
   // A refusal that says "retry" keeps its 503 on every run path.
   if (err instanceof ServiceUnavailableError) throw err;
   for (const passThrough of ctx.passThrough) {
      if (err instanceof passThrough) throw err;
   }

   const errorMessage = err instanceof Error ? err.message : String(err);
   const killer = duckDBKillerOf(err);
   if (killer) {
      // DuckDB's text can quote a value: the log and the answer carry its error class only.
      const fatal = fatalLogFields(killer);
      logger.warn("A request crashed its connection's DuckDB instance", {
         packageName: ctx.packageName,
         modelPath: ctx.modelPath,
         ...fatal,
      });
      throw new DuckDBQueryCrashedError(
         `${ctx.failurePrefix}: this request crashed the connection's database engine (a DuckDB ${fatal?.fatalType ?? "fatal"} error); do not resend it unchanged.`,
         { cause: err },
      );
   }
   // Unreachable database (502) or rejected credentials (424): the query never
   // ran, so a 400 would wrongly tell the caller to fix it.
   const accessFailure = databaseAccessFailure(err);
   if (accessFailure) throw accessFailure;
   // The storage behind a table refused the read (403): the driver's text
   // quotes the object's URL, so the answer names the source instead.
   const storageFailure = storageAccessFailure(err, ctx.subject);
   if (storageFailure) throw storageFailure;
   if (ctx.readsStoredData && isMissingFile(err)) {
      // The file's path, for an operator's diagnosis: at debug only, never
      // at info or in the answer. Credentials in a signed URL are masked.
      logger.debug("A stored table's data file is missing", {
         packageName: ctx.packageName,
         modelPath: ctx.modelPath,
         subject: ctx.subject,
         driverText: redactSecrets(errorMessage, "operator"),
      });
      throw new StoredDataMissingError(ctx.subject, { cause: err });
   }

   const exhausted = resourcesExhaustedOf(
      err,
      ctx.failurePrefix,
      ctx.readsStoredData,
   );
   if (exhausted) {
      // DuckDB's first line only: its own words and sizes, which quote no
      // value. A spill refusal's text is fixed, so it adds nothing.
      logger.warn("A query exceeded the database engine's memory", {
         packageName: ctx.packageName,
         modelPath: ctx.modelPath,
         cause: exhausted.exhaustion,
         spillRefused: exhausted.exhaustion === "spill_refused",
         ...(exhausted.exhaustion === "spill_refused"
            ? {}
            : { duckdbError: errorMessage.split("\n")[0] }),
      });
      throw exhausted;
   }

   ctx.logFailure(errorMessage, err);
   // A DuckDB INTERNAL or FATAL error the instance survived (the hard close's
   // probe found it alive, or it ran with invalidation off) is never marked a
   // killer, so it gets here: its text can quote a value or a server path the
   // caller did not write, and the 400 carries fixed words in its place
   // (#2379). Any other driver error keeps its text, which tells the caller
   // what to fix, and names no storage path.
   const withheld = withheldFatalMessage(err);
   throw new BadRequestError(
      withheld !== undefined
         ? `${ctx.failurePrefix}: ${withheld}`
         : redactSecrets(`${ctx.failurePrefix}: ${errorMessage}`),
   );
}

/** A metering lookup must never fail a query: one that throws meters nothing. */
function safeSource(
   source: StatementUsageHook["source"],
   connectionName: string,
): MeteredSource | undefined {
   try {
      return source(connectionName);
   } catch {
      return undefined;
   }
}
