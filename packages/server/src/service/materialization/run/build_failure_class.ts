// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether retrying a failed build could succeed: one source's error
 * ({@link classifyBuildError}), a source's failure in the context of its run
 * ({@link classifySourceFailure}, which inherits a failed upstream's answer),
 * and a whole run that built nothing ({@link BuildRunFailedError},
 * {@link classifyRunFailure}). Read by the instructed build, the run lifecycle
 * and run telemetry.
 *
 * Pure: it reads an error's class, cause chain and message, and never logs.
 * Conservative on purpose: an unrecognized failure answers `undefined`, never a
 * guess.
 */

import {
   parseRelativeSourceID,
   parseSourceID,
} from "../../core/source_identity";
import { MalloyError } from "@malloydata/malloy";
import * as path from "path";
import { packageRelativeSourceID } from "../text/read_text";
import { authorModelOfGenerated } from "../domain/table_name";
import {
   BadRequestError,
   ChainedShapeNotCarriedError,
   ChainedUpstreamMissingError,
   ConnectionAuthError,
   ConnectionError,
   ContainerNotFoundError,
   DefinitionChangedError,
   DestinationNotFoundError,
   DuckDBStreamStalledError,
   MaterializationEligibilityError,
   ModelCompilationError,
   UnconfiguredConnectionError,
   ContractCaptureFailedError,
   CutSwapUnsettledError,
   FenceStaleError,
   InputCheckPendingError,
   SchemaIncompatibleError,
   SourceRefusedError,
   UnsupportedCatalogFormatError,
   UpstreamConnectionUnprovenError,
   sessionBrokerRefusal,
   type SessionPoolExhaustion,
} from "../../../errors";
import { redactSecrets } from "../../../redaction";
import {
   causeChain,
   classifyDriverError,
   hasDeterministicMarker,
   snowflakeStateInMessage,
} from "../../../driver_errors";
import { errMessage } from "../../../utils";
import { isDuckDBSpillRefusal } from "../../duckdb/duckdb_spill";
import {
   HostSuppliedWrongTierError,
   strictMissSourceId,
} from "./build_upstreams";
import { MergeKeyNullError } from "./incremental_apply";
import { InlinedJoinNotUniqueError } from "./inline_uniqueness";
import { RunNotPlannedError } from "../domain/run_not_planned";
import type { OmittedInRun } from "./omitted_in_run";
import type { RefusedSource, SourceFailure } from "../domain/types";

/**
 * Whether retrying one source's failed build could succeed, as reported on
 * `SourceFailure.retryable`:
 *
 * - `false`: deterministic. The same model, instructions and bounds fail the
 *   same way on every attempt (a compile or SQL defect, an eligibility
 *   refusal, an upstream that failed deterministically in this run, a
 *   rejected credential). Retrying spends the build again.
 * - `true`: transient. The failure is not a property of the inputs (a network
 *   or connection fault, a timeout, the build session running out of memory, a
 *   cancellation), so a later attempt can succeed.
 * - `undefined`: not recognized. The field is omitted and the consumer keeps
 *   its own judgment, exactly as for a Publisher that predates the field.
 *
 * Kept conservative on purpose: a signature is listed only when it is
 * unambiguous. A warehouse's own code for a statement wrong in itself is one
 * (a Postgres or Snowflake SQLSTATE in class 22 or 42, a BigQuery
 * `invalidQuery`; `isDeterministicWarehouseError` in driver_errors.ts). A missing table or column (a binder error, an unrecognized
 * name) is left unclassified, because a referenced upstream reclaimed
 * mid-build reads the same as a model defect. So is a persisted upstream
 * missing from the manifest on its own: it may be materialized in another
 * destination (fixed configuration), or left out of instructions an
 * orchestrator fixed, and a retry of the same instructions would not supply it.
 */
export type BuildRetryable = boolean | undefined;

// The deterministic phrases (hasDeterministicMarker, shared with a package
// load's busy-database check) are read before the transient markers, so a
// defect whose message echoes SQL mentioning, say, a `timeout` column is still
// read as the defect it is. Never read for a failure that carries a SQLSTATE:
// the code decides, so a transient one whose message echoes SQL mentioning
// these is not settled.

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
// Lower-cased substrings of a message that mark a failure as transient.
const TRANSIENT_MARKERS: readonly string[] = [
   // The build session's DuckDB memory bound. Retryable: a worker's builds
   // share its memory, so a build that ran out beside others can fit alone,
   // and the consumer's retry cap bounds one that never fits.
   "out of memory error",
   // The check of a statement ran out of the SQL parser's memory instead
   // (single_select.ts `judgeSQL`), which its statements at once share.
   "sql parser had no memory left",
   "could not allocate block",
   "failed to pin block",
   // DuckDB's read-only crypto refusal is deliberately absent: a sandbox's
   // spill and an encrypted write a connection's setupSQL makes read the
   // same, and the second fails every attempt. A spill is read from the
   // connection's own mark instead (isDuckDBSpillRefusal).
   "build cancelled",
   "operation was aborted",
   // Phrases, not bare words, so an identifier such as `timeout_ms` quoted in
   // a defect's message does not read as transient.
   "timed out",
   "statement timeout",
   "query timeout",
   "deadline exceeded",
   "socket hang up",
   "connection reset",
   "connection refused",
   "connection terminated unexpectedly",
   "connection lost",
   "network error",
   "too many connections",
   "rate limit exceeded",
   "exceeded rate limits",
   "service unavailable",
   "temporarily unavailable",
];

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
// System codes a driver folds into its message ("connect ECONNREFUSED
// 10.0.0.1:5432") without setting `code`, which isConnectionFailure reads.
const TRANSIENT_CODES_IN_MESSAGES: readonly string[] = [
   "econnreset",
   "econnrefused",
   "econnaborted",
   "etimedout",
   "esockettimedout",
   "eai_again",
   "enetunreach",
   "ehostunreach",
];

/** A Postgres SQLSTATE: five characters, digits and capitals, with a digit. */
const SQLSTATE_SHAPE = /^(?=[0-9A-Z]*[0-9])[0-9A-Z]{5}$/;

/**
 * The SQLSTATE `err` or a cause carries (Postgres's `code`, Snowflake's
 * `sqlState`), or undefined. When present it decides over the message's
 * deterministic markers, which a message that echoes SQL ("… syntax error
 * …" in a quoted literal) could otherwise trip on a transient code.
 */
function sqlStateOf(err: unknown): string | undefined {
   for (const e of causeChain(err)) {
      const { code, sqlState } = e as Error & {
         code?: unknown;
         sqlState?: unknown;
      };
      for (const value of [
         sqlState,
         code,
         snowflakeStateInMessage(e.message),
      ]) {
         if (typeof value === "string" && SQLSTATE_SHAPE.test(value)) {
            return value;
         }
      }
   }
   return undefined;
}

/**
 * Whether `err` is the refusal of a build whose persisted upstream no
 * manifest holds: a build's own missing-upstream refusal, or Malloy's strict
 * manifest miss. On its own it is unclassified (see
 * {@link BuildRetryable}); {@link classifySourceFailure} classifies it when
 * the upstream failed in this run.
 */
function isUpstreamMissingError(err: unknown): boolean {
   return (
      err instanceof ChainedUpstreamMissingError ||
      strictMissSourceId(err) !== undefined
   );
}

/** BigQuery's words for a dataset that is not in the location the job ran in. */
const BIGQUERY_MISSING_DATASET =
   /\bNot found: Dataset \S+ was not found in location \S+/;

/**
 * Classify one source's build error on its own, without reference to the rest
 * of the run. See {@link BuildRetryable} for the three answers.
 */
export function classifyBuildError(err: unknown): BuildRetryable {
   // The host supplied an upstream entry the build cannot use: the same
   // instructions fail the same way, so the host must change them.
   if (err instanceof HostSuppliedWrongTierError) return false;
   // An upstream entry that does not prove its connection: the same
   // references fail the same way until the host names it.
   if (err instanceof UpstreamConnectionUnprovenError) return err.retryable;
   // Dispatched for an address its definition no longer compiles to: the
   // same instruction fails the same way until the host reads the plan.
   if (err instanceof DefinitionChangedError) return false;
   // A table's contract did not read back: a retry reads it again.
   if (err instanceof ContractCaptureFailedError) return true;
   // A swap another runner cut short, not yet settled: a retry, once it is.
   if (err instanceof CutSwapUnsettledError) return true;
   // A newer owner's epoch wrote the table: the same run never may.
   if (err instanceof FenceStaleError) return false;
   // An input it reads is refused: until its check, or until a new version.
   if (err instanceof SourceRefusedError) {
      return err.finding.code === "load-check-incomplete";
   }
   if (err instanceof InputCheckPendingError) return true;
   // The load worker gave no plan of the run.
   if (err instanceof RunNotPlannedError) return err.isForNow;
   // DuckDB stopped returning a stream's rows and the statement was interrupted.
   if (err instanceof DuckDBStreamStalledError) return true;
   // The plan was stale: the package derives it again, and a retry builds
   // or the plan refuses.
   if (err instanceof SchemaIncompatibleError) return true;
   // An upstream no manifest holds: unclassified on its own (see above).
   if (isUpstreamMissingError(err)) return undefined;
   // A property of the model, the package or the environment's configuration.
   if (
      err instanceof MaterializationEligibilityError ||
      err instanceof InlinedJoinNotUniqueError ||
      err instanceof MergeKeyNullError ||
      err instanceof ChainedShapeNotCarriedError ||
      err instanceof ModelCompilationError ||
      err instanceof MalloyError ||
      err instanceof BadRequestError ||
      err instanceof ConnectionAuthError ||
      err instanceof UnconfiguredConnectionError ||
      err instanceof DestinationNotFoundError ||
      err instanceof ContainerNotFoundError ||
      err instanceof UnsupportedCatalogFormatError
   ) {
      return false;
   }
   // Every ConnectionError the server raises means the query never ran: the
   // database was unreachable, or every session was busy.
   if (err instanceof ConnectionError) return true;
   // The drivers' own reading, shared with the query path: a rejected
   // credential stays rejected, an unreachable database may come back.
   const kind = classifyDriverError(err);
   if (kind === "auth") return false;
   if (kind === "unreachable") return true;
   for (const e of causeChain(err)) {
      if (e.name === "AbortError") return true;
   }
   // The warehouse's own code for a statement wrong in itself, or for a
   // privilege the connection lacks.
   if (kind === "deterministic") return false;
   // BigQuery finds no such dataset where the job ran: the same build fails
   // the same way until the model, the dataset or the connection's location
   // changes. A missing table stays unclassified: an earlier build may make it.
   for (const e of causeChain(err)) {
      if (BIGQUERY_MISSING_DATASET.test(e.message)) return false;
   }

   // A sandbox that had to spill and could not: the same memory bound as an
   // out-of-memory error, so retryable on the same terms. Its connection
   // marks it; the words alone also match a deterministic encrypted write.
   if (isDuckDBSpillRefusal(err)) return true;

   const message = errMessage(err).toLowerCase();
   // A SQLSTATE the warehouse sent decides over the message's wording.
   if (sqlStateOf(err) === undefined && hasDeterministicMarker(message)) {
      return false;
   }
   if (TRANSIENT_MARKERS.some((m) => message.includes(m))) return true;
   // A driver that folds the system code into its message ("connect
   // ECONNREFUSED 10.0.0.1:5432") rather than setting `code`.
   if (TRANSIENT_CODES_IN_MESSAGES.some((c) => message.includes(c))) {
      return true;
   }
   return undefined;
}

/**
 * What a failure over an input of `sourceName` that may not be read reports:
 * `source_refused`, and why, with the input named and any credential in its
 * name masked. Undefined for any other error.
 */
export function refusedInputFields(
   err: unknown,
   sourceName: string,
): { code: "source_refused"; reason: string } | undefined {
   if (err instanceof SourceRefusedError) {
      const { input, message } = err;
      const named = input?.handle.startsWith("sql:")
         ? "a SQL source"
         : `'${redactSecrets(input?.handle ?? "", "operator")}'`;
      return {
         code: "source_refused",
         reason: input
            ? `${message} The input is ${named} on connection '${input.connectionName}'.`
            : message,
      };
   }
   return err instanceof InputCheckPendingError
      ? {
           code: "source_refused",
           reason: `'${sourceName}' is not built: whether a table or a SQL source it reads still is as it was when the version was published is not known, since its check did not finish. The table it has is kept. Build again once the database answers.`,
        }
      : undefined;
}

/** A source that failed earlier in the same run, as a dependent sees it. */
export interface FailedUpstream {
   name: string;
   reason: string;
   retryable: BuildRetryable;
   /** The refusal of an input that stopped it. */
   inputRefusal?: Error;
}

/**
 * Classify a source's failure in the context of its run. A build refused
 * because a persisted upstream is missing, where that upstream FAILED earlier
 * in this run, fails for the upstream's reason and inherits its
 * classification: deterministic only when every such upstream's failure is,
 * transient when any is (rebuilding that one could unblock this one), and
 * unclassified otherwise. Its reason then names the upstream's own failure,
 * so the dependent does not read as a mere absence.
 *
 * Any other error is the source's own, so it is classified on its own.
 */
export function classifySourceFailure(
   err: unknown,
   failedUpstreams: readonly FailedUpstream[],
): { retryable: BuildRetryable; upstreamDetail?: string } {
   if (!isUpstreamMissingError(err) || failedUpstreams.length === 0) {
      return { retryable: classifyBuildError(err) };
   }
   const retryable = combineRetryable(failedUpstreams.map((u) => u.retryable));
   const upstreamDetail = failedUpstreams
      .map((u) => `upstream '${u.name}' failed in this run: ${u.reason}`)
      .join("; ");
   return { retryable, upstreamDetail };
}

/**
 * The file a source id (`name@<model>`) names, as an author reads it: its
 * path in the package, directories kept, never the server's path to it. A
 * file URL inside `packagePath` reads relative to it; a relative id as it
 * is; any other URL by its last path segment.
 */
/** A sourceID's name; a package-relative id (`name@m.malloy`) has no URL scheme. */
function sourceNameOf(sourceID: string): string {
   const parsed = parseSourceID(sourceID);
   if (parsed) return parsed.name;
   return parseRelativeSourceID(sourceID)?.name ?? sourceID;
}

function modelLabelOf(
   sourceID: string,
   packagePath: string | undefined,
): string | undefined {
   const parsed = parseSourceID(sourceID);
   if (!parsed) {
      // A package-relative id (`name@m.malloy`): its file as it is.
      return parseRelativeSourceID(sourceID)?.file || undefined;
   }
   const model = parsed.url;
   if (packagePath !== undefined) {
      const relative = packageRelativeSourceID(packagePath, sourceID);
      const file = relative.slice(parsed.name.length + 1);
      if (
         relative !== sourceID &&
         file &&
         !file.startsWith("../") &&
         !path.isAbsolute(file)
      ) {
         return file;
      }
   }
   try {
      const segments = new URL(model).pathname.split("/").filter(Boolean);
      return segments.length > 0
         ? decodeURIComponent(segments[segments.length - 1])
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * The reason a build refused by Malloy's strict manifest miss records, in the
 * author's terms rather than the compiler's ("Persisted source 'x@m.malloy'
 * not found in manifest (buildId: …)"): the upstream by name and file, and
 * either the build error it failed with in this run or that it has no table
 * the build can read. Undefined for any other error, which keeps its own message.
 */
export function strictMissReason(
   sourceName: string,
   err: unknown,
   failedUpstreams: readonly FailedUpstream[],
   options: {
      /** Malloy's message, as redacted for the record; the error's own by default. */
      message?: string;
      /** The package root, which the upstream's file is named relative to. */
      packagePath?: string;
   } = {},
): string | undefined {
   const message =
      options.message ?? String((err as { message?: unknown } | null)?.message);
   const miss = strictMissSourceId(err);
   if (miss === undefined) return undefined;
   const prefix = `Failed to materialize source '${sourceName}': `;
   // A generated file (the companion `<model>.materialize.malloy`, a level
   // or build copy `<model>.<n>.materialize-<kind>.malloy`, and the like) is
   // named as the author's model it was made from.
   const label = miss.sourceID
      ? authorModelOfGenerated(modelLabelOf(miss.sourceID, options.packagePath))
      : undefined;
   const named = (name: string) =>
      `its persisted upstream '${name}'${label ? ` (${label})` : ""}`;
   // What Malloy adds after its miss, kept: the per-value hint of a source
   // split by givens, and the manifest's load error on the lines after.
   const perValue = message.includes(GIVENS_MISS_HINT)
      ? ` ${GIVENS_MISS_HINT}`
      : "";
   const newline = message.indexOf("\n");
   const loadError =
      newline >= 0 ? message.slice(newline + 1).trim() : undefined;
   const tail =
      perValue +
      (loadError ? ` The build manifest failed to load: ${loadError}` : "");
   if (failedUpstreams.length > 0) {
      return (
         prefix +
         failedUpstreams
            .map(
               (u) =>
                  `${named(u.name)} failed to build in this run: ${u.reason}`,
            )
            .join("; ") +
         (tail ? `.${tail}` : "")
      );
   }
   const upstream = miss.sourceID
      ? named(sourceNameOf(miss.sourceID))
      : "a persisted upstream it reads";
   const why = perValue
      ? `${upstream} has no table this build can read.${tail}`
      : `${upstream} has no table this build can read (it is not built ` +
        `yet, or was supplied where this build cannot read it), and this ` +
        `build does not recompute a persisted upstream from its definition` +
        (tail ? `.${tail}` : "");
   return prefix + why;
}

/** Malloy's strict miss hint for a source whose tables are split by givens. */
const GIVENS_MISS_HINT =
   "This source reads givens, and no table was built for the given values this query supplies.";

/**
 * The upstream sources of `sourceID` that failed earlier in this run: the
 * ones the missing-upstream error names (by sourceID for Malloy's strict
 * miss; by name among this source's declared upstreams for the chained
 * refusal), or, when it names none, every upstream the plan says it reads.
 */
export function failedUpstreamsOf(
   sourceID: string,
   err: unknown,
   upstreamsBySourceID: ReadonlyMap<string, readonly string[]>,
   failedBySourceID: ReadonlyMap<string, FailedUpstream>,
): FailedUpstream[] {
   const declared = upstreamsBySourceID.get(sourceID) ?? [];
   // The upstreams the error names, when it names any: only those are why
   // this source failed. A strict miss names one by sourceID; the chained
   // refusal names them by bare name, which two models can share, so a name
   // is matched only among this source's own declared upstreams.
   // Known limit: two declared upstreams of one name from different files
   // both match a bare name (and a build copy's id, whose file is the
   // copy's), so both are reported failed. Matching by sourceID needs the
   // chained refusal and the copy's id to carry the declaring file; the
   // message then names one upstream too many, never the wrong cause.
   const missedId = strictMissSourceId(err)?.sourceID;
   const missedNames = new Set(
      err instanceof ChainedUpstreamMissingError ? err.missing : [],
   );
   let ids: Set<string>;
   const missed = missedId ? parseSourceID(missedId) : undefined;
   if (missedId && missed && !declared.includes(missedId)) {
      // A miss inside a generated build file (a query read through a build
      // copy of its upstream's file) names the upstream by that copy's id:
      // the declared upstream of its name.
      const named = declared.filter(
         (id) => parseSourceID(id)?.name === missed.name,
      );
      ids = new Set(named.length > 0 ? named : [missedId]);
   } else if (missedId) {
      ids = new Set([missedId]);
   } else if (missedNames.size > 0) {
      ids = new Set(
         declared.filter((id) => {
            const failed = failedBySourceID.get(id);
            return failed !== undefined && missedNames.has(failed.name);
         }),
      );
   } else {
      ids = new Set(declared);
   }
   const out: FailedUpstream[] = [];
   for (const id of ids) {
      if (id === sourceID) continue;
      const failed = failedBySourceID.get(id);
      if (failed) out.push(failed);
   }
   return out;
}

/**
 * One answer for several failures: deterministic only when every one is,
 * transient when any is (retrying could clear that one), unclassified
 * otherwise, including when there are none.
 */
export function combineRetryable(
   values: readonly BuildRetryable[],
): BuildRetryable {
   if (values.some((v) => v === true)) return true;
   if (values.length > 0 && values.every((v) => v === false)) return false;
   return undefined;
}

/**
 * The run that built nothing: every source failed or was refused. Thrown in
 * place of the joined message so the run's record can say whether retrying
 * the run could help (`metadata.errorRetryable`); each source's own answer is
 * on the manifest the failed run records ({@link withFailedRunManifest}).
 */
export class BuildRunFailedError extends Error {
   readonly retryable: BuildRetryable;
   /** Each source's own failure, by sourceEntityId ({@link withFailedRunManifest}). */
   runFailures?: Record<string, SourceFailure>;
   /** The refused sources `runFailures` does not report, by sourceID. */
   runRefused?: Record<string, RefusedSource>;
   /** What the run went without ({@link withFailedRunManifest}). */
   runOmitted?: OmittedInRun;

   constructor(message: string, retryable: BuildRetryable) {
      super(message);
      this.name = "BuildRunFailedError";
      this.retryable = retryable;
   }
}

/**
 * What a run that built nothing records as its manifest: each source's own
 * failure, keyed by its address, and no entries. Recorded on the FAILED run
 * so a consumer can attribute the failure per source; Publisher never serves
 * or binds it, since every reader that binds or reuses a run counts
 * MANIFEST_FILE_READY runs only.
 */
interface FailedRunManifest {
   failures: Record<string, SourceFailure>;
   /**
    * Refused sources `failures` does not report (one beside another
    * source's failure on its address), by sourceID: recorded as the run's
    * `metadata.refusedSources`, as a committed run records them.
    */
   refusedSources?: Record<string, RefusedSource>;
   /** What the run went without, in its `metadata` as a committed run records it. */
   omitted?: OmittedInRun;
}

/** An error a run that built nothing throws, which carries its failures. */
type CarriesRunFailures = BuildRunFailedError | MaterializationEligibilityError;

function carriesRunFailures(err: unknown): err is CarriesRunFailures {
   return (
      err instanceof BuildRunFailedError ||
      err instanceof MaterializationEligibilityError
   );
}

/** `err`, carrying the manifest its failed run records. */
export function withFailedRunManifest<E extends CarriesRunFailures>(
   err: E,
   manifest: FailedRunManifest,
): E {
   err.runFailures = manifest.failures;
   if (manifest.refusedSources && Object.keys(manifest.refusedSources).length) {
      err.runRefused = manifest.refusedSources;
   } else {
      delete err.runRefused;
   }
   if (manifest.omitted) err.runOmitted = manifest.omitted;
   return err;
}

/** The manifest a run that threw `err` records, if it carries one. */
export function failedRunManifestOf(
   err: unknown,
): FailedRunManifest | undefined {
   if (!carriesRunFailures(err) || err.runFailures === undefined) {
      return undefined;
   }
   return {
      failures: err.runFailures as Record<string, SourceFailure>,
      ...(err.runRefused
         ? {
              refusedSources: err.runRefused as Record<string, RefusedSource>,
           }
         : {}),
      ...(err.runOmitted ? { omitted: err.runOmitted as OmittedInRun } : {}),
   };
}

/**
 * Whether retrying a whole run that threw `err` could succeed. The session
 * broker's refusal is retryable wherever it is in the cause chain, so a
 * wrapped one is not left unclassified.
 */
export function classifyRunFailure(err: unknown): BuildRetryable {
   if (err instanceof BuildRunFailedError) return err.retryable;
   if (brokerRefusalFields(err)) return true;
   return classifyBuildError(err);
}

/**
 * A build's failure that was the session broker refusing one of its
 * statements (503 CONNECTION_POOL_EXHAUSTED), anywhere in its cause chain,
 * as its SourceFailure reports it: `code` `connection_pool_exhausted`, the
 * 503's `retryAfterSeconds` and `pool`, and always `retryable`. Undefined
 * for any other failure.
 */
export function brokerRefusalFields(error: unknown):
   | {
        code: "connection_pool_exhausted";
        retryAfterSeconds: number;
        pool?: SessionPoolExhaustion;
        retryable: true;
     }
   | undefined {
   // The broker's refusal, with its account of the wait when it carries
   // one (a check that timed out still queued carries none).
   const refusal = sessionBrokerRefusal(error);
   if (!refusal) return undefined;
   return {
      code: "connection_pool_exhausted",
      retryAfterSeconds: refusal.retryAfterSeconds,
      ...(refusal.pool ? { pool: { ...refusal.pool } } : {}),
      retryable: true,
   };
}
