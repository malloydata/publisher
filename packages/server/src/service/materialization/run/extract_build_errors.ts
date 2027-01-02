// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How an extract build fails, and what each failure reports
 * (docs/extracts.md, "Build failures"): the errors a build raises, and
 * {@link extractFailureOf}, the `SourceFailure` one becomes, its `code`,
 * `reason` and whether a retry may build it.
 */

import { FenceStaleError } from "../../../errors";
import { EXTRACT_GATE_REFUSAL } from "../domain/gate_refusal";
import type { components } from "../../../api";
import { errMessage } from "../../../utils";
import { withheldFatalMessage } from "../../../duckdb_fatal";
import {
   extractTargetFormOf,
   extractIntoOf,
   type ExtractBuildOrder,
} from "../domain/extract_generation";
import type { SourceFailure } from "../domain/types";
import { classifyBuildError, refusedInputFields } from "./build_failure_class";
import { brokerRefusalFields } from "./build_failure_class";
import { redactConnectionSecrets } from "./connection_redaction";

type ExtractFinding = components["schemas"]["ExtractFinding"];

/**
 * A build that failed for a reason a retry will not change. `code`, when
 * set, is the contract's code for it, and its message the contract's text.
 */
export class ExtractBuildRefusedError extends Error {
   readonly code?: string;
}

/**
 * An incremental build that cannot extend its base: the table's head is not
 * the snapshot it extends, that snapshot is gone or unknown, its files are in
 * another place than the destination's now, or the delta's
 * merge keys are NULL (`extract-merge-key-null`) or repeated
 * (`extract-merge-key-not-unique`). A
 * standalone run builds a full generation instead, in the same run; a
 * host's run fails it, and the host reseeds.
 */
export class ExtractReseedError extends ExtractBuildRefusedError {
   constructor(
      message: string,
      /** Why, as the reseed's log line names it: a constant, never stored values. */
      readonly reason:
         | "head_mismatch"
         | "base_snapshot_missing"
         | "base_moved"
         | "merge_key_invalid"
         | "shape_mismatch",
      override readonly code?: string,
   ) {
      super(message);
   }
}

/**
 * A build whose transaction committed but whose snapshot could not be
 * confirmed: its generation may hold rows, so it is never written again,
 * and the host moves on to the next generation.
 */
export class ExtractUnconfirmedError extends ExtractBuildRefusedError {
   override readonly code = "extract-generation-unconfirmed";

   constructor(address: string, generation: number) {
      super(
         `generation ${generation} of ${address} committed, but its snapshot could not be confirmed: build generation ${generation + 1} next, and never build ${generation} again`,
      );
   }
}

/**
 * A build whose origin connection was edited to lead to another database
 * than the one its table is named for: its rows would be that database's,
 * under the first one's name. Nothing is written.
 */
export class ExtractOriginChangedBuildError extends ExtractBuildRefusedError {
   override readonly code = "extract-origin-changed";

   constructor(connection: string, address: string, generation: number) {
      super(
         `connection ${connection} was edited to lead to another database since ${address} was named, so generation ${generation} was not written: build again from a plan made since that edit`,
      );
   }
}

/**
 * A build whose query depends on a caller (`extract-caller-dependent`): it
 * carries a gate or reads a given, which a build, with no caller, cannot
 * decide. The extract scan refuses such a query at load; this is the
 * build's own refusal when governance (`QueryGovernor.governBuild`) finds
 * one the scan let through. Never retried.
 */
export class ExtractCallerDependentError extends ExtractBuildRefusedError {
   override readonly code = EXTRACT_GATE_REFUSAL;
}

/**
 * A build that failed on what its rows hold (`extract-precision-lost`: a
 * value the copy cannot hold exactly), carrying the finding.
 */
export class ExtractBuildFindingError extends ExtractBuildRefusedError {
   constructor(readonly finding: ExtractFinding) {
      super(finding.message);
   }
}

/** A build that lost to a concurrent build of its generation (`extract-build-conflict`). */
export class ExtractBuildConflictError extends Error {}

/**
 * Whether `error` is a lost race (`extract-build-conflict`), which may simply
 * be tried again: a {@link ExtractBuildConflictError}, or DuckLake refusing a
 * commit for a concurrent writer's change to the same table (its
 * `Transaction conflict`). An origin's own error that mentions a conflict
 * is not one.
 */
export function isBuildConflict(error: unknown): boolean {
   if (error instanceof ExtractBuildConflictError) return true;
   if (error instanceof ExtractBuildRefusedError) return false;
   const text = error instanceof Error ? error.message : String(error ?? "");
   return /\bTransaction conflict\b/i.test(text);
}

/** Why each build failure the contract words matters, as its finding's `why`. */
const BUILD_FAILURE_WHY: Readonly<Record<string, string>> = {
   "extract-merge-key-not-unique":
      "a merge replaces stored rows by their key, so a key repeated in a delta would double rows",
   "extract-merge-key-null":
      "a merge replaces stored rows by their key, and a null key matches no stored row",
   "extract-generation-unconfirmed":
      "the generation may hold rows, so it is never written again",
   "extract-build-conflict":
      "one generation is written by one build; the other build committed first",
   "extract-origin-changed":
      "a table is named for the database it is read from, so another database's rows never go under that name",
};

/**
 * The `SourceFailure` `error` fails `order` with. An extract's failure is
 * `code` `extract_finding`, its finding in `extractFinding`: the one the
 * build raised, or, for a failure the contract words (unconfirmed, a merge
 * key, a lost race), one built from its code and text with no fix. Any
 * other failure reports its text alone. It is retryable unless the build
 * refused it, the copy could not take a value the origin sent, or the
 * classifier reads it as deterministic; a lost race always is. `configs`: of
 * the connections it reads and writes through, whose secrets its text loses.
 */
export function extractFailureOf(
   order: ExtractBuildOrder,
   error: unknown,
   configs: readonly unknown[] = [],
): SourceFailure {
   const { planned } = order;
   // A newer owner wrote the address: its own code, never retried.
   // An input it reads is refused: said as the source's refusal says it.
   const refused =
      error instanceof FenceStaleError
         ? { code: error.code, reason: error.message }
         : refusedInputFields(error, planned.queryName);
   if (refused) {
      return {
         sourceEntityId: planned.sourceEntityId,
         sourceName: planned.queryName,
         ...refused,
         materializedTableId: order.instruction.materializedTableId,
         physicalTableName: order.table,
         connectionName: planned.originConnection,
         storageDestinationName: planned.destination?.name,
         retryable: classifyBuildError(error) === true,
      };
   }
   const finding =
      error instanceof ExtractBuildFindingError
         ? { ...error.finding, into: extractIntoOf(planned) }
         : undefined;
   const conflict = isBuildConflict(error);
   const code =
      finding?.code ??
      (conflict
         ? "extract-build-conflict"
         : error instanceof ExtractBuildRefusedError
           ? error.code
           : undefined);
   const prefix = `extract ${planned.target} generation ${order.generation}: `;
   // A DuckDB INTERNAL or FATAL error is recorded as fixed words, as a load
   // records it: its text can quote a value or a server path.
   const text =
      withheldFatalMessage(error) ??
      redactConnectionSecrets(errMessage(error), ...configs);
   const reason = finding
      ? finding.message
      : conflict
        ? `generation ${order.generation} of ${planned.address} was not written: a concurrent build of ${planned.address} committed first. Build again`
        : code !== undefined
          ? text
          : arrivedUntaken(error)
            ? `${prefix}a value the origin sent cannot be taken by the copy's column type, so no retry will build it: ${text}`
            : `${prefix}${text}`;
   const extractFinding: ExtractFinding | undefined =
      finding ??
      (code === undefined
         ? undefined
         : {
              code: code as ExtractFinding["code"],
              severity: "error",
              location: {
                 file: planned.modelPath,
                 line: planned.line,
                 ...extractTargetFormOf(planned),
              },
              message: reason,
              why: BUILD_FAILURE_WHY[code] ?? reason,
              fix: [],
              into: extractIntoOf(planned),
           });
   return {
      sourceEntityId: planned.sourceEntityId,
      sourceName: planned.queryName,
      reason,
      ...(extractFinding ? { code: "extract_finding", extractFinding } : {}),
      materializedTableId: order.instruction.materializedTableId,
      physicalTableName: order.table,
      connectionName: planned.originConnection,
      storageDestinationName: planned.destination?.name,
      retryable:
         conflict ||
         !(
            error instanceof ExtractBuildRefusedError ||
            arrivedUntaken(error) ||
            deterministic(error)
         ), // The session broker refused one of its statements.
      ...(extractFinding ? {} : (brokerRefusalFields(error) ?? {})),
   };
}

/**
 * Whether `error` is DuckDB refusing a value as it arrives from the origin
 * (a cast it cannot make, a 2-D array in a 1-D column): the same rows fail
 * the same way, so it is never retryable.
 */
function arrivedUntaken(error: unknown): boolean {
   return /\bConversion Error\b|does not match the schema/i.test(
      withoutSqlEcho(errMessage(error)),
   );
}

/**
 * `message` with the origin read's SQL echo (DuckDB's quoted `COPY (…) TO
 * STDOUT …` of the extract's SQL) cut out: a literal in the extract's own
 * SQL must not read as a marker that decides `retryable`.
 */
function withoutSqlEcho(message: string): string {
   return message.replace(
      /"?COPY \([\s\S]*\) TO STDOUT(?: \([^)]*\))?;?"?/g,
      '"COPY (…)"',
   );
}

/** Whether the existing classifier reads `error` as deterministic, its SQL echo cut out. */
function deterministic(error: unknown): boolean {
   if (!(error instanceof Error)) return classifyBuildError(error) === false;
   const message = withoutSqlEcho(error.message);
   if (message === error.message) return classifyBuildError(error) === false;
   const copy = Object.create(Object.getPrototypeOf(error)) as Error;
   Object.assign(copy, error);
   Object.defineProperty(copy, "message", { value: message });
   return classifyBuildError(copy) === false;
}
