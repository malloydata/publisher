// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a compile ended, as the store keeps it and the package lists answer it
 * (`lastCompile`): which errors are a compile's result at all, and the text
 * a caller may read of one.
 */

import type { components } from "../../api";
import { withheldFatalText } from "../../duckdb_fatal";
import {
   answeredMessage,
   type ErrorKind,
   errorKind,
   VersionLoadRefusedError,
   withoutConfiguredConnections,
} from "../../errors";
import { findingWording } from "../../finding_wording";
import { withoutAbsolutePaths } from "../../package_relative_text";
import { redactSecrets } from "../../redaction";
import { isReadTextFault } from "../../relation_errors";
import { databaseFailureClass } from "../../transient_database_errors";
import { codedLine, codesOfLines } from "./annotations/annotation_reader";

export interface FailedCompile {
   result: "failed";
   finishedAt: Date;
   error: string;
}

/** The store's `LastCompile`, which core does not import. */
type EndedCompile = { result: "succeeded"; finishedAt: Date } | FailedCompile;

/** `text` naming no server path, with DuckDB's INTERNAL or FATAL text withheld. */
export function callerVisibleMessage(text: string): string {
   return withoutAbsolutePaths(withheldFatalText(text) ?? text);
}

/** The most of a failed compile's text that is stored, in characters: a list returns every package's. */
export const MAX_COMPILE_ERROR_LENGTH = 4000;

/** Codes kept from the part of a text that is cut. */
const MAX_CUT_CODES = 20;

/** `text` cut at {@link MAX_COMPILE_ERROR_LENGTH}, with the codes of what was cut. */
function boundedCompileError(text: string): string {
   if (text.length <= MAX_COMPILE_ERROR_LENGTH) return text;
   // By code point, so no character is halved.
   const head = Array.from(text.slice(0, MAX_COMPILE_ERROR_LENGTH + 1))
      .slice(0, -1)
      .join("");
   const kept = `${head}... (cut)`;
   const keptCodes = new Set(codesOfLines(kept));
   const cutCodes = codesOfLines(text)
      .filter((code) => !keptCodes.has(code) && code.length <= 100)
      .slice(0, MAX_CUT_CODES);
   return [kept, ...cutCodes.map((code) => codedLine("Also", code))].join("\n");
}

/**
 * The kinds of error that can say something of the package's own content. An
 * error of any other kind (a refused login, a database that did not answer,
 * a timeout, missing files, a refused fetch) never does.
 */
const CONTENT_KINDS: ReadonlySet<ErrorKind> = new Set<ErrorKind>([
   "model_compilation",
   "malloy",
   "bad_request",
   "invalid_argument",
   "package_manifest",
   "materialization_eligibility",
   "extract_declarations_refused",
   "version_load_refused",
]);

/** Malloy's codes for a problem that reports a schema read or a connection. */
const READ_PROBLEM_CODES: ReadonlySet<string> = new Set([
   "failed-to-fetch-table-schema",
   "failed-to-fetch-sql-source-schema",
   "invalid-connection-for-table-source",
   "invalid-connection-for-sql-source",
   // An `.sql()` source whose schema read failed, for whatever reason.
   "invalid-sql-source",
]);

/** The message of each failed read among a compile's problems. */
function failedReadsOf(problems: unknown): string[] {
   if (!Array.isArray(problems)) return [];
   return (problems as { code?: string; message?: string; severity?: string }[])
      .filter(
         (p) =>
            p.severity !== "warn" &&
            p.severity !== "debug" &&
            READ_PROBLEM_CODES.has(p.code ?? ""),
      )
      .map((p) => p.message ?? "");
}

/**
 * Whether a compile's `problems` hold a read or a connection that failed.
 * Under a version's contract that is never the version's fault: the
 * contract answers its reads.
 */
export function holdsFailedRead(problems: unknown): boolean {
   return failedReadsOf(problems).length > 0;
}

/**
 * What `error`, thrown by a compile or by the checks that follow it, says
 * of the package; undefined when it says nothing: a database that did not
 * answer or refused the login, a timeout, a cancel, memory back-pressure or a
 * fault of this server's, after any of which the earlier result stands. A
 * compile reports a failed schema read as one of its own problems, whatever
 * failed it, so each is read by its message. Drift is not the compile's
 * either (`inputFindings` and the 409 report it).
 */
export function failedCompileOf(error: unknown): FailedCompile | undefined {
   if (!(error instanceof Error)) return undefined;
   if (!CONTENT_KINDS.has(errorKind(error))) return undefined;
   if (databaseFailureClass(error) !== undefined) return undefined;
   const { problems } = error as { problems?: unknown };
   if (!failedReadsOf(problems).every(isReadTextFault)) return undefined;
   return failedCompile(
      error instanceof VersionLoadRefusedError
         ? findingLines(error.findings)
         : withoutConfiguredConnections(answeredMessage(error)),
   );
}

/** A failed compile that ended now, its message as a caller may read it, cut to a fixed length. */
export function failedCompile(message: string): FailedCompile {
   return {
      result: "failed",
      finishedAt: new Date(),
      error: boundedCompileError(callerVisibleMessage(redactSecrets(message))),
   };
}

/**
 * The findings that refused model files, one line per code, in the words
 * `/status` uses (`statusFinding`): no model file is named or quoted.
 */
export function findingLines(findings: readonly { code: string }[]): string {
   return [...new Set(findings.map((f) => f.code))]
      .map((code) => {
         const { message, why } = findingWording(code);
         return codedLine(`${message} ${why}`, code);
      })
      .join("\n");
}

/** `compile` as a package list answers it. */
export function lastCompileField(
   compile: EndedCompile,
): components["schemas"]["PackageLastCompile"] {
   const finishedAt = compile.finishedAt.toISOString();
   if (compile.result === "succeeded") {
      return { result: compile.result, finishedAt };
   }
   // As `loadErrors` derives them: the message is the one copy.
   const codes = codesOfLines(compile.error);
   return {
      result: compile.result,
      finishedAt,
      error: {
         message: compile.error,
         ...(codes.length > 0 ? { codes } : {}),
      },
   };
}
