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
   InputsRefusedError,
   VersionLoadRefusedError,
} from "../../errors";
import { findingWording } from "../../finding_wording";
import { withoutAbsolutePaths } from "../../package_relative_text";
import { redactSecrets } from "../../redaction";
import { codedLine, codesOfLines } from "./annotations/annotation_reader";

export interface FailedCompile {
   result: "failed";
   finishedAt: Date;
   error: string;
}

/** A compile that could not read something from the database: it says nothing of the package. */
export interface UnreadCompile {
   result: "unread";
   finishedAt: Date;
}

/** The store's `LastCompile`, which core does not import. */
type EndedCompile = { result: "succeeded"; finishedAt: Date } | FailedCompile;

/** `PackageListEntry.lastReadFailure.code`. */
const READ_FAILURE_CODE = "compile-read-failed";

/** Fixed: the database's own words can name users and hosts, and stay in `loadErrors`. */
const READ_FAILURE_MESSAGE =
   "The last compile could not read something it needs: a table, the columns of a query, a data file or a connection. So it says nothing about the package. The model may name it wrongly, or the database may have refused or not answered. The error the request got, or loadErrors in the server's status, says which.";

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

/** The kinds of error that say something of the package's own content. */
const CONTENT_KINDS: ReadonlySet<ErrorKind> = new Set<ErrorKind>([
   "model_compilation",
   "malloy",
   "bad_request",
   "invalid_argument",
   "package_manifest",
   "materialization_eligibility",
   "extract_declarations_refused",
   "version_refused",
   "version_load_refused",
]);

/** The kinds that stop a load at a read, before Malloy can report the read as a problem. */
const READ_KINDS: ReadonlySet<ErrorKind> = new Set<ErrorKind>([
   "connection",
   "connection_auth",
   "connection_failed",
   "connection_not_found",
   "connection_pool_exhausted",
   "connection_secret_unreadable",
   "connection_setup_crashed",
   "database_busy",
   "duckdb_instance_replacing",
   "duckdb_instance_unrecoverable",
   "ducklake_catalog_unavailable",
   "session_login_timeout",
   "storage_access_denied",
   "table_not_found",
   "unconfigured_connection",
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

/** Whether a compile's `problems` hold a read or a connection that failed. */
export function holdsFailedRead(problems: unknown): boolean {
   return (
      Array.isArray(problems) &&
      (problems as { code?: string; severity?: string }[]).some(
         (p) =>
            p.severity !== "warn" &&
            p.severity !== "debug" &&
            READ_PROBLEM_CODES.has(p.code ?? ""),
      )
   );
}

/**
 * What `error`, thrown by a compile or by the checks that follow it, says of
 * the package: `failed` for a mistake in it, `unread` when something could not
 * be read from the database, and undefined when it is neither (a timeout,
 * missing files, memory back-pressure, a fault of this server's). Decided by
 * the error's kind and Malloy's problem codes, never by a message. A failed
 * read decides for the whole error, since Malloy also reports a mistake for
 * each name the missing schema would have given. Drift is not the compile's
 * (`inputFindings` and the 409 report it).
 */
export function compileFailureOf(
   error: unknown,
): FailedCompile | UnreadCompile | undefined {
   if (!(error instanceof Error)) return undefined;
   const kind = errorKind(error);
   if (
      READ_KINDS.has(kind) ||
      holdsFailedRead((error as { problems?: unknown }).problems)
   ) {
      return { result: "unread", finishedAt: new Date() };
   }
   if (!CONTENT_KINDS.has(kind)) return undefined;
   return failedCompile(
      error instanceof VersionLoadRefusedError
         ? findingLines(error.findings)
         : answeredMessage(error),
   );
}

/** {@link compileFailureOf} of a capture, which is refused for the inputs that it could not read. */
export function captureFailureOf(
   error: unknown,
): FailedCompile | UnreadCompile | undefined {
   return error instanceof InputsRefusedError
      ? { result: "unread", finishedAt: new Date() }
      : compileFailureOf(error);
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

/** A compile that could not read the database, ended `at`, as a package list answers it. */
export function lastReadFailureField(
   at: Date,
): components["schemas"]["PackageLastReadFailure"] {
   return {
      code: READ_FAILURE_CODE,
      message: READ_FAILURE_MESSAGE,
      finishedAt: at.toISOString(),
   };
}
