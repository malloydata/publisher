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
   InputsRefusedError,
   internalErrorToHttpError,
   VersionLoadRefusedError,
} from "../../errors";
import { withoutAbsolutePaths } from "../../package_relative_text";
import { redactSecrets } from "../../redaction";
import { databaseFailureClass } from "../../transient_database_errors";
import { errMessage } from "../../utils";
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

/** The statuses a fault in the package's own content answers with. */
const CONTENT_STATUSES: ReadonlySet<number> = new Set([400, 422, 424]);

/**
 * What `error`, thrown by a compile or by the checks that follow it, says
 * of the package; undefined when it says nothing: a database that did not
 * answer, a timeout, a cancel, memory back-pressure or a fault of this
 * server's, after any of which the earlier result stands. Drift is not the
 * compile's either (`inputFindings` and the 409 report it).
 */
export function failedCompileOf(error: unknown): FailedCompile | undefined {
   if (!(error instanceof Error)) return undefined;
   if (error instanceof InputsRefusedError) return undefined;
   if (databaseFailureClass(error) !== undefined) return undefined;
   const { status } = internalErrorToHttpError(error, { log: false });
   if (!CONTENT_STATUSES.has(status)) return undefined;
   return failedCompile(
      error instanceof VersionLoadRefusedError
         ? findingLines(error.findings)
         : errMessage(error),
   );
}

/** A failed compile that ended now, its message as a caller may read it. */
export function failedCompile(message: string): FailedCompile {
   return {
      result: "failed",
      finishedAt: new Date(),
      error: callerVisibleMessage(redactSecrets(message)),
   };
}

/** Each finding's sentence and its cause, ending with its code. */
export function findingLines(
   findings: readonly { message: string; why?: string; code: string }[],
): string {
   return findings
      .map((f) =>
         codedLine([f.message, f.why].filter(Boolean).join(" "), f.code),
      )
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
