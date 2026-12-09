// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A tolerant load's refusal of a model file whose own text does not compile
 * (docs/schema-drift.md): the whole file, never a statement of it. A drifted
 * table never makes a file fail to compile, since a published version's load
 * answers it from the accepted column record (package_load_worker.ts,
 * `answerFromBaseline`); what reads it is refused from the compiled IR
 * (service/column_record.ts, `driftRefusals`).
 */
import type { LogMessage } from "@malloydata/malloy";
import { MalloyError } from "@malloydata/malloy";
import type { WireRefusedPart } from "./protocol";

/** The compiler's problems an error carries, errors first. */
function errorProblems(error: unknown): LogMessage[] | undefined {
   if (!(error instanceof MalloyError)) return undefined;
   const errors = error.problems.filter((p) => p.severity === "error");
   return errors.length > 0 ? errors : undefined;
}

/**
 * The whole-file refusal of a model file that did not compile with `error`:
 * `load-import-refused` when what failed is a file it imports (a file
 * refused earlier in the load, or any file but its own), else
 * `load-compile-failed`.
 */
export function wholeFileRefusal(
   fileURL: string,
   error: unknown,
   refusedFiles: ReadonlySet<string>,
   urlKey: (url: string) => string,
): WireRefusedPart {
   const problems = errorProblems(error);
   const message = error instanceof Error ? error.message : String(error);
   const foreign = problems?.find(
      (p) => p.at !== undefined && urlKey(p.at.url) !== urlKey(fileURL),
   );
   const problem = foreign ?? problems?.[0];
   return {
      scope: "model",
      code:
         foreign !== undefined ||
         [...refusedFiles].some((f) => message.includes(f))
            ? "load-import-refused"
            : "load-compile-failed",
      names: [],
      ...(problem?.code ? { compilerCode: problem.code } : {}),
      ...(problem?.at
         ? {
              at: {
                 line: problem.at.range.start.line,
                 character: problem.at.range.start.character,
              },
           }
         : {}),
      compilerMessage: problem?.message ?? message,
   };
}
