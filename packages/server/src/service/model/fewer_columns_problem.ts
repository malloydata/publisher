// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { type LogMessage, MalloyError } from "@malloydata/malloy";
import { fewerColumnsNote } from "../duckdb/duckdb_star_pattern";

/** Malloy's words for a name it does not find. */
const NOT_DEFINED = / is not defined\b/;

/**
 * `error` with what to write added to each problem that a name is not
 * defined, when `texts`, the model files the compile read, hold SQL
 * that picks columns by a pattern and now takes fewer
 * ({@link fewerColumnsNote}). Which column was lost is not known, so the note
 * says "if". Anything other than a `MalloyError` is returned unchanged.
 */
export function explainFewerColumns(
   error: unknown,
   texts: Iterable<string>,
): unknown {
   if (!(error instanceof MalloyError)) return error;
   const missing = (problem: LogMessage) => NOT_DEFINED.test(problem.message);
   if (!error.problems.some(missing)) return error;
   const note = noteOf(texts);
   if (note === undefined) return error;
   const explained = new MalloyError(
      `${error.message}\n${note}`,
      error.problems.map((problem) =>
         missing(problem)
            ? { ...problem, message: `${problem.message}. ${note}` }
            : problem,
      ),
   );
   explained.stack = error.stack;
   return explained;
}

function noteOf(texts: Iterable<string>): string | undefined {
   for (const text of texts) {
      const note = fewerColumnsNote(text);
      if (note) return note;
   }
   return undefined;
}
