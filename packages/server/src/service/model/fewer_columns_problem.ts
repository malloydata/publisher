// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { type LogMessage, MalloyError } from "@malloydata/malloy";
import {
   fewerColumnsNote,
   unnamedColumnNote,
} from "../duckdb/duckdb_star_pattern";

/** Malloy's words for a name it does not find. */
const NOT_DEFINED = /^(?:'(.+)')?.* is not defined\b/s;

/**
 * `error` with what to write added to each problem that a name is not
 * defined, when `texts`, the model files the compile read, hold SQL
 * that picks columns by a pattern and now takes fewer
 * ({@link fewerColumnsNote}), or when the name is one DuckDB makes up for an
 * expression ({@link unnamedColumnNote}). Why the column was lost is not
 * known, so each note says "if". Anything other than a `MalloyError` is
 * returned unchanged.
 */
export function explainFewerColumns(
   error: unknown,
   texts: Iterable<string>,
): unknown {
   if (!(error instanceof MalloyError)) return error;
   const picked = noteOf(texts);
   const notes = new Set<string>();
   const problems = error.problems.map((problem: LogMessage) => {
      const missing = NOT_DEFINED.exec(problem.message);
      const note =
         missing &&
         [picked, unnamedColumnNote(missing[1] ?? "")].filter(Boolean);
      if (!note?.length) return problem;
      note.forEach((n) => notes.add(n!));
      return { ...problem, message: `${problem.message}. ${note.join(" ")}` };
   });
   if (!notes.size) return error;
   const explained = new MalloyError(
      [error.message, ...notes].join("\n"),
      problems,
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
