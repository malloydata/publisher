// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { type LogMessage, MalloyError } from "@malloydata/malloy";
import { redactConnectionSecretShapes } from "../pg_helpers";

/**
 * What Malloy's translator says at a table reference it holds no answer for.
 * It asks for a table only once it knows the connection's dialect, and it
 * learns the dialect by looking the connection up. When that lookup fails,
 * the translator keeps the lookup's error where nothing reports it and never
 * asks for the table, so the table fails with only this text. Malloy 0.0.441
 * does this, and so does its main branch as of December 2026. An unknown
 * connection and a remote that refuses its credentials both end here.
 */
const UNRESOLVED_TABLE_MESSAGE = "import reference failure";

/**
 * `name.table(` at the start of the reference, the name plain or backquoted.
 * Only the reference's first line is read, so a reference split across lines
 * (`name\n  .table(`) keeps the bare text.
 */
const TABLE_CALL = /^(?:`([^`]+)`|([A-Za-z_][A-Za-z_0-9]*))\s*\.\s*table\s*\(/;

/**
 * `error` with each bare "import reference failure" replaced by the error
 * looking up that table's connection gives, so the author reads why the
 * connection could not be used at the line that reads through it. A problem
 * whose connection cannot be read off the text, or whose lookup succeeds, is
 * left as it is. Anything other than a `MalloyError` is returned unchanged.
 *
 * `lookup` is the compile's own connection lookup, asked once more for each
 * connection that failed, and it answers with the error the compile hid.
 * `textOf` gives the text a problem's `at.url` points at, when the caller
 * holds it.
 */
export async function explainUnresolvedTables(
   error: unknown,
   lookup: (name: string) => Promise<unknown>,
   textOf: (url: string) => string | undefined | Promise<string | undefined>,
): Promise<unknown> {
   if (!(error instanceof MalloyError)) return error;
   if (!error.problems.some(isUnresolvedTable)) return error;
   const lookups = new Map<string, Promise<string | undefined>>();
   const failureOf = (name: string): Promise<string | undefined> => {
      let failure = lookups.get(name);
      if (!failure) {
         failure = lookup(name).then(
            () => undefined,
            // A driver can quote its config back, and this text reaches the
            // caller where before nothing did.
            (cause: unknown) =>
               redactTokens(
                  redactConnectionSecretShapes(
                     cause instanceof Error ? cause.message : String(cause),
                  ),
               ),
         );
         lookups.set(name, failure);
      }
      return failure;
   };
   let changed = false;
   const replaced: (string | undefined)[] = [];
   const problems: LogMessage[] = [];
   for (const problem of error.problems) {
      if (!isUnresolvedTable(problem)) {
         // Another problem with the same fallback text holds its place in
         // the message's count, unexplained (`replaceInOrder`).
         if (problem.message === UNRESOLVED_TABLE_MESSAGE) {
            replaced.push(undefined);
         }
         problems.push(problem);
         continue;
      }
      const name = await connectionAt(problem, textOf);
      const failure = name === undefined ? undefined : await failureOf(name);
      replaced.push(failure);
      if (failure === undefined) {
         problems.push(problem);
      } else {
         changed = true;
         problems.push({ ...problem, message: failure });
      }
   }
   if (!changed) return error;
   const explained = new MalloyError(
      replaceInOrder(error.message, replaced),
      problems,
   );
   explained.stack = error.stack;
   return explained;
}

/**
 * A bearer header and a bare JWT, which `redactConnectionSecretShapes` (made
 * for config shapes, `key=value` and JSON keys) leaves as they are. A proxy's
 * token is a JWT, and an HTTP client can quote its request headers.
 */
export function redactTokens(text: string): string {
   return text
      .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, "Bearer [REDACTED]")
      .replace(
         /\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]*/g,
         "[REDACTED]",
      );
}

function isUnresolvedTable(problem: LogMessage): boolean {
   return (
      problem.code === "failed-to-fetch-table-schema" &&
      problem.message === UNRESOLVED_TABLE_MESSAGE
   );
}

/** The connection named where `problem` points, as Malloy reports a table. */
async function connectionAt(
   problem: LogMessage,
   textOf: (url: string) => string | undefined | Promise<string | undefined>,
): Promise<string | undefined> {
   const at = problem.at;
   if (!at) return undefined;
   const line = (await textOf(at.url))?.split("\n")[at.range.start.line];
   const match = line?.slice(at.range.start.character).match(TABLE_CALL);
   return match ? (match[1] ?? match[2]) : undefined;
}

/**
 * Malloy's message lists every problem in order, so the k-th occurrence of the
 * bare text is the k-th problem carrying it, whatever its code; each one with
 * a replacement takes it.
 */
function replaceInOrder(
   message: string,
   replacements: (string | undefined)[],
): string {
   let k = 0;
   return message.replace(
      new RegExp(`: ${UNRESOLVED_TABLE_MESSAGE}$`, "gm"),
      (bare) => {
         const replacement = replacements[k++];
         return replacement === undefined ? bare : `: ${replacement}`;
      },
   );
}
