// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Why a publish can lack something, and whether it is refused for that though its host accepts it. */

import type { MissingInput } from "../../inputs/capture";
import type { MadeSave } from "./make_saves";

/**
 * A publish that nobody accepted is refused for each. For one that its host accepted
 * (`strict=false`), which places versions of 0.30.x too:
 *
 * - what Publisher or the compiler does not take by a rule of its own is `refused`,
 *   unless 0.30.x took it and only a rule for a new publish refuses it;
 * - what the database did not give is `accepted`, also a text that it says is wrong,
 *   and only the files that read it are refused, until a later try reads it.
 *
 * Beside each: what 0.30.0 answered with `strict=false`.
 */
export const PUBLISH_CAUSES = {
   /** Publisher does not allow the text or the path. 0.30.0: refused. */
   forbidden: "refused",
   /** A text names a connection that the environment does not have. 0.30.0: refused. */
   unconfigured_connection: "refused",
   /** The database gives no schema of a table: it is not there, or its login may not read it. 0.30.0: refused. */
   table_unreadable: "accepted",
   /** The same of an SQL text, which the database may not take. 0.30.0: refused. */
   sql_refused: "accepted",
   /** No column types came, or no answer for a schema: not in time, or its database was not reached. 0.30.0: refused for a schema, taken for a type. */
   not_finished: "accepted",
   /** It did not open, and its settings do not tell its dialect. 0.30.0: refused, where a schema was to be read on it. */
   connection_not_opened: "accepted",
   /** An output column of an SQL text has no name of its own. 0.30.0: taken. */
   unnamed_column: "accepted",
   /** A path or a text has a credential written into it. 0.30.0: taken. */
   credential: "accepted",
   /** An author's. 0.30.0: taken. */
   virtual_source: "accepted",
   /** 0.30.0: taken, and that file alone is refused. */
   text_not_compiled: "accepted",
} as const satisfies Record<string, "refused" | "accepted">;

export type PublishCause = keyof typeof PUBLISH_CAUSES;

export function causeOfInput({
   isForbidden,
   unnamed,
   reason,
}: MissingInput): PublishCause {
   if (isForbidden) return "forbidden";
   return unnamed ? "unnamed_column" : reason;
}

/** Of a file with no model. Undefined: its inputs say why, or its compile was cut short. */
export function causeOfFile(file: MadeSave): PublishCause | undefined {
   if (file.state === "failed") return "text_not_compiled";
   if (file.state !== "refused") return undefined;
   if (file.unconfigured) return "unconfigured_connection";
   return file.inputs.some(({ kind }) => kind === "connection")
      ? "connection_not_opened"
      : undefined;
}

export const refusesEach = (cause: PublishCause | undefined): boolean =>
   cause !== undefined && PUBLISH_CAUSES[cause] === "refused";
