// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DatabaseBusyError,
   databaseBusyMarker,
   type MissingInputAnswer,
   saysLoginRefused,
} from "../../errors";
import { redactSecrets } from "../../redaction";
import type { FindingDraft } from "./binding_check";
import { isForNow, type MissingInput, type RefusedInput } from "./capture";
import { hasCredential } from "./embedded_credential";

/**
 * An input as a host or an operator is shown it: a table by its masked path,
 * or by `table:` where masking does not cover it, and a SQL text by `sql:`.
 */
export function shownInput({
   connectionName,
   kind,
   asked,
}: Pick<MissingInput, "connectionName" | "kind" | "asked">): {
   connectionName: string;
   handle: string;
} {
   const masked = redactSecrets(asked, "operator");
   const handle =
      kind === "sql" ? "sql:" : hasCredential(masked) ? "table:" : masked;
   return { connectionName, handle };
}

/** Those of `missing` that were not missing `before`. */
export function newlyMissing(
   missing: readonly MissingInput[],
   before: readonly MissingInput[],
): MissingInput[] {
   const nameOf = ({ connectionName, kind, asked, lacks }: MissingInput) =>
      JSON.stringify([connectionName, kind, asked, lacks]);
   const lacked = new Set(before.map(nameOf));
   return missing.filter((input) => !lacked.has(nameOf(input)));
}

/**
 * The handle that stands for a connection that did not open. The files that read it
 * did not get as far as naming a table, so there is no other to give.
 */
const CONNECTION_HANDLE = "connection:";

/**
 * What a version's contract waits for, as `GET …/contract` answers it: each
 * input once, by connection and handle, and each of `unopened`, the connections
 * that did not open. What the database said is not in it; the log has it.
 */
export function missingInputsAnswer({
   missing,
   unopened = [],
}: {
   missing: readonly MissingInput[];
   unopened?: readonly string[];
}): MissingInputAnswer[] {
   const byKey = new Map<string, MissingInputAnswer>();
   for (const answer of [
      ...missing.map((input) => ({
         ...shownInput(input),
         reason: input.reason,
      })),
      ...unopened.map((connectionName) => ({
         connectionName,
         handle: CONNECTION_HANDLE,
         reason: "not_finished" as const,
      })),
   ]) {
      byKey.set(
         JSON.stringify([answer.connectionName, answer.handle, answer.reason]),
         answer,
      );
   }
   return [...byKey]
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .map(([, answer]) => answer);
}

/**
 * Throws, for the caller to try again, when one of `missing` was not read because
 * its database had no room or was not reached: nothing of the package is wrong then.
 */
export function throwIfBusy(
   missing: readonly Pick<
      MissingInput,
      "connectionName" | "detail" | "isForbidden"
   >[],
): void {
   const waits = missing.filter(
      ({ detail, isForbidden }) => !isForbidden && detail && isForNow(detail),
   );
   const busy =
      waits.find(({ detail }) => databaseBusyMarker(detail!)) ?? waits[0];
   if (busy) throw new DatabaseBusyError(busy.connectionName, busy.detail!);
}

/** What the database did not say in full. */
export const NOT_FINISHED = {
   code: "load-check-incomplete",
   said: "could not be read in full",
   why: "A publish records the columns of everything it reads, and the database did not give them this time. Publish again.",
};

const REFUSED: Record<
   RefusedInput["reason"],
   { code: string; said: string; why: string }
> = {
   table_unreadable: {
      code: "load-table-missing",
      said: "is gone or could not be read",
      why: "A publish records the columns of every table it reads. Restore the table, or let the connection's login read it, and publish again.",
   },
   sql_refused: {
      code: "load-sql-refused",
      said: "was refused by its database",
      why: "A publish records the columns of every SQL text it reads. Change the text, and publish again.",
   },
   not_finished: NOT_FINISHED,
};

/** What Publisher itself does not allow: no database was asked. */
const FORBIDDEN = {
   said: "is not allowed by Publisher",
   why: "Publisher refuses it whatever its database holds. Change the model, and publish again.",
};

const HOLDS_CREDENTIAL = {
   said: "has a credential written into it",
   why: "A credential does not belong in a model. Change the model, and publish again.",
};

/**
 * Why an input refuses a new publish: for its author, with credentials masked. With
 * its `files`, it is for the answer to the publish alone.
 */
export function inputRefused(input: RefusedInput): FindingDraft {
   if (input.unnamed) return unnamedColumns(input);
   const { connectionName, kind, asked, reason, detail, files = [] } = input;
   const { code, said, why } = {
      ...REFUSED[reason],
      ...(input.isForbidden && {
         ...FORBIDDEN,
         code: REFUSED.sql_refused.code,
      }),
      ...(input.holdsCredential && HOLDS_CREDENTIAL),
   };
   const table = redactSecrets(asked, "operator");
   const read =
      files.length > 0
         ? `, which ${files.join(", ")} ${files.length === 1 ? "reads" : "read"},`
         : "";
   return {
      scope: "package",
      cause: "origin",
      code,
      severity: "error",
      message: `${kind === "table" ? `Table ${JSON.stringify(table)}` : "An SQL text"} on connection ${connectionName}${read} ${said}.`,
      why: detail === undefined ? why : `${why} ${detail}`,
      detail: {
         connection: connectionName,
         ...(kind === "table" ? { table } : {}),
      },
   } as FindingDraft;
}

/** Whether the database rejected the connection's login when `input` was read. */
const isLoginRefused = ({
   kind,
   asked,
   detail,
   isForbidden,
   holdsCredential,
}: RefusedInput): boolean =>
   !isForbidden &&
   !holdsCredential &&
   detail !== undefined &&
   saysLoginRefused(detail, kind === "table" ? asked : undefined);

/** What to do once the connection's credentials are right, by what was refused. */
const AFTER_LOGIN = {
   publish: "publish again",
   reload: "reload the package",
   run: "run again",
};

/**
 * Why each of `inputs` is refused: those of a new publish, those that a reload
 * newly cannot read, or those of a file that a run goes without. A login that
 * a database rejected is said once for its connection, in the place of the
 * first input read through it, with what the database said of that one: the
 * inputs are not what is wrong. An input of that connection that failed for
 * another reason keeps its own finding.
 */
export function refusedFindings(
   inputs: readonly RefusedInput[],
   refused: keyof typeof AFTER_LOGIN = "publish",
): FindingDraft[] {
   const said = new Set<string>();
   return inputs.flatMap((input) => {
      if (!isLoginRefused(input)) return [inputRefused(input)];
      const { connectionName: connection, reason, detail } = input;
      if (said.has(connection)) return [];
      said.add(connection);
      const count = inputs.filter(
         (other) =>
            other.connectionName === connection && isLoginRefused(other),
      ).length;
      // Of `inputs` only: a reload and a run are given some of the package's.
      const unread =
         count === 1
            ? "One input read through it was not read."
            : `${count} inputs read through it were not read.`;
      return [
         {
            scope: "package",
            cause: "connection",
            // That of the first input: no code is new.
            code: REFUSED[reason].code,
            severity: "error",
            message: `Connection ${connection} could not sign in to its database, which rejected its login.`,
            why: `${unread} Check the credentials of the connection, and ${AFTER_LOGIN[refused]}. The database said: ${detail}`,
            detail: { connection },
         } as FindingDraft,
      ];
   });
}

/** Why a connection that did not open refuses what reads it. */
export const connectionRefused = (
   connection: string,
   why: string,
): FindingDraft =>
   ({
      scope: "package",
      cause: "connection",
      code: NOT_FINISHED.code,
      severity: "error",
      message: `Connection ${connection} could not be opened.`,
      why: `${NOT_FINISHED.why} ${why}`,
      detail: { connection },
   }) as FindingDraft;

/** Why an SQL text with output columns that have no name of their own refuses a new publish. */
function unnamedColumns({
   connectionName: connection,
   unnamed: columns = [],
   reader,
}: RefusedInput): FindingDraft {
   const said = columns.map(({ position, readAs }) =>
      readAs === undefined
         ? String(position)
         : `${position} (read as ${JSON.stringify(redactSecrets(readAs))})`,
   );
   const where = reader
      ? ` that ${reader.kind} ${reader.name} in ${reader.path} reads`
      : "";
   const [some, lack] =
      columns.length === 1
         ? ["Output column", "has no name of its own"]
         : ["Output columns", "have no names of their own"];
   return {
      scope: "source",
      cause: "model_text",
      code: REFUSED.sql_refused.code,
      severity: "error",
      message: `${some} ${said.join(", ")} of the SQL text${where} on connection ${connection} ${lack}.`,
      why: "Publisher finds each output column again by its name. Add `AS <name>` to the expression in the SQL text, and publish again.",
      ...(reader ? { location: { sourceName: reader.name } } : {}),
      detail: { connection },
   } as FindingDraft;
}

/**
 * What a published version says of each of `missing` that has such a column: its
 * sources answer, and no check can tell whether the column is still there.
 */
export const unnamedInPublished = (
   missing: readonly MissingInput[],
): FindingDraft[] =>
   missing
      .filter(({ unnamed }) => unnamed)
      .map(
         (input) =>
            ({
               ...unnamedColumns(input),
               code: "load-sql-column-unnamed",
               severity: "warn",
               why: "The source answers, but Publisher finds an output column again by its name, so no check can tell whether this one is still there. Add `AS <name>` to the expression in the SQL text, and publish a new version.",
            }) as FindingDraft,
      );
