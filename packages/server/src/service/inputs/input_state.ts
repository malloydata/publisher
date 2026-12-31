// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The state of one input as `GET …/versions/{v}/inputs` tells it to the
 * operator: the judge's verdict, how old it is, and why the last check did
 * not finish.
 *
 * Pure: the checker's state goes in. It reads nothing and starts no check.
 */

import type { components } from "../../api";
import { databaseBusyMarker } from "../../errors";
import { isAccessDenied } from "../../relation_errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import { findingWording } from "../../finding_wording";
import { regexRefusalAdvice } from "../duckdb/duckdb_old_sql_forms";
import { type FindingDraft, remappedWhy } from "./binding_check";
import type { InputState } from "./checker";
import type { ContractRelease, InputContract } from "./contract";
import type { Tolerated } from "./judge";
import { operatorDetail, operatorFindings } from "./explanation";
import { refusesAlways } from "./policy";

type InputRow = components["schemas"]["PackageInput"];

/** How an input of a held version stands, as `GET …/inputs` says it. */
export type InputStanding = Pick<
   InputRow,
   | "connectionName"
   | "handle"
   | "state"
   | "overdue"
   | "checkedAt"
   | "changedAt"
   | "columns"
> & {
   /** Bound now, and refused by a check since the version was loaded. */
   healed?: true;
   /** Broken in a way that refuses where breaks are only reported, too. */
   refusesAlways?: true;
};

/** `state` of `input`, for an operator. */
export function standingOf(
   { connectionName, handle }: InputContract,
   { verdict, overdue, checkedAt, changedAt }: InputState,
): InputStanding {
   const finding = verdict.state === "broken" ? verdict.finding : undefined;
   return {
      connectionName,
      handle,
      state: verdict.state,
      overdue: overdue === true,
      ...(checkedAt ? { checkedAt: checkedAt.toISOString() } : {}),
      ...(checkedAt && changedAt ? { changedAt: changedAt.toISOString() } : {}),
      ...(finding && refusesAlways(finding)
         ? { refusesAlways: true as const }
         : {}),
      ...(finding?.kind === "columns"
         ? {
              columns: finding.columns.map(({ name, expected, found }) => ({
                 name,
                 expected,
                 ...(found === undefined ? {} : { found }),
              })),
           }
         : {}),
   };
}

/**
 * What an operator is told of `input`, once for each source of `readers`. Of a
 * column that the input gained, only those of `plainReaders`: the others name
 * the columns they read by a declared type.
 */
export function findingsOf(
   input: InputContract,
   readers: readonly string[],
   { verdict, lastAttempt, unfinished }: InputState,
   capturedBy?: ContractRelease,
   plainReaders: readonly string[] = readers,
): FindingDraft[] {
   const { widened, narrowed, remapped, imprecise, added }: Tolerated =
      verdict.state === "bound"
         ? verdict
         : (verdict.state === "broken" && verdict.beside) || {};
   return readers.flatMap((reader) => [
      ...(verdict.state === "broken"
         ? operatorFindings(
              { input, finding: verdict.finding, capturedBy },
              reader,
           )
         : []),
      ...changeFinding(input, reader, WIDENED, widened),
      ...changeFinding(input, reader, NARROWED, narrowed),
      ...changeFinding(input, reader, REMAPPED, remapped).map((finding) => ({
         ...finding,
         cause: "contract" as const,
         why: remappedWhy(capturedBy),
         detail: {
            ...finding.detail,
            ...(capturedBy ? { capturedBy } : {}),
         },
      })),
      ...changeFinding(input, reader, IMPRECISE, imprecise),
      ...(plainReaders.includes(reader)
         ? addedFinding(input, reader, added)
         : []),
      ...(unfinished !== undefined && lastAttempt
         ? [unfinishedFinding(input, reader, lastAttempt, unfinished)]
         : []),
   ]);
}

/** Whether {@link findingsOf} has nothing to say of an input in this state, whoever reads it. */
export const saysNothing = ({ verdict, unfinished }: InputState): boolean =>
   unfinished === undefined &&
   (verdict.state === "waiting" ||
      (verdict.state === "bound" &&
         [
            verdict.widened,
            verdict.narrowed,
            verdict.remapped,
            verdict.imprecise,
            verdict.added,
         ].every((columns = []) => columns.length === 0)));

/** Whether a load's finding says what {@link findingsOf} says from the checks: it is of an input. */
export const isToldByChecks = ({
   detail,
}: Pick<FindingDraft, "detail">): boolean => detail?.virtualName !== undefined;

const WIDENED = "load-type-field-widened";
const NARROWED = "load-type-field-narrowed";
const REMAPPED = "load-type-field-remapped";
const IMPRECISE = "load-type-field-precision";

/** What a check says of the types of `columns` of `input`, which refuses nothing. */
function changeFinding(
   input: InputContract,
   sourceName: string,
   code: string,
   columns: readonly string[] = [],
): FindingDraft[] {
   if (columns.length === 0) return [];
   return [
      {
         scope: "source",
         severity: "warn",
         cause: "origin",
         code,
         location: { sourceName },
         ...findingWording(code, sourceName),
         detail: { ...operatorDetail(input), tableColumns: [...columns] },
      },
   ];
}

/** That `input` has columns that the version was not published with. */
function addedFinding(
   input: InputContract,
   sourceName: string,
   columns: readonly string[] = [],
): FindingDraft[] {
   if (columns.length === 0) return [];
   const code = "load-input-columns-added";
   const { message, why } = findingWording(code, sourceName);
   return [
      {
         scope: "source",
         severity: "info",
         cause: "origin",
         code,
         location: { sourceName },
         message,
         why: `${why} Added: ${columns.join(", ")}.`,
         detail: { ...operatorDetail(input), columnsAdded: [...columns] },
      },
   ];
}

/** That the last check did not finish. The database's own words stay in the server's log. */
function unfinishedFinding(
   input: InputContract,
   sourceName: string,
   triedAt: Date,
   why: string,
): FindingDraft {
   return {
      scope: "source",
      severity: "warn",
      cause: "connection",
      code: "load-check-incomplete",
      location: { sourceName },
      message: `The last check of an input of source ${sourceName}, at ${triedAt.toISOString()}, did not finish: ${plainly(why)}.`,
      why:
         regexRefusalAdvice(why) === undefined
            ? "The input keeps the state it had. The next check may finish. If the database gave an error, the server's log has it, by connection and time."
            : "The input keeps the state it had. No check of it finishes until a new version without that match is published.",
      detail: operatorDetail(input),
   };
}

/** By its text, since a reading keeps no error code. It chooses words, nothing else. */
const REFUSED_LOGIN =
   /authentication failed|login failed|incorrect username or password|access denied for user(?!.* to database)|\b(credentials?|token|password)\b.{0,80}\b(expired|invalid)/i;

function plainly(why: string): string {
   const write = regexRefusalAdvice(why);
   if (write !== undefined) {
      return `its connection refuses a regular expression match that the input's SQL uses, since its database does not accept the setting that makes it match the whole text, and no later check finishes while the SQL holds it. ${write}, and publish the package again as a new version`;
   }
   if (REFUSED_LOGIN.test(why)) {
      return "the database refused the connection's login, or its credentials have expired";
   }
   if (isAccessDenied(new Error(why)) || /access denied for user/i.test(why)) {
      return "the database did not let the connection's login read it";
   }
   if (
      databaseBusyMarker(why) !== undefined ||
      isTransientDatabaseMessage(why)
   ) {
      return "the database was busy or could not be reached";
   }
   return "the database gave an error, or its catalog does not list the input's columns";
}
