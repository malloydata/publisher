// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The state of one input as `GET …/versions/{v}/inputs` tells it to the
 * operator: the judge's verdict, how old it is, and why the last check did
 * not finish.
 *
 * Pure: the contract, what checks have seen and the settings of the moment go
 * in. It reads nothing and starts no check.
 */

import type { components } from "../../api";
import { databaseBusyMarker } from "../../errors";
import { isAccessDenied } from "../../relation_errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
import type { FindingDraft } from "./binding_check";
import type { ContractRelease, InputContract } from "./contract";
import { operatorDetail, operatorFinding } from "./explanation";
import { type ConnectionNow, judge } from "./judge";
import type { InputObservations } from "./observations";

type InputRow = components["schemas"]["PackageInput"];

/** What `…/inputs` adds to an input's row, beside its `findings`. */
type InputState = Required<
   Pick<InputRow, "state" | "overdue" | "notRechecked">
> &
   Pick<InputRow, "checkedAt" | "changedAt" | "columns">;

/** The state of `input`, which the sources `readers` read, and its findings. */
export function inputStateOf(
   input: InputContract,
   readers: readonly string[],
   seen: ReturnType<InputObservations["seen"]>,
   connection: ConnectionNow,
   /**
    * A `.sql()` text that no check reads, as its database cannot describe it,
    * or not without compute. The contract does not say so: one of 0.30.x has
    * no native types for any `.sql()` text.
    */
   notRechecked: boolean,
   /** A check that began before this is overdue. */
   overdueBefore: Date,
   /** The release that captured the contract; undefined, one before 0.26.0. */
   capturedBy: ContractRelease | undefined,
): InputState & { findings: FindingDraft[] } {
   const still = { overdue: false, notRechecked, findings: [] };
   // Its files are the version's own, and never change.
   if (input.connectionName === PACKAGE_SANDBOX_CONNECTION) {
      return { state: "bound", ...still };
   }
   const verdict = judge(input, seen, connection, capturedBy);
   if (verdict.state === "waiting" && notRechecked) {
      return { state: "bound", ...still };
   }
   // What was seen under other settings, or by another reader, says nothing now.
   const counted =
      seen &&
      "identity" in connection &&
      seen.connectionIdentity === connection.identity &&
      seen.readerVersion === connection.readerVersion
         ? seen
         : undefined;
   const { checkedAt, changedAt } = counted ?? {};
   const finding = verdict.state === "broken" ? verdict.finding : undefined;
   return {
      state: verdict.state,
      overdue: checkedAt !== undefined && checkedAt < overdueBefore,
      notRechecked,
      ...(checkedAt ? { checkedAt: checkedAt.toISOString() } : {}),
      ...(changedAt ? { changedAt: changedAt.toISOString() } : {}),
      ...(finding?.kind === "columns" ? { columns: finding.columns } : {}),
      findings: readers.flatMap((reader) => [
         ...(finding ? [operatorFinding({ input, finding }, reader)] : []),
         ...(counted?.unfinished !== undefined
            ? [
                 unfinishedFinding(
                    input,
                    reader,
                    counted.lastAttempt,
                    counted.unfinished,
                 ),
              ]
            : []),
      ]),
   };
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
      why: "The input keeps the state it had. The next check may finish. If the database gave an error, the server's log has it, by connection and time.",
      detail: operatorDetail(input),
   };
}

/** By its text, since a reading keeps no error code. It chooses words, nothing else. */
const REFUSED_LOGIN =
   /authentication failed|login failed|incorrect username or password|access denied for user(?!.* to database)|\b(credentials?|token|password)\b.{0,80}\b(expired|invalid)/i;

function plainly(why: string): string {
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
