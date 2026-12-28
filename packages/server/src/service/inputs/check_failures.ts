// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Why a check could not read some inputs, or a part of one, in the database's own words, for the
 * server's log: whoever is told only that a check did not finish is sent here.
 */

import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import type { InputName, Reading } from "./read_inputs";

/**
 * One warning for each error, however many inputs it hit, so a database that
 * is down fills no log. It names the first table. A `.sql()` text can hold
 * data, so of that only its kind is told, and only the first line of its error:
 * the lines after it quote the statement. The first may still name a part of it.
 */
export function logUnread(
   environmentId: string,
   connectionName: string,
   readings: readonly { input: InputName; reading: Reading }[],
   /** Of a package's own files, whose connection every package has by that name. */
   version?: { packageName: string; versionId: string },
): void {
   const unread = new Map<
      string,
      { willRetry: boolean; error: string; inputs: InputName[] }
   >();
   for (const { input, reading } of readings) {
      const willRetry = "notFinished" in reading;
      const why = willRetry
         ? reading.notFinished
         : "columns" in reading
           ? reading.refused
           : undefined;
      if (why === undefined) continue;
      const error = redactSecrets(
         input.kind === "sql" ? why.trim().split(/[\r\n]/, 1)[0] : why,
         "operator",
      );
      const key = JSON.stringify([willRetry, error]);
      const same = unread.get(key);
      if (same) same.inputs.push(input);
      else unread.set(key, { willRetry, error, inputs: [input] });
   }
   for (const { willRetry, error, inputs } of unread.values()) {
      const table = inputs.find(({ kind }) => kind === "table");
      logger.warn(
         willRetry
            ? "A check of inputs did not finish"
            : "A check of inputs got only a part of what it asked for",
         {
            environmentId,
            connectionName,
            ...version,
            inputCount: inputs.length,
            kind: table ? "table" : "sql",
            ...(table ? { table: redactSecrets(table.asked, "operator") } : {}),
            error,
         },
      );
   }
}
