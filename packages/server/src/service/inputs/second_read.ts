// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a reading has to be made again before it is recorded. Pure.
 *
 * A table that is being swapped is missing for a moment, and its catalog may
 * miss it, or a column of it, a moment longer or shorter than a read of it
 * does. So whatever says for the first time that the table or a column is not
 * there is not believed yet (connection_checks.ts).
 */

import { columnNamed } from "../materialization/domain/column_diff";
import { isPseudoColumn } from "./contract";
import { isGone, newestCatalog, type Observation } from "./judge";
import { foundBy } from "./observations";
import type { InputName, Reading } from "./read_inputs";

/** Whether `reading` lacks the table, or a column that somebody reads, and `last` did not. */
export function lacksMore(
   { columns: needed = [] }: InputName,
   reading: Reading,
   /** What was found before, of the same place and by the same reader. */
   last: Observation | undefined,
   dialect: string | undefined,
): boolean {
   if ("gone" in reading) return last?.checkedAt === undefined || !isGone(last);
   const catalog =
      "notFinished" in reading ? reading.listed : foundBy(reading).catalog;
   const listed = last && newestCatalog(last);
   // Of a catalog that gave no answer, nothing new is known.
   if (catalog === undefined || listed === null) return false;
   if (catalog === null) return !last || !isGone(last);
   const isMissing = (name: string): boolean =>
      !columnNamed(catalog, name) && !isPseudoColumn(dialect, name);
   const wasMissing = (name: string): boolean =>
      !!listed && !columnNamed(listed, name);
   return [
      ...needed.map(({ name }) => name),
      ...("columns" in reading ? reading.columns : []).map(({ name }) => name),
   ].some((name) => isMissing(name) && !wasMissing(name));
}
