// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The reports of the models over a version's stored tables
 * (`materialization/serve/copy_report.ts`), each a small save beside its model's. A
 * bind reads them, and no model.
 */

import { copyReportKey } from "../../address/compiled_model_key";
import type { CopyReport, WrittenModel } from "../../materialization";
import type { SaveStore } from "./save_store";

/** The key of the report of `written`; undefined for a model that has none. */
export const reportKeyOf = (written: WrittenModel): string | undefined =>
   written.kind === "form" && written.block === 0
      ? copyReportKey(written.key)
      : undefined;

/** Each file that reads a bound table, with the report of its model over the tables. */
export const copyReportsOf = (
   written: readonly WrittenModel[],
   reports: ReadonlyMap<string, CopyReport> | undefined,
): { modelPath: string; report?: CopyReport }[] =>
   written.flatMap((one) =>
      one.kind === "form" && one.block === 0
         ? { modelPath: one.modelPath, report: reports?.get(one.key) }
         : [],
   );

/** The keys of all that is saved of `written`. */
export const savedKeysOf = (written: WrittenModel): string[] => {
   const report = reportKeyOf(written);
   return report ? [written.key, report] : [written.key];
};

export async function isSaved(
   store: Pick<SaveStore, "has">,
   written: WrittenModel,
): Promise<boolean> {
   for (const key of savedKeysOf(written)) {
      if (!(await store.has(key))) return false;
   }
   return true;
}

/**
 * By the key of its model, each report of `written` that can be read. One that is
 * damaged is deleted, so that the next bind makes it again.
 */
export async function copyReportsIn(
   store: Pick<SaveStore, "get" | "delete">,
   written: readonly WrittenModel[],
): Promise<Map<string, CopyReport>> {
   const reports = new Map<string, CopyReport>();
   for (const one of written) {
      const key = reportKeyOf(one);
      if (!key) continue;
      const read = await store.get(key);
      if (read.found) reports.set(one.key, read.value as CopyReport);
      else if (read.reason === "damaged") {
         await store.delete(key).catch(() => {});
      }
   }
   return reports;
}
