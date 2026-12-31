// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether stored tables may answer a query under an access rule: each field that any
 * condition of it compares must be a column of a real table, carried unchanged and
 * compared by value (`reads/access_terms.ts`).
 */

import {
   type PreparedQueryView,
   readPreparedQuery,
} from "../../model/ir/prepared_query";
import type { ModelFacts } from "../../model/version_facts";
import type { Snapshot } from "../domain/binding";
import { recordedRealColumns } from "../domain/column_contract";
import { areReal } from "../domain/real_tables";
import { accessTermsOf } from "../reads/access_terms";
import { stringCapabilitiesOf } from "./source_capability";

export async function storedMayAnswer(
   query: { getPreparedQuery(): Promise<unknown> },
   asked: {
      /** The compiled conditions of the gates on its entry point. Undefined: not known. */
      gates: readonly unknown[] | undefined;
      isProtected(given: string): boolean;
      facts: ModelFacts | undefined;
      snapshot: Pick<Snapshot, "contracts"> | undefined;
   },
): Promise<boolean> {
   const { gates, isProtected, facts, snapshot } = asked;
   if (!gates) return false;
   let view: PreparedQueryView;
   try {
      view = await readPreparedQuery(query);
   } catch {
      return false;
   }
   const terms = accessTermsOf(view, gates, isProtected);
   if (terms === "none") return true;
   if (terms === "computed") return false;
   if (terms.length === 0) return true;
   const connections = (await stringCapabilitiesOf(facts))?.connections;
   return areReal(
      terms,
      (name) => connections?.get(name)?.realTables,
      recordedRealColumns(snapshot?.contracts?.values() ?? []),
   );
}
