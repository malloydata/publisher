// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What of an extract's live query depends on its caller: a part of the
 * comparison of that query with the extract's build
 * (`ExtractBinder.liveMismatch`).
 */

import { gatePlan, modelDefGateGraph } from "../governance/gate_plan";
import {
   givensReachedByName,
   givensUsedBy,
   type PreparedQueryView,
   structsHeldBy,
} from "../model/ir/prepared_query";
import { gatedWhat } from "./extract_scan";

/**
 * The first access gate on a source the compiled `query` reads, at any depth
 * (its own source, a join's, an embedded query's, and each one those derive
 * from), or undefined.
 */
function gateReadBy(
   view: PreparedQueryView,
): { source: string; route: string } | undefined {
   const graph = modelDefGateGraph(view.modelDef);
   for (const source of structsHeldBy(view)) {
      const { steps } = gatePlan(source, graph, { composite: "anyMember" });
      for (const step of steps) {
         if (step.kind === "gate") {
            return { source: step.label, route: step.route };
         }
      }
   }
   return undefined;
}

/**
 * What of the compiled query of `view` depends on its caller, a gate or a
 * given, or that it could not be told. `taken` names the givens Malloy's public
 * answer says it takes (`PreparedQuery.givens`), should its private list go.
 */
export function perCallerRead(
   view: PreparedQueryView,
   taken: Iterable<string>,
): { what?: string } | { unknown: string } {
   const used = givensUsedBy(view);
   if (used === undefined) {
      return { unknown: "the givens a live query reads cannot be told" };
   }
   try {
      const gate = gateReadBy(view);
      if (gate) return { what: gatedWhat(gate.source, gate.route) };
   } catch {
      return { unknown: "the gates a live query reads cannot be told" };
   }
   const [given] = [...used, ...taken, ...givensReachedByName(view)];
   return given === undefined ? {} : { what: `the given $${given}` };
}
