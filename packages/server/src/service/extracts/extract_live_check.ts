// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The comparison of an extract's build with its live query. The two sides are
 * compiled in the job that makes a version's saves, or by the binder
 * (`ExtractBinder.liveMismatch`), and judged here. A version's file keeps the verdict.
 */

import { gatePlan, modelDefGateGraph } from "../governance/gate_plan";
import {
   givensReachedByName,
   givensUsedBy,
   type PreparedQueryView,
   structsHeldBy,
} from "../model/ir/prepared_query";
import { postgresSQLAsSource } from "../materialization/domain/collation";
import { EXTRACT_GATE_REFUSAL } from "../materialization/domain/gate_refusal";
import {
   callerDependentMessage,
   type ExtractDeclaration,
   gatedWhat,
} from "./extract_scan";

/** What the words of a refusal are made of. */
export type ComparedExtract = Pick<
   ExtractDeclaration,
   "queryName" | "namedTwice"
>;

/** The two sides, compiled. */
export interface LiveSides {
   /** The extract's own query, wrapped as its build wraps it. */
   stored: { sql: string; connection: string };
   live: { sql: string; connection: string };
   perCaller: ReturnType<typeof perCallerRead>;
}

/** Why an extract is refused alone. */
export interface LiveMismatch {
   code: string;
   message: string;
}

/** The verdict on one extract, by {@link ComparedQuery.id}. No `mismatch`: the two match. */
interface LiveVerdict {
   id: string;
   mismatch?: LiveMismatch;
}

/**
 * Raised with each change of what {@link mismatchIn} or {@link perCallerRead} finds, or
 * of how the two sides are compiled: a verdict of an earlier one is not read, and the
 * extract is compared again. extract_live_check.spec.ts fails when the code changes.
 */
export const LIVE_CHECK = 1;

/** The verdicts that a version's file keeps. */
export interface KeptVerdicts {
   check: number;
   verdicts: readonly LiveVerdict[];
}

/** Whether `kept`, read from a disk, is whole: in part, it would say that an extract has no verdict. */
export function isKeptVerdicts(kept: unknown): kept is KeptVerdicts {
   const { check, verdicts } = (kept ?? {}) as Partial<KeptVerdicts>;
   return (
      typeof check === "number" &&
      Array.isArray(verdicts) &&
      verdicts.every(
         (each: Partial<LiveVerdict> | null) =>
            typeof each?.id === "string" &&
            (each.mismatch === undefined ||
               (typeof each.mismatch?.code === "string" &&
                  typeof each.mismatch.message === "string")),
      )
   );
}

/** Why the extract `d` is refused where the two sides differ in `what`. */
export function storedCopyInvalid(
   d: ComparedExtract,
   what: string,
): LiveMismatch {
   const repair = d.namedTwice
      ? `${d.namedTwice.map((t) => `${t.name} is declared or imported in ${t.modelPaths.join(" and in ")}`).join(", ")}: give each its own name`
      : "give each source, query and import it reads a name no other file declares";
   return {
      code: "extract-invalid",
      message: `${d.queryName}'s stored copy does not match what a live query reads: ${what}. An extract's query is compiled apart from its file, where a name can stand for another file's definition; ${repair}`,
   };
}

/** Why the live query of `d` may not be compared at all; undefined where it may. */
export function perCallerMismatch(
   d: ComparedExtract,
   perCaller: LiveSides["perCaller"],
): LiveMismatch | undefined {
   if ("unknown" in perCaller) return storedCopyInvalid(d, perCaller.unknown);
   if (perCaller.what === undefined) return undefined;
   return {
      code: EXTRACT_GATE_REFUSAL,
      message: callerDependentMessage(d.queryName, perCaller.what),
   };
}

/** Why `d`'s text does not match what a live query reads; undefined where it does. */
export function mismatchIn(
   d: ComparedExtract,
   { stored, live, perCaller }: LiveSides,
): LiveMismatch | undefined {
   const ofCaller = perCallerMismatch(d, perCaller);
   if (ofCaller) return ofCaller;
   if (stored.connection !== live.connection) {
      return storedCopyInvalid(
         d,
         `it reads ${stored.connection}, and a live query reads ${live.connection}`,
      );
   }
   if (stored.sql === postgresSQLAsSource(live.sql)) return undefined;
   return storedCopyInvalid(
      d,
      d.namedTwice
         ? "their SQL is not the same"
         : "their SQL is not the same. Where a source it reads declares a parameter again that the source it is built on also has, with another default, pass that one on by name (base(p is p)), or write its value where the extract reads the source",
   );
}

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
