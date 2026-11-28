// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-leg failure containment for one model file's plan. A model's tables
 * are planned by several legs (the `#(materialize)` companion, persisted views
 * and queries, rollups, and the `#@ persist` walk); a throw in one leg must
 * cost only that leg's sources in that file, never the package's whole plan.
 *
 * {@link runContainedLeg} runs a leg against a checkpoint of the plan parts:
 * when the leg throws, everything it added is taken back, so a half-planned
 * leg leaves nothing behind, and the sources it would have planned are
 * reported as omitted under the leg's code, which tells a host that the plan
 * is incomplete for them rather than that they left it.
 *
 * A cancelled build is not a leg failure: it propagates.
 */

import { BuildCancelledError } from "../domain/build_cancelled";
import type { Omission } from "../domain/omitted_sources";
import {
   companionFailure,
   companionOmissions,
   type CompanionFailure,
} from "../text/generated_files";

/**
 * The parts of a build plan a leg writes into. Structural, so this module
 * needs nothing from `build_plan.ts`.
 */
export interface ContainedParts {
   builds: unknown[];
   tables: Record<string, unknown>;
   droppedPersistSources: unknown[];
   annotationFindings: unknown[];
   modelGateLines: {
      preaggregate: unknown[];
      nearMiss: unknown[];
      nameProblems: unknown[];
   };
   persistedViews: Record<string, unknown>;
   omittedSources: Omission[];
   accessReads: string[];
   stringCapabilityReads: Record<string, string>;
}

/**
 * A checkpoint of `parts`: calling the result puts every field back as it
 * was, in place (callers hold `parts` itself). Arrays are only appended to
 * and objects only assigned to by a leg, so copying each is enough.
 */
export function checkpointParts(parts: ContainedParts): () => void {
   const saved = {
      builds: [...parts.builds],
      tables: { ...parts.tables },
      droppedPersistSources: [...parts.droppedPersistSources],
      annotationFindings: [...parts.annotationFindings],
      preaggregate: [...parts.modelGateLines.preaggregate],
      nearMiss: [...parts.modelGateLines.nearMiss],
      nameProblems: [...parts.modelGateLines.nameProblems],
      persistedViews: { ...parts.persistedViews },
      omittedSources: [...parts.omittedSources],
      accessReads: parts.accessReads,
      stringCapabilityReads: { ...parts.stringCapabilityReads },
   };
   const refill = <T>(into: T[], from: T[]) => {
      into.length = 0;
      into.push(...from);
   };
   const reassign = <T>(into: Record<string, T>, from: Record<string, T>) => {
      for (const key of Object.keys(into)) delete into[key];
      Object.assign(into, from);
   };
   return () => {
      refill(parts.builds, saved.builds);
      reassign(parts.tables, saved.tables);
      refill(parts.droppedPersistSources, saved.droppedPersistSources);
      refill(parts.annotationFindings, saved.annotationFindings);
      refill(parts.modelGateLines.preaggregate, saved.preaggregate);
      refill(parts.modelGateLines.nearMiss, saved.nearMiss);
      refill(parts.modelGateLines.nameProblems, saved.nameProblems);
      reassign(parts.persistedViews, saved.persistedViews);
      refill(parts.omittedSources, saved.omittedSources);
      parts.accessReads = saved.accessReads;
      reassign(parts.stringCapabilityReads, saved.stringCapabilityReads);
   };
}

/** One leg of a model file's plan, for {@link runContainedLeg}. */
export interface PlanLeg {
   /** Which leg, which picks its omission code. */
   kind: CompanionFailure["kind"];
   /**
    * The file every source the leg plans is declared under (the URL after
    * the `@` of their sourceIDs): reported, standing for all of them, when
    * the leg cannot name them.
    */
   file: string;
   /**
    * The sourceIDs the leg would have planned, when the file can name them.
    * Read only when the leg failed; a throw here falls back to `file`.
    */
   sourceIDs?: () => Iterable<string>;
}

/** How a contained leg came out. */
export type LegOutcome<T> =
   | { ok: true; value: T }
   | { ok: false; failure: CompanionFailure; omitted: Omission[] };

/**
 * Run `leg` over `parts`. When it throws, `parts` is restored to the
 * checkpoint taken before it ran and the outcome carries the failure and the
 * omissions the caller records; a {@link BuildCancelledError} is rethrown.
 */
export async function runContainedLeg<T>(
   parts: ContainedParts,
   leg: PlanLeg,
   run: () => Promise<T>,
): Promise<LegOutcome<T>> {
   const restore = checkpointParts(parts);
   try {
      return { ok: true, value: await run() };
   } catch (error) {
      if (error instanceof BuildCancelledError) throw error;
      restore();
      let omitted: Omission[];
      try {
         omitted = leg.sourceIDs
            ? companionOmissions(leg.kind, { sourceIDs: leg.sourceIDs() })
            : companionOmissions(leg.kind, {
                 file: leg.file,
                 names: undefined,
              });
      } catch {
         omitted = companionOmissions(leg.kind, {
            file: leg.file,
            names: undefined,
         });
      }
      return { ok: false, failure: companionFailure(leg.kind, error), omitted };
   }
}
