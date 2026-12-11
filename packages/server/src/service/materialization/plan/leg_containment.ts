// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-leg failure containment for one model file's plan. A model's tables
 * are planned by several legs (the `#(materialize)` companion, persisted views
 * and queries, rollups, and the `#@ persist` walk); a throw in one leg must
 * cost only that leg's sources in that file, never the package's whole plan.
 *
 * {@link runContainedLeg} runs a leg against a checkpoint of the plan parts:
 * when the leg throws, what it planned is taken back, so a half-planned leg
 * leaves no table behind, and the sources it would have planned are reported
 * as omitted under the leg's code, which tells a host that the plan is
 * incomplete for them rather than that they left it. A malformed finding the
 * leg wrote before it threw is kept: an invalid annotation fails the load
 * whatever happened to the leg that read it.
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
interface ContainedParts {
   builds: unknown[];
   tables: Record<string, unknown>;
   annotationFindings: { outcome?: string }[];
   modelGateLines: {
      nearMiss: unknown[];
      nameProblems: unknown[];
   };
   persistedViews: Record<string, unknown>;
   persistedQueries: Record<string, unknown>;
   foldSiblings: Record<string, unknown>;
   omittedSources: Omission[];
   accessReads: string[];
}

/**
 * `record`, behind a proxy that notes each key's value before its first
 * write, so the writes can be taken back. `undo` restores those keys in the
 * record itself: the proxy is only held while the leg runs.
 */
function journaled<T>(record: Record<string, T>): {
   proxy: Record<string, T>;
   undo(): void;
   /** Each key written, with the value the leg left there. */
   written(): Record<string, T>;
} {
   const prior = new Map<string, { had: boolean; value: T | undefined }>();
   const note = (key: string | symbol) => {
      if (typeof key !== "string" || prior.has(key)) return;
      prior.set(key, {
         had: Object.prototype.hasOwnProperty.call(record, key),
         value: record[key],
      });
   };
   const proxy = new Proxy(record, {
      set(target, key, value) {
         note(key);
         return Reflect.set(target, key, value);
      },
      deleteProperty(target, key) {
         note(key);
         return Reflect.deleteProperty(target, key);
      },
      defineProperty(target, key, descriptor) {
         note(key);
         return Reflect.defineProperty(target, key, descriptor);
      },
   });
   return {
      proxy,
      written: () =>
         Object.fromEntries(
            [...prior.keys()]
               .filter((key) =>
                  Object.prototype.hasOwnProperty.call(record, key),
               )
               .map((key) => [key, record[key]]),
         ),
      undo: () => {
         for (const [key, { had, value }] of prior) {
            if (had) record[key] = value as T;
            else delete record[key];
         }
      },
   };
}

/** What {@link checkpointParts} returns. */
interface Checkpoint {
   /**
    * Take back what the leg wrote, except what must outlive it: a malformed
    * finding (an invalid annotation fails the load whether or not the leg
    * that read it went on to plan), the dropped `#@ persist` sources that go
    * with those findings, and the model's load-failure lines.
    */
   restore(): Record<string, unknown>;
   /** Keep what the leg wrote. */
   release(): void;
}

/**
 * A checkpoint of `parts`, by deltas: the lengths of its lists, which a leg
 * only appends to, and a journal of the keys a leg writes in its records,
 * which hold `parts`' records behind proxies until restored or released.
 * Costs what the leg writes, not the size of the plan.
 */
export function checkpointParts(parts: ContainedParts): Checkpoint {
   const lengths = {
      builds: parts.builds.length,
      annotationFindings: parts.annotationFindings.length,
      omittedSources: parts.omittedSources.length,
   };
   const accessReads = parts.accessReads;
   const raw = {
      tables: parts.tables,
      persistedViews: parts.persistedViews,
      persistedQueries: parts.persistedQueries,
      foldSiblings: parts.foldSiblings,
   };
   const tables = journaled(raw.tables);
   const persistedViews = journaled(raw.persistedViews);
   const persistedQueries = journaled(raw.persistedQueries);
   const foldSiblings = journaled(raw.foldSiblings);
   parts.tables = tables.proxy;
   parts.persistedViews = persistedViews.proxy;
   parts.persistedQueries = persistedQueries.proxy;
   parts.foldSiblings = foldSiblings.proxy;
   const release = () => {
      parts.tables = raw.tables;
      parts.persistedViews = raw.persistedViews;
      parts.persistedQueries = raw.persistedQueries;
      parts.foldSiblings = raw.foldSiblings;
   };
   return {
      release,
      restore: () => {
         release();
         const planned = tables.written();
         tables.undo();
         persistedViews.undo();
         persistedQueries.undo();
         foldSiblings.undo();
         parts.builds.length = lengths.builds;
         parts.omittedSources.length = lengths.omittedSources;
         const findings = parts.annotationFindings.splice(
            lengths.annotationFindings,
         );
         parts.annotationFindings.push(
            ...findings.filter((f) => f.outcome === "malformed"),
         );
         parts.accessReads = accessReads;
         return planned;
      },
   };
}

/** One leg of a model file's plan, for {@link runContainedLeg}. */
interface PlanLeg {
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
   /**
    * Caches shared with the package's other models that the leg may fill
    * (compiled companions, key-check compilers): an entry the leg added is
    * dropped when it fails, so no later model reads what it half-planned.
    */
   caches?: Map<string, unknown>[];
}

/** How a contained leg came out. */
export type LegOutcome<T> =
   | { ok: true; value: T }
   | {
        ok: false;
        failure: CompanionFailure;
        omitted: Omission[];
        /**
         * The tables the leg had planned when it threw, taken back: what an
         * invalid declaration on one of them is still read from.
         */
        rolledBack: Record<string, unknown>;
     };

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
   const checkpoint = checkpointParts(parts);
   const cached = (leg.caches ?? []).map((cache) => new Set(cache.keys()));
   try {
      const value = await run();
      checkpoint.release();
      return { ok: true, value };
   } catch (error) {
      const rolledBack = checkpoint.restore();
      (leg.caches ?? []).forEach((cache, i) => {
         for (const key of [...cache.keys()]) {
            if (!cached[i].has(key)) cache.delete(key);
         }
      });
      if (error instanceof BuildCancelledError) throw error;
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
      return {
         ok: false,
         failure: companionFailure(leg.kind, error),
         omitted,
         rolledBack,
      };
   }
}
