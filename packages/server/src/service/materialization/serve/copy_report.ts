// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a model file's served copy says of its sources, for the serve verdicts, the
 * warnings and the summary: which ones it reads from their tables, and why it leaves
 * the others. It is worked out where the copy is compiled, and kept beside it, so
 * that nobody reads a model to say it.
 */

import { readAt, type Binding } from "../domain/binding";
import type { MaterializePlan } from "../domain/table_plans";
import { SourceMap } from "../text/source_map";
import {
   nativeSchemaNotices,
   type NativeSchemaNotice,
} from "./native_schema_notices";
import type { Compiled, ServedCopyProblem } from "./served_copy_types";

/** One model's compiled served copy, as the verdicts read it. */
export interface CompiledServedCopy {
   modelPath: string;
   /** The author's model. Absent with {@link says}. */
   modelDef?: unknown;
   /** What a report says in place of the author's model. */
   says?: Pick<CopyReport, "holds" | "bases">;
   /** The sources it re-rooted on a stored table. */
   rerooted: ReadonlySet<string>;
   /** The sources it left as written, read through a base it re-rooted. */
   throughBase: ReadonlySet<string>;
   /**
    * The sources it re-roots, or serves through a re-rooted base, whose
    * row-level gate it cannot graft: their queries are answered live.
    */
   gateDeclined?: ReadonlySet<string>;
   /**
    * Whether it would decline a query on the source of this name for a
    * row-level gate it cannot graft, for a source it holds no binding for.
    * Absent: never.
    */
   gateDeclinesSource?(name: string): boolean;
   /**
    * The sources whose presence on a query's chain makes it decline the
    * query (opted out of persist, or exposing an uncarried field), as
    * `checkOptOut` reads them. Absent: none.
    */
   chainDeclined?: ReadonlySet<string>;
   /** What its `served-copy-not-served` warnings are read from. */
   problems: readonly ServedCopyProblem[];
}

type ThroughBase = NonNullable<Compiled["throughBase"]>[number];

interface Base {
   sourceID: string;
   sourceName: string;
}

/** Plain data. It says nothing of a table's name or age. */
export interface CopyReport {
   /** The handles of the tables that the copy reads. */
   rerooted: string[];
   /** The sources it leaves as written, over a base that it may read from a table. */
   throughBase: Omit<ThroughBase, "sourceName">[];
   gateDeclined: string[];
   problems: ServedCopyProblem[];
   /** Which of the sources of the tables that are bound the author's model holds. */
   holds: string[];
   /**
    * By sourceID, the stored sources that a source refines and the copy re-roots,
    * nearest first. One that refines none, or that is answered live whatever it
    * refines, is not in it.
    */
   bases: Record<string, Base[]>;
   nativeTypes: NativeSchemaNotice[];
}

/** The report of `copy`, compiled over `bindings`. */
export function reportOf(
   copy: CompiledServedCopy,
   {
      compiled,
      bindings,
      plans,
   }: {
      compiled: Pick<Compiled, "rerooted" | "throughBase">;
      bindings: readonly Binding[];
      plans: Readonly<Record<string, MaterializePlan>>;
   },
): CopyReport {
   const map = SourceMap.of(copy.modelDef);
   const holds = new Set(bindings.flatMap(({ sourceIDs = [] }) => sourceIDs));
   return {
      rerooted: compiled.rerooted.map(({ virtualHandle }) => virtualHandle),
      throughBase: (compiled.throughBase ?? []).flatMap(
         ({ sourceID, chain, baseName }) =>
            [sourceID, ...chain].some((id) => copy.chainDeclined?.has(id))
               ? []
               : [
                    {
                       sourceID,
                       chain,
                       ...(baseName !== undefined && { baseName }),
                    },
                 ],
      ),
      gateDeclined: [...(copy.gateDeclined ?? [])],
      problems: [...copy.problems],
      holds: [...holds].filter((id) => map.node(id) !== undefined),
      bases: Object.fromEntries(
         map.nodes().flatMap(({ sourceID }) => {
            const bases = [...basesReadThrough(copy, sourceID)];
            return bases.length > 0 ? [[sourceID, bases]] : [];
         }),
      ),
      nativeTypes: nativeSchemaNotices(bindings, copy.modelDef, plans),
   };
}

/** The copy that `report` is of, reading those of `bindings` that may be read at `now`. */
export function copyAt(
   modelPath: string,
   report: CopyReport,
   bindings: readonly Binding[],
   now: Date,
): CompiledServedCopy {
   const read = new Set(report.rerooted);
   const rerooted = bindings.filter(
      (bound) => read.has(bound.virtualHandle) && readAt(bound, now),
   );
   return {
      modelPath,
      says: report,
      ...rerootedIn(rerooted, report.throughBase),
      gateDeclined: new Set(report.gateDeclined),
      problems: report.problems,
   };
}

/** The sources that `rerooted` re-root, and those of `throughBase` read through one. */
export function rerootedIn(
   rerooted: readonly Binding[],
   throughBase: CopyReport["throughBase"],
): Pick<CompiledServedCopy, "rerooted" | "throughBase"> {
   const ids = new Set(rerooted.flatMap((b) => b.sourceIDs ?? []));
   const names = new Set(rerooted.map((b) => b.sourceName));
   return {
      rerooted: ids,
      throughBase: new Set(
         throughBase
            .filter(
               ({ chain, baseName }) =>
                  chain.some((id) => ids.has(id)) ||
                  (baseName !== undefined && names.has(baseName)),
            )
            .map(({ sourceID }) => sourceID),
      ),
   };
}

/** Whether the author's model that `copy` is of declares or imports the source. */
export function holdsSource(
   { says, modelDef }: CompiledServedCopy,
   sourceID: string,
): boolean {
   return says
      ? says.holds.includes(sourceID)
      : SourceMap.of(modelDef).node(sourceID) !== undefined;
}

/**
 * The stored sources `sourceID` refines (by `extend` or rename, never across
 * a query) that `copy` re-roots and does not decline for a gate, nearest
 * first: a source with no table of its own, left as written, reads that table
 * by name.
 */
export function* basesReadThrough(
   copy: CompiledServedCopy,
   sourceID: string,
): Generator<Base> {
   const reads = (id: string) =>
      copy.rerooted.has(id) && !copy.gateDeclined?.has(id);
   if (copy.says) {
      yield* (copy.says.bases[sourceID] ?? []).filter((base) =>
         reads(base.sourceID),
      );
      return;
   }
   const map = SourceMap.of(copy.modelDef);
   let node = map.node(sourceID);
   // A query on it that the copy declines for its own gate is answered
   // live, whatever base it reads: judged as a query on it is, by name
   // (it holds no binding, so it is never in `throughBase`).
   if (
      !node ||
      copy.gateDeclined?.has(sourceID) ||
      (node.name !== undefined && copy.gateDeclinesSource?.(node.name) === true)
   ) {
      return;
   }
   // Nor is one whose chain holds a source the copy declines every query
   // through (opted out of persist, or exposing an uncarried field), as
   // `checkOptOut` declines it.
   if (map.chainOf(node.def).some((id) => copy.chainDeclined?.has(id))) return;
   for (let hops = 0; node && hops < 64; hops++) {
      const base = node.base;
      if (!base || base.hop === "query" || base.sourceID === undefined) return;
      const next = map.node(base.sourceID);
      if (reads(base.sourceID)) {
         yield {
            sourceID: base.sourceID,
            sourceName: next?.name ?? base.sourceID,
         };
      }
      node = next;
   }
}
