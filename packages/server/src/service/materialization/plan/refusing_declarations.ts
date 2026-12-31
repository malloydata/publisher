// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The sources whose author asked that they are never answered live
 * (`freshness.fallback` is `refuse`), read from the declarations alone: for a
 * version, or a model file, whose stored tables cannot be planned. Only the plan knows which
 * queries a rollup or a stored view answers, or that a stored query's rows are in
 * its table, so here each holds the whole source it is declared over: that
 * refuses more than the plan would. A stored query that runs over no named source is
 * held by its own name in each file that has it, so its text sent ad hoc answers live.
 */

import type { ModelDef } from "@malloydata/malloy";
import { routeOfNote } from "../../core/annotations/annotation_reader";
import { parseSourceID } from "../../core/source_identity";
import { sourceRunOver } from "../../model/ir/source_graph";
import { type FreshnessFallback, refusesPastBound } from "../domain/freshness";
import type { Omission } from "../domain/omitted_sources";
import type { RefusingDeclaration } from "../domain/package_plan";
import { SourceMap } from "../text/source_map";
import { readNotesIfAny } from "./declaration";

/** What declares a stored table: a source, a view or query, or a measure's rollup. */
type DeclaredKind = "source" | "view" | "rollup";
const EVERY_KIND: ReadonlySet<DeclaredKind> = new Set([
   "source",
   "view",
   "rollup",
]);

/** The kinds that a failure to plan left out of a file, by the omissions it recorded. */
export function kindsUnplanned(
   omissions: readonly Omission[],
): ReadonlySet<DeclaredKind> {
   const kinds: Partial<Record<Omission["reason"], DeclaredKind>> = {
      materialize_companion_failed: "source",
      persisted_view_companion_failed: "view",
      rollup_companion_failed: "rollup",
      rollup_companion_blanking_failed: "rollup",
   };
   return new Set(omissions.flatMap(({ reason }) => kinds[reason] ?? []));
}

interface Noted {
   annotations?: {
      notes?: { text: string }[];
      blockNotes?: { text: string }[];
   };
}

/**
 * What a model file declares `refuse` of its own sources and queries, for one whose
 * tables of these `kinds` could not be planned: each with whether it is so by the package's default alone,
 * which is not read yet when a file is planned.
 */
export function ownRefusingDeclarations(
   modelPath: string,
   modelDef: unknown,
   isOwnFile: (url: string) => boolean,
   kinds: ReadonlySet<DeclaredKind>,
): { one: RefusingDeclaration; byDefault: boolean }[] {
   const own = (one: RefusingDeclaration) => {
      if (!("sourceID" in one)) return true;
      const url = parseSourceID(one.sourceID)?.url;
      return url !== undefined && isOwnFile(url);
   };
   const byItself = refusingDeclarations(modelPath, modelDef, undefined, kinds);
   const keys = new Set(byItself.map((one) => JSON.stringify(one)));
   return refusingDeclarations(modelPath, modelDef, "refuse", kinds)
      .filter(own)
      .map((one) => ({ one, byDefault: !keys.has(JSON.stringify(one)) }));
}

export function refusingDeclarations(
   modelPath: string,
   modelDef: unknown,
   packageFallback: string | null | undefined,
   kinds: ReadonlySet<DeclaredKind> = EVERY_KIND,
): RefusingDeclaration[] {
   const refuses = (
      { annotations }: Noted,
      materialized: "source" | "view",
   ): boolean => {
      const routes = [
         ...(kinds.has(materialized) ? ["materialize"] : []),
         ...(kinds.has("rollup") ? ["rollup"] : []),
      ];
      const notes = [
         ...(annotations?.blockNotes ?? []),
         ...(annotations?.notes ?? []),
      ];
      return routes.some((route) => {
         const own = notes.filter(({ text }) => routeOfNote(text) === route);
         if (own.length === 0) return false;
         const fallback =
            readNotesIfAny(own, route)?.text("freshness", "fallback") ??
            packageFallback;
         return refusesPastBound(fallback as FreshnessFallback | undefined);
      });
   };
   const contents =
      (modelDef as { contents?: Record<string, unknown> })?.contents ?? {};
   const held = new Set<string>();
   const queries: string[] = [];
   for (const { sourceID, def } of SourceMap.of(modelDef).nodes()) {
      if (
         refuses(def as Noted, "source") ||
         (def.fields ?? []).some((one) => refuses(one as Noted, "view"))
      ) {
         held.add(sourceID);
      }
   }
   for (const [name, query] of Object.entries(contents)) {
      if ((query as { type?: string }).type !== "query") continue;
      if (!refuses(query as Noted, "view")) continue;
      const over = sourceRunOver(query as object, modelDef as ModelDef);
      if (over?.sourceID) held.add(over.sourceID);
      else queries.push(name);
   }
   return [
      ...[...held].sort().map((sourceID) => ({
         sourceID,
         name: parseSourceID(sourceID)?.name ?? sourceID,
      })),
      ...queries.sort().map((name) => ({ modelPath, name })),
   ];
}
