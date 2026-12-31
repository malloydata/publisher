// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The sources whose author asked that they are never answered live
 * (`freshness.fallback` is `refuse`), read from the declarations alone: for a
 * version whose stored tables cannot be planned, and for what a plan left out. Only the plan knows which
 * queries a rollup or a stored view answers, or that a stored query's rows are in
 * its table, so here each holds the whole source it is declared over: that
 * refuses more than the plan would. A stored query that runs over no named source is
 * held by its own name in each file that has it, so its text sent ad hoc answers live.
 */

import type { ModelDef } from "@malloydata/malloy";
import type { components } from "../../../api";
import { routeOfNote } from "../../core/annotations/annotation_reader";
import { overlayKey } from "../../core/overlay_key";
import { parseSourceID } from "../../core/source_identity";
import { fieldNameOf } from "../../model/ir/fields";
import { sourceRunOver } from "../../model/ir/source_graph";
import { type FreshnessFallback, refusesPastBound } from "../domain/freshness";
import type { CompiledBuildPlan } from "../domain/compiled_build_plan";
import { UPSTREAM_CHECK_INCOMPLETE } from "../domain/omitted_sources";
import type {
   PackagePlan,
   RefusingDeclaration,
   StoredDeclaration,
} from "../domain/package_plan";
import { authorModelPath } from "../domain/table_name";
import { PERSISTED_VIEW_COMPANION_SUFFIX } from "../domain/table_plans";
import { ROLLUP_COMPANION_SUFFIX } from "../text/read_text";
import { SourceMap } from "../text/source_map";
import { readNotesIfAny } from "./declaration";

type BuildPlan = components["schemas"]["BuildPlan"];

interface Noted {
   annotations?: {
      notes?: { text: string }[];
      blockNotes?: { text: string }[];
   };
}

/**
 * Every stored table that a model file knows a declaration of, in no order. One of a
 * view, a measure or a query names what is held for it.
 */
export function storedDeclarations(
   modelPath: string,
   modelDef: unknown,
): StoredDeclaration[] {
   const out: StoredDeclaration[] = [];
   const add = (
      { annotations }: Noted,
      materialized: "source" | "view",
      one: RefusingDeclaration,
      result?: string,
   ) => {
      const notes = [
         ...(annotations?.blockNotes ?? []),
         ...(annotations?.notes ?? []),
      ];
      for (const [route, kind] of [
         ["materialize", materialized],
         ["rollup", "rollup"],
      ] as const) {
         const own = notes.filter(({ text }) => routeOfNote(text) === route);
         if (own.length === 0) continue;
         const fallback = readNotesIfAny(own, route)?.text(
            "freshness",
            "fallback",
         );
         out.push({
            one,
            kind,
            ...(fallback !== undefined ? { fallback } : {}),
            ...(result !== undefined ? { result } : {}),
         });
      }
   };
   const source = (sourceID: string) => ({
      sourceID,
      name: parseSourceID(sourceID)?.name ?? sourceID,
   });
   for (const { sourceID, def } of SourceMap.of(modelDef).nodes()) {
      add(def as Noted, "source", source(sourceID));
      for (const field of def.fields ?? []) {
         add(field as Noted, "view", source(sourceID), fieldNameOf(field));
      }
   }
   const contents =
      (modelDef as { contents?: Record<string, unknown> })?.contents ?? {};
   for (const [name, query] of Object.entries(contents)) {
      if ((query as { type?: string }).type !== "query") continue;
      const over = sourceRunOver(query as object, modelDef as ModelDef);
      const one = over?.sourceID ? source(over.sourceID) : { modelPath, name };
      add(query as Noted, "view", one, name);
   }
   return out;
}

/** What those of `declared` that refuse to be answered live hold, each once, by name. */
function heldBy(
   declared: readonly StoredDeclaration[],
   packageFallback: string | null | undefined,
): RefusingDeclaration[] {
   const refusing = declared.filter(({ fallback }) =>
      refusesPastBound(
         (fallback ?? packageFallback) as FreshnessFallback | undefined,
      ),
   );
   const held = Map.groupBy(refusing, ({ one }) =>
      // Sources come before queries that run over no named one.
      "sourceID" in one ? `0${one.sourceID}` : `1${one.modelPath}#${one.name}`,
   );
   return [...held.keys()].sort().map((key) => {
      const of = held.get(key)!;
      const { one } = of[0]!;
      if (!("sourceID" in one) || of.some(({ kind }) => kind === "source")) {
         return one;
      }
      const results = new Set(of.flatMap(({ result }) => result ?? []));
      return { ...one, heldFor: [...results].sort() };
   });
}

export function refusingDeclarations(
   modelPath: string,
   modelDef: unknown,
   packageFallback: string | null | undefined,
): RefusingDeclaration[] {
   return heldBy(storedDeclarations(modelPath, modelDef), packageFallback);
}

/** The kind of table that a file's sources are planned for: its own, or a generated one's. */
function kindOfFile(url: string): StoredDeclaration["kind"] {
   if (url.endsWith(PERSISTED_VIEW_COMPANION_SUFFIX)) return "view";
   return url.endsWith(ROLLUP_COMPANION_SUFFIX) ? "rollup" : "source";
}

/**
 * {@link PackagePlan.unplanned}: the files that `plan` left a table of out, whatever the
 * reason, and what they declare `refuse` of those tables. A rollup leaves its queries to
 * a source that the plan has. A file that did not compile is in no `files`, and neither
 * it nor one that imports it answers anything.
 */
export function unplannedOf(
   files: NonNullable<CompiledBuildPlan["storedDeclarations"]> = {},
   plan: BuildPlan | null,
   {
      persistedViews = {},
      persistedQueries = {},
      tables,
   }: Pick<CompiledBuildPlan, "persistedViews" | "persistedQueries" | "tables">,
   packageFallback: string | null | undefined,
): Pick<PackagePlan, "unplanned"> {
   const omissions = [
      // One that is refused as well is held as that.
      ...(plan?.omittedSources ?? [])
         .filter(({ sourceID }) => !plan?.refusedSources?.[sourceID])
         .map(({ sourceID, reason }) => ({
            sourceID,
            url: parseSourceID(sourceID)?.url ?? "",
            reason,
         })),
      ...(plan?.omittedFiles ?? []).map(({ file, reason }) => ({
         sourceID: undefined,
         url: file,
         reason,
      })),
   ].map((o) => ({
      ...o,
      kind: kindOfFile(o.url),
      file: overlayKeyOf(authorModelPath(o.url)),
   }));
   const isLeftOut = (
      { one, kind, result }: StoredDeclaration,
      { sourceID, ...of }: (typeof omissions)[number],
   ): boolean => {
      if (kind !== of.kind) return false;
      if (sourceID === undefined) return true;
      if (kind === "source") {
         return "sourceID" in one && one.sourceID === sourceID;
      }
      // One of a generated file, where the plan says what it is made for.
      const base = tables[sourceID]?.rollup?.baseSourceID;
      if (base) return "sourceID" in one && one.sourceID === base;
      const view = persistedViews[sourceID];
      const query = persistedQueries[sourceID]?.queryName;
      if (view) return view.viewName === result && view.sourceName === one.name;
      return query === undefined || query === result;
   };
   const isInPlan = (one: RefusingDeclaration) =>
      "sourceID" in one &&
      !!(plan?.sources?.[one.sourceID] || plan?.refusedSources?.[one.sourceID]);
   const left = Object.entries(files)
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .flatMap(([path, { url, declared }]) => {
         const file = overlayKeyOf(url);
         const own = omissions.filter((o) => o.file === file);
         return own.length > 0 ? [{ path, own, declared }] : [];
      });
   if (left.length === 0) return {};
   const passing = left.filter(({ own }) =>
      own.every(({ reason }) => reason === UPSTREAM_CHECK_INCOMPLETE),
   );
   return {
      unplanned: {
         files: left.map(({ path }) => path),
         ...(passing.length > 0
            ? { readAgain: passing.map(({ path }) => path) }
            : {}),
         refusing: left.flatMap(({ own, declared }) =>
            heldBy(
               declared.filter(
                  (d) =>
                     own.some((o) => isLeftOut(d, o)) &&
                     !(d.kind === "rollup" && isInPlan(d.one)),
               ),
               packageFallback,
            ),
         ),
      },
   };
}

/** {@link overlayKey}, and `url` itself where it is none. */
function overlayKeyOf(url: string): string {
   return URL.canParse(url) ? overlayKey(url) : url;
}
