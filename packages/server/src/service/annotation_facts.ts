// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The facts a compiled model's sources carry from their annotations, so a
 * host reads them rather than parsing annotation text: each dimension's
 * `#(index)` (read by the registry's reader, `indexPolicyOf`), and how the
 * package's build plan stores each source and measure. The storage facts are
 * read from the plan `GET …/build-plan` serves, never from the annotations,
 * so the two always agree, however the plan comes to store a source.
 */

import type * as Malloy from "@malloydata/malloy-interfaces";
import type { components } from "../api";
import { indexPolicyOf } from "./index_note";

type CompiledModel = components["schemas"]["CompiledModel"];
type Source = components["schemas"]["Source"];
type BuildPlan = components["schemas"]["BuildPlan"];
type PlanEntry = NonNullable<BuildPlan["sources"]>[string];
type RefusedEntry = NonNullable<BuildPlan["refusedSources"]>[string];
type SourceMaterialization = components["schemas"]["SourceMaterialization"];
type AnnotatedField = components["schemas"]["AnnotatedField"];
type FieldRollup = components["schemas"]["FieldRollup"];

/** `model` with each source's `materialization` and `annotatedFields`. */
export function withAnnotationFacts(
   model: CompiledModel,
   plan: BuildPlan | undefined,
): CompiledModel {
   if (!model.sources?.length) return model;
   const entries = Object.values(plan?.sources ?? {}).filter(
      (entry) => entry.modelPath === model.path,
   );
   const overExtracts = new Set(
      Object.values(plan?.refusedSources ?? {})
         .filter((refused) => readsExtractCopy(refused, model.path))
         .map((refused) => refused.name),
   );
   const infos = new Map<string, Malloy.SourceInfo>();
   for (const text of model.sourceInfos ?? []) {
      const info = JSON.parse(text) as Malloy.SourceInfo;
      infos.set(info.name, info);
   }
   return {
      ...model,
      sources: model.sources.map((source) =>
         withSourceFacts(
            source,
            infos.get(source.name ?? ""),
            entries,
            overExtracts,
         ),
      ),
   };
}

function withSourceFacts(
   source: Source,
   info: Malloy.SourceInfo | undefined,
   entries: readonly PlanEntry[],
   overExtracts: ReadonlySet<string>,
): Source {
   const materialization: SourceMaterialization | undefined =
      materializationOf(source.name, entries) ??
      (overExtracts.has(source.name ?? "") ? { origin: "extract" } : undefined);
   const annotatedFields = info
      ? annotatedFieldsOf(
           info.schema?.fields ?? [],
           rollupsOf(source.name, entries),
        )
      : [];
   return {
      ...source,
      ...(materialization && { materialization }),
      ...(annotatedFields.length > 0 && { annotatedFields }),
   };
}

/**
 * Whether the plan refuses `refused` as a stored source over an extract's
 * reader (`extract_reader_stored`): it has no table of its own, and its
 * queries are answered from the extract's copy, never live (its serve verdict
 * is `extract`).
 */
function readsExtractCopy(refused: RefusedEntry, modelPath?: string): boolean {
   return (
      refused.reason === "extract_reader_stored" &&
      refused.modelPath === modelPath
   );
}

/** The tier of the plan entry that stores `name` itself, when one does. */
function materializationOf(
   name: string | undefined,
   entries: readonly PlanEntry[],
): SourceMaterialization | undefined {
   for (const entry of entries) {
      if (entry.name !== name) continue;
      // An extract's entry names its target's kind as its origin: `persist`
      // for a query-shaped source, the one kind that is a source.
      const origin = entry.extract
         ? entry.origin === "persist" || entry.origin === undefined
            ? "extract"
            : undefined
         : entry.origin === "persist" ||
             entry.origin === "materialize" ||
             entry.origin === undefined
           ? (entry.origin ?? "persist")
           : undefined;
      if (origin === undefined) continue;
      return {
         origin,
         refresh: entry.refresh === "incremental" ? "incremental" : "full",
      };
   }
   return undefined;
}

/** The rollups the plan builds over `base`, by the measure each stores. */
function rollupsOf(
   base: string | undefined,
   entries: readonly PlanEntry[],
): Map<string, FieldRollup[]> {
   const byMeasure = new Map<string, FieldRollup[]>();
   for (const entry of entries) {
      const rollup = entry.preaggregate;
      if (!rollup || rollup.baseSourceName !== base) continue;
      for (const measure of rollup.measures) {
         const list = byMeasure.get(measure) ?? [];
         list.push({ grain: [...rollup.grainDimensions] });
         byMeasure.set(measure, list);
      }
   }
   return byMeasure;
}

/**
 * Each field of `fields` with a fact: a dimension's `#(index)`, through joins
 * by join-qualified path, and a measure's rollups.
 */
function annotatedFieldsOf(
   fields: readonly Malloy.FieldInfo[],
   rollups: ReadonlyMap<string, FieldRollup[]>,
   prefix = "",
): AnnotatedField[] {
   const out: AnnotatedField[] = [];
   for (const field of fields) {
      const name = `${prefix}${field.name}`;
      if (field.kind === "join") {
         out.push(
            ...annotatedFieldsOf(field.schema.fields, new Map(), `${name}.`),
         );
      } else if (field.kind === "dimension") {
         const policy = indexPolicyOf(
            (field.annotations ?? []).map((a) => a.value),
         );
         if (policy) {
            out.push({
               name,
               kind: "dimension",
               index: { declared: true, policy },
            });
         }
      } else if (field.kind === "measure") {
         const stored = rollups.get(name);
         if (stored) out.push({ name, kind: "measure", rollups: stored });
      }
   }
   return out;
}
