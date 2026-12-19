// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The facts a compiled model's sources carry from their annotations, so a
 * host reads them rather than parsing annotation text: each dimension's
 * `#(index)` policy (`indexPolicyOf`), and how the package's build plan
 * stores each source and measure. The storage facts are read from the plan
 * `GET …/build-plan` serves, never from the annotations, so the two always
 * agree, however the plan comes to store a source. A source is matched to
 * the plan entries of the file that declares it, so a source a model imports
 * reports what its own file's entries say.
 */

import type * as Malloy from "@malloydata/malloy-interfaces";
import type { components } from "../../../api";
import { indexPolicyOf } from "./index_note";
import { parseSourceID } from "../source_identity";
import type {
   FreshnessFacts,
   IndexFreshnessFact,
} from "../../materialization/domain/freshness_facts";

type CompiledModel = components["schemas"]["CompiledModel"];
type BuildPlan = components["schemas"]["BuildPlan"];
type PlanEntry = NonNullable<BuildPlan["sources"]>[string];
type RefusedEntry = NonNullable<BuildPlan["refusedSources"]>[string];
type SourceMaterialization = components["schemas"]["SourceMaterialization"];
type AnnotatedField = components["schemas"]["AnnotatedField"];
type FieldRollup = components["schemas"]["FieldRollup"];

/** What a compiled model's sources declare, computed once per compile. */
export interface ModelAnnotationFacts {
   /** Each source's `#(index)` dimensions, a joined one by its path. */
   indexed: ReadonlyMap<string, AnnotatedField[]>;
   /**
    * The definition the local `name` resolves to: the name it is declared
    * under (an import may rename it) and its declaring file's URL, matched
    * against the plan entries' names and package-relative `modelPath`s.
    */
   declarationOf(name: string): { name: string; url: string } | undefined;
}

/**
 * A compile's {@link ModelAnnotationFacts}, from its source infos and its
 * model definition: what `Model.annotationFacts` holds for a loaded model,
 * and what a package compile reads off the worker's serialized models.
 */
export function modelAnnotationFactsOf(
   infos: readonly Malloy.SourceInfo[],
   modelDef: { contents?: Record<string, unknown> } | undefined,
): ModelAnnotationFacts {
   return {
      indexed: indexedFieldsOf(infos),
      declarationOf: (name) => {
         const def = modelDef?.contents?.[name] as
            | { sourceID?: string; location?: { url?: string } }
            | undefined;
         // `<declared name>@<declaring file URL>`, whatever name an import
         // gives the source here.
         const id = parseSourceID(def?.sourceID);
         if (!id) return undefined;
         return { name: id.name, url: def?.location?.url ?? id.url };
      },
   };
}

/** Each source's `#(index)` dimensions, by source name. */
export function indexedFieldsOf(
   infos: readonly Malloy.SourceInfo[],
): Map<string, AnnotatedField[]> {
   const indexed = new Map<string, AnnotatedField[]>();
   for (const info of infos) {
      const fields = indexedDimensionsOf(info.schema?.fields ?? []);
      if (fields.length > 0) indexed.set(info.name, fields);
   }
   return indexed;
}

/** `model` with each source's `materialization` and `annotatedFields`. */
export function withAnnotationFacts(
   model: CompiledModel,
   facts: ModelAnnotationFacts,
   plan: BuildPlan | undefined,
): CompiledModel {
   if (!model.sources?.length) return model;
   const entries = Object.values(plan?.sources ?? {});
   const refused = Object.values(plan?.refusedSources ?? {});
   return {
      ...model,
      sources: model.sources.map((source) => {
         const local = source.name ?? "";
         const declaration = facts.declarationOf(local);
         const name = declaration?.name ?? local;
         const declared = declaringPath(
            declaration?.url,
            [...entries, ...refused]
               .filter((e) => e.name === name)
               .map((e) => e.modelPath),
         );
         const own = <T extends { name: string; modelPath?: string }>(
            list: readonly T[],
         ) =>
            declared === undefined
               ? []
               : list.filter((e) => e.modelPath === declared);
         const materialization =
            materializationOf(name, own(entries)) ??
            refusedMaterializationOf(name, own(refused));
         const annotatedFields = [
            ...(facts.indexed.get(local) ?? []),
            ...rollupFieldsOf(name, entries, declaration?.url),
         ];
         return {
            ...source,
            ...(materialization && { materialization }),
            ...(annotatedFields.length > 0 && { annotatedFields }),
         };
      }),
   };
}

/**
 * Which of `candidates` (package-relative paths) the definition at `url` is
 * in: the longest one its path ends with, since the declaring file's own
 * package-relative path is the longest suffix any entry can carry.
 */
function declaringPath(
   url: string | undefined,
   candidates: readonly (string | undefined)[],
): string | undefined {
   if (url === undefined) return undefined;
   let file: string;
   try {
      file = decodeURIComponent(new URL(url).pathname);
   } catch {
      file = url;
   }
   let best: string | undefined;
   for (const candidate of candidates) {
      if (candidate === undefined) continue;
      if (file !== candidate && !file.endsWith(`/${candidate}`)) continue;
      if (best === undefined || candidate.length > best.length) {
         best = candidate;
      }
   }
   return best;
}

/** The tier of the plan entry that stores `name` itself, when one does. */
function materializationOf(
   name: string,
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
         : // A `#@ persist` source is `#(materialize)`'s synonym, and an
           // entry with no origin is a source's.
           entry.origin === "persist" ||
             entry.origin === "materialize" ||
             entry.origin === undefined
           ? "materialize"
           : undefined;
      if (origin === undefined) continue;
      return {
         origin,
         refresh: entry.refresh === "incremental" ? "incremental" : "full",
      };
   }
   return undefined;
}

/**
 * The tier of a source the plan refuses but never answers live: an extract
 * refused for a finding (`extract_finding`), whose readers fail closed, and a
 * stored source over an extract's reader (`extract_reader_stored`, serve
 * verdict `extract`), answered from the extract's copy. Neither is built, so
 * its `refresh` is `full`.
 */
function refusedMaterializationOf(
   name: string,
   refused: readonly RefusedEntry[],
): SourceMaterialization | undefined {
   const extract = refused.some(
      (r) =>
         r.name === name &&
         (r.reason === "extract_finding" ||
            r.reason === "extract_reader_stored"),
   );
   return extract ? { origin: "extract", refresh: "full" } : undefined;
}

/** Each measure of `base` the plan stores in a rollup, with its rollups. */
function rollupFieldsOf(
   base: string,
   entries: readonly PlanEntry[],
   declaredAt: string | undefined,
): AnnotatedField[] {
   const rollups = entries.filter(
      (entry) => entry.preaggregate?.baseSourceName === base,
   );
   const declared = declaringPath(
      declaredAt,
      rollups.map((e) => e.modelPath),
   );
   const byMeasure = new Map<string, FieldRollup[]>();
   for (const entry of rollups) {
      if (entry.modelPath !== declared) continue;
      const rollup = entry.preaggregate!;
      for (const measure of rollup.measures) {
         const list = byMeasure.get(measure) ?? [];
         list.push({ grain: [...rollup.grainDimensions] });
         byMeasure.set(measure, list);
      }
   }
   return [...byMeasure].map(([name, stored]) => ({
      name,
      kind: "measure",
      rollups: stored,
   }));
}

/** Each `#(index)` dimension of `fields`, through joins by join-qualified path. */
function indexedDimensionsOf(
   fields: readonly Malloy.FieldInfo[],
   prefix = "",
): AnnotatedField[] {
   const out: AnnotatedField[] = [];
   for (const field of fields) {
      const name = `${prefix}${field.name}`;
      if (field.kind === "join") {
         out.push(...indexedDimensionsOf(field.schema.fields, `${name}.`));
      } else if (field.kind === "dimension") {
         const indexPolicy = indexPolicyOf(
            (field.annotations ?? []).map((a) => a.value),
         );
         if (indexPolicy) out.push({ name, kind: "dimension", indexPolicy });
      }
   }
   return out;
}

/**
 * Every `#(index)` dimension the package's models declare, once each (a
 * source a model imports is reported by the file that declares it), with
 * whether its source has a stored table: a plan entry of its own, or the
 * table of the stored base an extension is served from. A dimension
 * reached through a join is reported on the source that declares it.
 * Read by the freshness checks (materialization/plan/freshness_checks.ts).
 */
export function indexFreshnessFactsOf(
   models: Iterable<[string, { annotationFacts(): ModelAnnotationFacts }]>,
   plan: BuildPlan | null | undefined,
   facts: Pick<FreshnessFacts, "extensions"> | undefined,
): IndexFreshnessFact[] {
   const list = [...models];
   const modelPaths = list.map(([modelPath]) => modelPath);
   const entries = Object.values(plan?.sources ?? {});
   // Where a declaration may be: a model, or a file the planner recorded a
   // planned source or an extension in (one under a dot directory, which no
   // model list holds, is reached by import).
   const declaringPaths = [
      ...modelPaths,
      ...entries.map((e) => e.modelPath),
      ...(facts?.extensions ?? []).map((x) => x.model),
   ];
   const out: IndexFreshnessFact[] = [];
   const seen = new Set<string>();
   for (const [modelPath, model] of list) {
      let annotation: ModelAnnotationFacts;
      try {
         annotation = model.annotationFacts();
      } catch {
         continue;
      }
      for (const [local, fields] of annotation.indexed) {
         const declaration = annotation.declarationOf(local);
         const name = declaration?.name ?? local;
         const declared =
            declaringPath(declaration?.url, declaringPaths) ?? modelPath;
         for (const field of fields) {
            if (field.name.includes(".")) continue;
            const key = `${declared}\u0000${name}\u0000${field.name}`;
            if (seen.has(key)) continue;
            seen.add(key);
            const policy = field.indexPolicy ?? {};
            const stored =
               entries.some(
                  (e) =>
                     e.name === name &&
                     e.modelPath === declared &&
                     materializationOf(name, [e]) !== undefined,
               ) ||
               (facts?.extensions ?? []).some(
                  (x) => x.name === name && (x.model ?? declared) === declared,
               );
            out.push({
               model: declared,
               source: name,
               field: field.name,
               stored,
               ...(policy.refresh !== undefined
                  ? { refresh: policy.refresh }
                  : {}),
               ...(policy.freshness?.window !== undefined
                  ? { window: policy.freshness.window }
                  : {}),
               ...(policy.freshness?.fallback !== undefined
                  ? { fallback: policy.freshness.fallback }
                  : {}),
            });
         }
      }
   }
   return out;
}
