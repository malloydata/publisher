// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which givens decide what a caller may see. An expression that reads one is an
 * access rule, as a gate is: a query under one is answered from stored tables
 * only by the rule of `materialization/reads/access_terms.ts`.
 *
 * Givens go by their declared names here, so two of one name in a package are
 * both protected when either is.
 */

import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { isSourceDef } from "@malloydata/malloy";
import { marksSecure } from "../core/annotations/annotation_reader";
import { annotationTexts } from "../core/annotations/annotations";
import { malloyPaths } from "../core/query_text";
import { declaredGivensReached } from "../model/ir/prepared_query";
import { gateGivens } from "./gate";
import { collectEntryPointGates } from "./gate_classification";

/**
 * The givens marked `#(secure)`, and those that a gate of the package reads
 * (`ofGates`, {@link givensOfGates} of each of its files). One whose default
 * reads another protects it, and is protected by it.
 */
export function protectedGivens(
   { givens = {} }: Pick<ModelDef, "givens">,
   ofGates: Iterable<string>,
): ReadonlySet<string> {
   const names = new Set(ofGates);
   const all = Object.values(givens);
   for (const { name, annotations } of all) {
      if (marksSecure(annotationTexts(annotations) ?? [])) names.add(name);
   }
   for (let before = -1; before < names.size; ) {
      before = names.size;
      for (const { name, givenUsage = [] } of all) {
         const read = givenUsage.flatMap(({ id }) => givens[id]?.name ?? []);
         if (names.has(name)) for (const one of read) names.add(one);
         else if (read.some((one) => names.has(one))) names.add(name);
      }
   }
   return names;
}

/** The givens that the gates of a file's sources read, also through a field that a gate compares. */
export function givensOfGates(modelDef: ModelDef): string[] {
   const { contents, givens } = modelDef;
   const names = new Set<string>();
   const read = new Set<string>();
   for (const entry of Object.values(contents)) {
      if (!isSourceDef(entry)) continue;
      const source = entry as SourceDef;
      for (const { exprs } of collectEntryPointGates(source, modelDef)) {
         for (const name of gateGivens(exprs)) {
            const given = contents[name] as { type?: string; id?: string };
            const declared = given?.type === "given" && givens?.[given.id!];
            names.add(declared ? declared.name : name);
         }
         const path = exprs.flatMap((expr) => malloyPaths(expr).flat());
         const key = JSON.stringify([source.sourceID ?? source.name, path]);
         if (read.has(key)) continue;
         read.add(key);
         const query = { path, fields: source.fields };
         for (const name of declaredGivensReached({ query, modelDef })) {
            names.add(name);
         }
      }
   }
   return [...names].sort();
}
