// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What each source of a package is written over, one step up
 * (`CompiledBuildPlan.sourceBases`).
 *
 * Each step is read in the file that declares the source, from that file's model
 * alone: a base is always in scope there. So no file needs to know another one's
 * sources, and the steps of all files join into whole chains, which a published
 * version keeps when its models are not in memory.
 */

import type { ModelDef } from "@malloydata/malloy";
import { compileURL } from "../../core/compile_root";
import { parseSourceID } from "../../core/source_identity";
import { compiledTextReader } from "../../../utils";
import type { RefusingDeclaration, SourceBase } from "../domain/package_plan";
import { authorFileText } from "../text/author_model";
import { basesOf } from "../text/refined_sources";
import { SourceMap } from "../text/source_map";

type SourceBases = Record<string, readonly SourceBase[]>;

/** The steps of each source that the model file of `modelDef` declares itself. */
export function declaredBases(
   modelDef: unknown,
   {
      folder,
      isOwnFile,
   }: {
      /** The folder that the package's files are in. */
      folder: string;
      isOwnFile(url: string): boolean;
   },
): SourceBases {
   const map = SourceMap.of(modelDef);
   const fileText = authorFileText(compiledTextReader(modelDef, folder));
   const scopes = new Map();
   const out: SourceBases = {};
   for (const { sourceID } of map.nodes()) {
      const at = parseSourceID(sourceID);
      if (!at || !isOwnFile(at.url)) continue;
      const steps = basesOf(sourceID, { map, fileText, scopes });
      if (steps.length > 0) out[sourceID] = steps;
   }
   return out;
}

/**
 * Of a version whose tables could not be planned, by the path of each model file: the
 * steps that reach what is held by its declaration alone.
 */
export function basesOfUnplanned(
   models: ReadonlyMap<string, { model: ModelDef }>,
   folder: string,
   refusing: readonly RefusingDeclaration[],
): SourceBases {
   const all: SourceBases = {};
   for (const [path, { model }] of models) {
      const { href } = compileURL(path);
      Object.assign(
         all,
         declaredBases(model, { folder, isOwnFile: (url) => url === href }),
      );
   }
   return basesReaching(
      all,
      new Set(
         refusing.flatMap((one) => ("sourceID" in one ? one.sourceID : [])),
      ),
   );
}

/** Those of `bases` whose chain reaches one of `targets`. */
export function basesReaching(
   bases: Readonly<SourceBases>,
   targets: ReadonlySet<string>,
): SourceBases {
   const known = new Map<string, boolean>();
   const reaches = (sourceID: string): boolean => {
      const before = known.get(sourceID);
      if (before !== undefined) return before;
      // Until its own steps are read, so that a circle ends.
      known.set(sourceID, false);
      const found = (bases[sourceID] ?? []).some(
         ({ base }) => targets.has(base) || reaches(base),
      );
      known.set(sourceID, found);
      return found;
   };
   return Object.fromEntries(
      Object.entries(bases)
         .filter(([sourceID]) => reaches(sourceID))
         .sort(([a], [b]) => (a < b ? -1 : 1)),
   );
}
