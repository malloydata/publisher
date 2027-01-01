// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The sources that a `freshness.fallback="refuse"` declaration holds through files: a
 * query on one is not answered live, though its file does not import what declares it.
 * An author cannot see that in the file, so the package warns (docs/freshness.md, 2.1).
 */

import { isSourceDef, type ModelDef } from "@malloydata/malloy";
import type { components } from "../../../api";
import { compiledTextReader } from "../../../utils";
import { COMPILE_ROOT } from "../../core/compile_root";
import { mkSourceID } from "../../core/source_identity";
import {
   sourceIDsReached,
   sourcesReached,
} from "../../model/ir/reached_sources";
import { refusesPastBound } from "../domain/freshness";
import { heldRefused } from "../domain/never_live";
import type { PackagePlan } from "../domain/package_plan";
import { type SavedBases, savedBasesOf } from "../domain/saved_bases";
import { authorFileText } from "../text/author_model";
import type { FileScopes } from "../text/kept_ancestors";
import { packageRelativeSourceID } from "../text/read_text";
import { sourcesBuiltOn } from "../text/refined_sources";
import { SourceMap } from "../text/source_map";

type ApiPackageWarning = components["schemas"]["PackageWarning"];

/** Awaits the maintainer's yes. */
export const REFUSE_THROUGH_FILES_CODE = "freshness-refuse-through-files";

type Plan = Pick<
   PackagePlan,
   "plan" | "heldRollups" | "unplanned" | "sourceBases"
>;

/** The sources that are not to be answered live, or a rollup of them, by sourceID. */
function refusingSources({
   plan,
   heldRollups,
   unplanned,
}: Omit<Plan, "sourceBases">): Set<string> {
   return new Set([
      ...Object.entries(plan?.sources ?? {}).flatMap(([id, source]) =>
         !source.extract && refusesPastBound(source.freshness?.fallback)
            ? id
            : [],
      ),
      ...Object.entries(plan?.refusedSources ?? {}).flatMap(([id, refused]) =>
         heldRefused(refused, Object.hasOwn(heldRollups, id)) ? id : [],
      ),
      ...Object.values(heldRollups).flatMap(
         ({ measure }) => measure?.baseSourceID ?? [],
      ),
      ...(unplanned?.refusing ?? []).flatMap((one) =>
         "sourceID" in one ? one.sourceID : [],
      ),
   ]);
}

/** How many sources and queries of a file its warning names. */
const MOST_NAMES = 10;

/**
 * One warning for each file with sources that are held so. A source is told of once: in
 * the file that declares it, or else in the first that imports it with no sight of what
 * is refused; and a query where its file names no such source. None names what is
 * refused, or its file: a reader of the package's `warnings` may not be one who may see
 * it.
 */
export function refuseThroughFilesWarnings(
   plan: Plan,
   models: Iterable<readonly [modelPath: string, modelDef: ModelDef]>,
   /** The folder that the package's files are in. */
   folder: string,
): ApiPackageWarning[] {
   const refusing = refusingSources(plan);
   if (refusing.size === 0) return [];
   const saved = savedBasesOf(plan.sourceBases, refusing);
   const read: FilesRead = { texts: new Map(), scopes: new Map() };
   const held = [...models]
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .flatMap(([model, modelDef]) =>
         heldIn(modelDef, folder, refusing, saved, read).map((one) => ({
            ...one,
            model,
         })),
      );
   const found = new Map<string, (typeof held)[number]>();
   for (const one of held) {
      if (one.sourceID === undefined) continue;
      const declaredAs = packageRelativeSourceID(COMPILE_ROOT, one.sourceID);
      if (
         !found.has(one.sourceID) ||
         declaredAs === mkSourceID(one.name, one.model)
      ) {
         found.set(one.sourceID, one);
      }
   }
   const warned = new Set(found.keys());
   for (const one of held) {
      const isQuery = one.sourceID === undefined;
      if (
         isQuery &&
         !found.has(one.place) &&
         ![...one.reached].some((id) => warned.has(id))
      ) {
         found.set(one.place, one);
      }
   }
   const told = new Set(found.values());
   const byFile = Map.groupBy(
      held.filter((one) => told.has(one)),
      ({ model }) => model,
   );
   return [...byFile].map(([model, ones]) => {
      const names = ones.map(({ name }) => name);
      return {
         model,
         subject: names[0],
         code: REFUSE_THROUGH_FILES_CODE,
         severity: "warn",
         message:
            `In \`${model}\`, ${listed(names)} written over a source that ` +
            `declares freshness.fallback="refuse" in a file that this one does ` +
            `not import. A query that has no stored table to read answers 409 ` +
            `SOURCE_REFUSED, never live. Build the table, or remove \`refuse\` from ` +
            `that source. If a query still answers 409 with the table built, ` +
            `import the stored source into this file too.`,
      };
   });
}

/** `names`, the first {@link MOST_NAMES} of them, with a verb. */
function listed(names: readonly string[]): string {
   // malloy-text: the author's own names in a warning's message, never compiled
   const shown = names.slice(0, MOST_NAMES).map((name) => `\`${name}\``);
   const more = names.length - shown.length;
   const last = more > 0 ? `${more} more` : shown.length > 1 && shown.pop();
   return last ? `${shown.join(", ")} and ${last} are` : `${shown[0]} is`;
}

interface Held {
   name: string;
   /** Absent for a query. */
   sourceID?: string;
   /** Where it is written, whatever imports it. */
   place: string;
   reached: ReadonlySet<string>;
}

/** What was read of the package's files, for every model that imports them. */
interface FilesRead {
   texts: Map<string, string | null>;
   scopes: FileScopes;
}

/** The sources and queries of a file that reach one of `refusing` by the saved steps alone. */
function heldIn(
   modelDef: ModelDef,
   folder: string,
   refusing: ReadonlySet<string>,
   saved: SavedBases,
   { texts: read, scopes }: FilesRead,
): Held[] {
   const { contents } = modelDef;
   const texts = {
      map: SourceMap.of(modelDef),
      fileText: authorFileText(compiledTextReader(modelDef, folder), read),
      scopes,
   };
   return Object.entries(contents).flatMap(([name, entry]) => {
      const sourceID = isSourceDef(entry) ? entry.sourceID : undefined;
      if (sourceID === undefined && entry.type !== "query") return [];
      const reads = {
         ids: sourceIDsReached(entry, contents),
         sources: sourcesReached(entry, contents),
      };
      const reached = sourcesBuiltOn({ ...reads, saved }, texts);
      const hits = [...reached].filter((id) => refusing.has(id));
      if (hits.length === 0) return [];
      const seen = sourcesBuiltOn(reads, texts);
      return hits.every((id) => seen.has(id))
         ? []
         : [
              {
                 name,
                 sourceID,
                 place: JSON.stringify(
                    (entry as { location?: unknown }).location,
                 ),
                 reached,
              },
           ];
   });
}
