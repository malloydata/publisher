// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The source a declaration names as its parent, resolved to a `sourceID` in
 * the declaring file's own compile: the name is resolved as the declaring
 * file binds it (its own compile's `contents`), never another model's
 * namespace, which may hold a namesake.
 *
 * The name itself is read from Malloy's parse tree
 * (malloy_adapter/declared_parents.ts): by the package-load worker, which
 * ships each model file's parents with its compiled model, else here from
 * the file's text. A source with no parent answers live.
 */

import {
   declaredParentOf,
   recordedDeclaredParents,
   type DeclaredParent,
} from "../../malloy_adapter/declared_parents";
import { parseSourceID } from "../../source_identity";

export {
   declaredParentOf,
   type DeclaredParent,
} from "../../malloy_adapter/declared_parents";

type FileParents = ReadonlyMap<string, DeclaredParent | null>;

/** The compiled model shape a name is resolved in. */
interface DeclaringModel {
   modelID?: unknown;
   contents?: Record<string, unknown>;
}

/**
 * The `sourceID` `name` reads in the file at `url`, by that file's own
 * compile: `model` must be the model compiled from `url` (its `modelID`),
 * and binds `name` to a source. Undefined otherwise.
 */
export function resolveInDeclaringFile(
   name: string,
   url: string,
   model: unknown,
): string | undefined {
   const m = model as DeclaringModel | undefined;
   if (typeof m?.modelID !== "string" || !sameFile(m.modelID, url)) {
      return undefined;
   }
   const def = m.contents?.[name] as { sourceID?: unknown } | undefined;
   return typeof def?.sourceID === "string" ? def.sourceID : undefined;
}

/**
 * The parent `sourceID` declares, resolved in its declaring file's own
 * compile, with the hop that reaches it. `fileText` reads the declaring file;
 * `declaringModels` are the compiled models that may be that file's (the
 * first whose `modelID` is the file is used). The parent is read from what
 * the load worker recorded on that model when it carries it, else from the
 * file's text.
 */
export function declaredParentID(
   sourceID: string,
   fileText: (url: string) => string | undefined,
   declaringModels: readonly unknown[],
): (DeclaredParent & { sourceID: string }) | undefined {
   const split = parseSourceID(sourceID);
   if (!split) return undefined;
   const parent = declaredParentIn(
      split.url,
      split.name,
      fileText,
      declaringModels,
   );
   if (!parent) return undefined;
   for (const model of declaringModels) {
      const id = resolveInDeclaringFile(parent.name, split.url, model);
      if (id !== undefined) return { ...parent, sourceID: id };
   }
   return undefined;
}

/**
 * The parents recorded for the file at `url`, from whichever of `models` was
 * compiled from it and carries them.
 */
function recordedParentsOf(
   url: string,
   models: readonly unknown[],
): FileParents | undefined {
   for (const model of models) {
      if (!model || typeof model !== "object") continue;
      const parents = recordedDeclaredParents(model);
      const modelID = (model as DeclaringModel).modelID;
      if (parents && typeof modelID === "string" && sameFile(modelID, url)) {
         return parents;
      }
   }
   return undefined;
}

/**
 * `name`'s parent in the file at `url`, by the name its declaration reads:
 * as the load worker recorded it on whichever of `declaringModels` was
 * compiled from that file, else as parsed here from its text. A file the
 * worker recorded is never parsed, even when `name` has no parent in it.
 */
export function declaredParentIn(
   url: string,
   name: string,
   fileText: (url: string) => string | undefined,
   declaringModels: readonly unknown[],
): DeclaredParent | undefined {
   const held = recordedParentsOf(url, declaringModels);
   if (held) return held.get(name) ?? undefined;
   const text = fileText(url);
   return text === undefined ? undefined : declaredParentOf(text, url, name);
}

function sameFile(a: string, b: string): boolean {
   try {
      return new URL(a).href === new URL(b).href;
   } catch {
      return a === b;
   }
}
