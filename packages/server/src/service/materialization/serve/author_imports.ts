// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `import` lines a generated variant model writes so a caller's query
 * text compiles against it unchanged: every name of the author's model (its
 * sources, queries and givens), each imported from the file that declares it,
 * under the same name. Shared by the router legs that compile a caller's text
 * in a model of their own: the view and query legs, through the declaring-
 * file overlay (`declaring_file_variant.ts`), and the rollup leg
 * (`rollup_variants.ts`).
 *
 * A name the model exports is imported from the model itself; any other from
 * the file its `sourceID` (or, for a query, its location) names, under its
 * declared name. Every name goes through `malloy_text`.
 */

import { parseSourceID } from "../../core/source_identity";
import * as path from "path";
import { fileURLToPath } from "url";
import { doubleQuotedString, identifier } from "../../core/malloy_text";
import { overlayKey } from "../../core/overlay_key";

/** `url` relative to `from`'s directory, for an `import`, or undefined. */
export function relativeImport(from: URL, url: string): string | undefined {
   try {
      return path
         .relative(path.dirname(fileURLToPath(from)), fileURLToPath(url))
         .split(path.sep)
         .join("/");
   } catch {
      return undefined;
   }
}

export interface AuthorImportOptions {
   /** Names the variant declares itself, never imported. */
   skip?: ReadonlySet<string>;
   /**
    * Names imported under another local name (`flights` as
    * `flights__parent`), so the variant can declare the name itself over
    * the author's definition.
    */
   alias?: ReadonlyMap<string, string>;
   /**
    * Names declared in `from` (an overlay key) other than those in `keep` are
    * imported from `to` instead: a name a file imports is not exported again,
    * so when the variant overlays the declaring file, only `keep` stays there.
    */
   redirect?: { from: string; to: string; keep: ReadonlySet<string> };
   /** The names that are only other names of `source`, declared in `url`: imported as it. */
   otherNames?: { names: ReadonlySet<string>; url: string; source: string };
}

/**
 * The import lines for the author's model's names, as seen from
 * `queryModelURL` (`modelURL` is the author's model), one per file.
 */
export function authorNameImports(
   modelDef: unknown,
   queryModelURL: URL,
   modelURL: string,
   options: AuthorImportOptions = {},
): string {
   const model = modelDef as {
      contents?: Record<string, unknown>;
      exports?: string[];
      givens?: Record<string, { name?: unknown; location?: { url?: unknown } }>;
   };
   const exported = new Set(model.exports ?? []);
   const byFile = new Map<string, string[]>();
   const { skip, redirect, alias, otherNames } = options;
   const add = (url: string, item: string, declaredName: string) => {
      const target =
         redirect &&
         overlayKey(url) === redirect.from &&
         !redirect.keep.has(declaredName)
            ? redirect.to
            : url;
      byFile.set(target, [...(byFile.get(target) ?? []), item]);
   };
   for (const [name, entry] of Object.entries(model.contents ?? {})) {
      if (skip?.has(name)) continue;
      if (otherNames?.names.has(name)) {
         const { url, source } = otherNames;
         add(url, `${identifier(name)} is ${identifier(source)}`, source);
         continue;
      }
      const local = alias?.get(name) ?? name;
      if (exported.has(name)) {
         add(
            modelURL,
            local === name
               ? identifier(name)
               : `${identifier(local)} is ${identifier(name)}`,
            name,
         );
         continue;
      }
      const e = entry as {
         sourceID?: unknown;
         name?: unknown;
         location?: { url?: unknown };
      };
      const declared =
         typeof e.sourceID === "string" ? parseSourceID(e.sourceID) : undefined;
      const url =
         declared?.url ??
         (typeof e.location?.url === "string" ? e.location.url : undefined);
      const declaredName =
         declared?.name ?? (typeof e.name === "string" ? e.name : name);
      if (!url) continue;
      add(
         url,
         declaredName === local
            ? identifier(local)
            : `${identifier(local)} is ${identifier(declaredName)}`,
         declaredName,
      );
   }
   // Givens are not in `contents`; each comes from the file declaring it.
   for (const given of Object.values(model.givens ?? {})) {
      const url = given.location?.url;
      if (typeof given.name !== "string" || typeof url !== "string") continue;
      if (skip?.has(given.name)) continue;
      add(url, identifier(given.name), given.name);
   }
   return [...byFile.entries()]
      .map(([url, items]) => {
         const from = relativeImport(queryModelURL, url);
         if (from === undefined) return "";
         // malloy-text: each item is identifier(name) or identifier(name) is identifier(declared)
         return `import { ${items.join(", ")} } from ${doubleQuotedString(from)}`;
      })
      .filter((line) => line !== "")
      .join("\n");
}
