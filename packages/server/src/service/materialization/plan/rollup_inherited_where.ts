// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan's proof of a rollup base's inherited `where:`.
 *
 * A rollup's build reads its base's rows, filtered by every `where:` the base
 * inherits. A query reads the rollup's table, never that build, so the
 * inherited-filter guard does not walk into the build at read
 * (`FreshnessContext.storedTableReads`). The proof is made here instead,
 * once: the guard's own walk, on the base as the compile of its own file holds
 * it, with the package's other files compiled as the walk asks for them, the
 * way live proves it against the package's models. A base that fails it is
 * not built, so a rollup never answers a query live refuses.
 */

import type { ModelDef, SourceDef } from "@malloydata/malloy";
import { fileURLToPath, pathToFileURL } from "url";
import * as path from "path";
import {
   assertInheritedSourceFiltersBind,
   inheritedFilterReasonOf,
   InheritedFilterUnverifiedError,
   type InheritedFilterReason,
} from "../../filter_binding_guard";
import { parseSourceID } from "../../source_identity";

/** At most this many package files are compiled for one proof. */
const MAX_FILES_COMPILED = 64;

/** Why a base's inherited `where:` could not be proven. */
export interface UnprovenInheritedWhere {
   /** The guard's reason; absent when the compile does not hold the base. */
   reason?: InheritedFilterReason;
}

/**
 * Prove every `where:` the base `baseSourceID` inherits, on the base as
 * `declaringDef` (the compile of the file that declares it) holds it.
 * `compileFile` compiles another file of the package, by `file:` URL, when
 * the walk asks for it. Undefined when proven; else why not. A base the
 * compile does not hold is not proven.
 */
export async function unprovenInheritedWhere(
   baseSourceID: string,
   declaringDef: ModelDef,
   compileFile: (url: string) => Promise<ModelDef | undefined>,
): Promise<UnprovenInheritedWhere | undefined> {
   const base = [
      ...Object.values(declaringDef.contents ?? {}),
      ...Object.values(declaringDef.sourceRegistry ?? {}).map((v) => v.entry),
   ].find(
      (v) =>
         (v as { sourceID?: unknown } | undefined)?.sourceID === baseSourceID,
   ) as SourceDef | undefined;
   const declaringURL = parseSourceID(baseSourceID)?.url;
   if (!base || declaringURL === undefined) return {};
   const compiled = new Map<string, ModelDef | undefined>([
      [canonical(declaringURL), declaringDef],
   ]);
   // The walk's resolver is synchronous: a file it asks for that is not
   // compiled yet is compiled, and the walk run again, until it asks for
   // nothing new.
   for (;;) {
      const asked = new Set<string>();
      try {
         assertInheritedSourceFiltersBind(base, declaringDef, {}, (url) => {
            const key = canonical(url);
            if (compiled.has(key)) return compiled.get(key);
            asked.add(key);
            return undefined;
         });
         return undefined;
      } catch (err) {
         if (asked.size === 0 || compiled.size >= MAX_FILES_COMPILED) {
            return {
               reason:
                  err instanceof InheritedFilterUnverifiedError
                     ? err.reason
                     : inheritedFilterReasonOf(
                          err instanceof Error ? err.message : String(err),
                       ),
            };
         }
      }
      for (const url of asked) compiled.set(url, await compileFile(url));
   }
}

/**
 * A compiler of the package's own `.malloy` files under `packagePath`, for
 * {@link unprovenInheritedWhere}: any other URL compiles nothing, and a file
 * that does not compile is undefined.
 */
export function packageFileCompiler(
   packagePath: string,
   compile: (url: URL) => Promise<ModelDef>,
): (url: string) => Promise<ModelDef | undefined> {
   const root = path.resolve(packagePath) + path.sep;
   return async (url) => {
      let file: string;
      try {
         file = fileURLToPath(url);
      } catch {
         return undefined;
      }
      if (!file.startsWith(root) || !file.endsWith(".malloy")) return undefined;
      try {
         return await compile(pathToFileURL(file));
      } catch {
         return undefined;
      }
   };
}

/** `url` as the package's own compile spells it, so two spellings meet. */
function canonical(url: string): string {
   try {
      return pathToFileURL(fileURLToPath(url)).href;
   } catch {
      return url;
   }
}
