// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The imports of a package that spell the package's own folder (its absolute
 * path, or `../<its folder>/x.malloy`), each warned of with the path to write.
 *
 * Such an import reads the package's own file under a second URL
 * (core/compile_root.ts), by which its stored tables are not found: a stored
 * source it brings in is answered live, and a stored view or rollup over one
 * is not built.
 */

import * as path from "path";
import { compileURL, inCompileFolder } from "../core/compile_root";

export const IMPORT_BY_OWN_FOLDER_CODE = "import-by-own-folder";

/** One per file and file it imports so, whichever models compile it. */
export function ownFolderImportWarnings(
   models: Iterable<readonly [modelPath: string, modelDef: unknown]>,
   packagePath: string,
): { model: string; code: string; severity: "warn"; message: string }[] {
   const top = new URL(".", compileURL("x.malloy")).href;
   const found = new Map<
      string,
      { model: string; code: string; severity: "warn"; message: string }
   >();
   /** The imports of `file`, as a modelDef's `dependencies` nests them. */
   const walk = (file: string, imports: unknown) => {
      if (!imports || typeof imports !== "object") return;
      for (const [url, theirs] of Object.entries(imports)) {
         const plain = inCompileFolder(url, packagePath);
         if (!plain.startsWith(top)) continue;
         const target = plain.slice(top.length);
         if (plain === url) {
            walk(target, theirs);
            continue;
         }
         const write = path.posix.relative(path.posix.dirname(file), target);
         found.set(`${file} ${target}`, {
            model: file,
            code: IMPORT_BY_OWN_FOLDER_CODE,
            severity: "warn",
            message:
               `An import of ${target} spells the package's own folder. Through it, a source stored there is answered live, ` +
               `not from its table, and a stored view or rollup over that source is not built. ` +
               `Write import ${JSON.stringify(write)}`,
         });
      }
   };
   for (const [modelPath, modelDef] of models) {
      walk(
         modelPath,
         (modelDef as { dependencies?: unknown } | undefined)?.dependencies,
      );
   }
   return [...found.values()];
}
