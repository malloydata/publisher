// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Compiler port over a package's files on disk: {@link GeneratedFiles}
 * whose runtime factory is the server's model runtime, compiling as the
 * package's `modelPath` compiles, with a set of connections. Used on the main
 * thread (the build plan, the served copy, the rollup and view legs); the
 * load worker hands `GeneratedFiles` its own factory instead and never loads
 * this module, nor what the model runtime imports.
 *
 * With `generated_files.ts`, the module's only caller of `createModelRuntime`.
 */

import {
   createModelRuntime,
   type ModelConnectionInput,
} from "../../model/model_runtime";
import { keyedOverlay } from "../../core/overlay_key";
import { GeneratedFiles } from "./generated_files";

/**
 * Generated files over `packagePath`'s files, compiled as `modelPath` would
 * be, with `config`'s connections.
 */
export function packageFiles(
   packagePath: string,
   modelPath: string,
   config: ModelConnectionInput,
): GeneratedFiles {
   return GeneratedFiles.over(async (overlay, written, virtualMap) => {
      const { runtime, importBaseURL, modelURL } = await createModelRuntime(
         packagePath,
         modelPath,
         config,
         {
            ...(overlay.size > 0 ? { overlay } : {}),
            ...(written ? { written } : {}),
            virtualMap,
         },
      );
      return { runtime, importBaseURL, modelURL };
   });
}

/**
 * {@link packageFiles} as a model compiled them: each file in `recorded` (the
 * texts that model's compile read, `readCompiledTexts`) is read as that
 * text, not the file on disk now, so a variant compiled over a model the
 * package keeps serving after a failed reload compiles as that model did. A
 * file not recorded, or no record at all, is read from disk; an overlay a
 * caller passes wins over both. The overlay keys in `written` are read as
 * written, never re-rooted (createModelRuntime's `written`).
 */
export function servedPackageFiles(
   packagePath: string,
   modelPath: string,
   config: ModelConnectionInput,
   recorded: ReadonlyMap<string, string> | undefined,
   written?: ReadonlySet<string>,
): GeneratedFiles {
   if (!recorded && !written) {
      return packageFiles(packagePath, modelPath, config);
   }
   const base = keyedOverlay(recorded ?? new Map());
   return GeneratedFiles.over(async (overlay, alsoWritten, virtualMap) => {
      const read = new Set([...(written ?? []), ...(alsoWritten ?? [])]);
      const { runtime, importBaseURL, modelURL } = await createModelRuntime(
         packagePath,
         modelPath,
         config,
         {
            overlay: new Map([...base, ...overlay]),
            ...(read.size > 0 ? { written: read } : {}),
            virtualMap,
         },
      );
      return { runtime, importBaseURL, modelURL };
   });
}
