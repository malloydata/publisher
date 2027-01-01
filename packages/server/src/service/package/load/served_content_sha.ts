// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { compileURL } from "../../core/compile_root";
import { fileKey } from "../../core/overlay_key";
import {
   computeSourceContentSha,
   UNREADABLE_SHA,
} from "../../core/package_revision";
import {
   servedContentShas,
   type PackageWorkflows,
} from "../../skills/package_workflows";
import * as path from "path";
import { pathToFileURL } from "url";
import { readPackageURL } from "../../../utils";
import { sha256Hex } from "../../address/digest";

/** A walk, and the sha of the declaration it read, which the source content sha covers. */
export interface Walked {
   walk: Pick<PackageWorkflows, "sets" | "workflows" | "contentShas">;
   declarationSha?: string;
}

/** The source content sha of what the package serves: each model's text and each file the walk read, by the shas read at load, so nothing is read again. */
export function servedContentSha(
   models: readonly { modelPath: string }[],
   fileDigests: Readonly<Record<string, string>>,
   notebookShas: ReadonlyMap<string, string>,
   walked: Walked,
): string {
   return computeSourceContentSha(
      new Map([
         ...modelContentShas(models, fileDigests, notebookShas),
         ...servedContentShas(walked.walk),
      ]),
      // The declaration is hashed whole, so an edit to a refused set or workflow moves it too.
      walked.declarationSha,
   );
}

/** {@link servedContentSha} of a version that no load has read: the model files at `paths` are read here. */
export async function contentShaOf(
   folder: string,
   paths: readonly string[],
   walked: Walked,
): Promise<string> {
   const shas = new Map<string, string>();
   for (const modelPath of paths) {
      let sha = UNREADABLE_SHA;
      try {
         const file = pathToFileURL(path.join(folder, modelPath));
         sha = sha256Hex(await readPackageURL(folder, file));
      } catch {
         // As for a load that could not read it.
      }
      shas.set(modelPath, sha);
   }
   return computeSourceContentSha(
      new Map([...shas, ...servedContentShas(walked.walk)]),
      walked.declarationSha,
   );
}

/** The sha256 of the text each model's compile read, `UNREADABLE_SHA` for a model whose file was never read. */
function modelContentShas(
   models: readonly { modelPath: string }[],
   fileDigests: Readonly<Record<string, string>>,
   notebookShas: ReadonlyMap<string, string>,
): Map<string, string> {
   return new Map(
      models.map(({ modelPath }) => {
         const key = fileKey(compileURL(modelPath).href);
         return [
            modelPath,
            fileDigests[key] ?? notebookShas.get(key) ?? UNREADABLE_SHA,
         ];
      }),
   );
}
