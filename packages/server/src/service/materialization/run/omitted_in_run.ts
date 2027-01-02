// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run records of the files that it went without, and of the sources that its plan
 * could not say. The names are those of the build plan's lists, and are written here
 * alone. A file is told as the author's own, in the package: a plan names its generated
 * files beside it.
 */

import type { components } from "../../../api";
import { COMPILE_ROOT } from "../../core/compile_root";
import { mkSourceID } from "../../core/source_identity";
import type { FileLeftOut } from "../domain/build_file";
import {
   type OmittedSourceReason,
   UPSTREAM_CHECK_INCOMPLETE,
} from "../domain/omitted_sources";
import { packageRelativeSourceID } from "../text/read_text";
import { declaringFile } from "./left_out";

type Schemas = components["schemas"];

/** In a run's `metadata`, committed or failed. */
export interface OmittedInRun {
   omittedFiles?: Schemas["OmittedFile"][];
   omittedSources?: Schemas["OmittedSource"][];
}

const MODEL_REFUSED: OmittedSourceReason = "model_refused";

/** Known only of a check that did not finish: a planner's failure may be either. */
const retryableOf = (reason: string) =>
   reason === UPSTREAM_CHECK_INCOMPLETE ? { retryable: true } : {};

/**
 * `leftOut`: the files that the run goes without and that declare a stored table.
 * `plan`: the run's own, whose list of files names each file with no model, one that
 * declares none too.
 */
export function omittedInRun(
   leftOut: readonly FileLeftOut[],
   plan: Partial<Schemas["BuildPlan"]> | null | undefined,
): OmittedInRun {
   const files = new Map<string, Schemas["OmittedFile"]>(
      leftOut.map(({ path, canRetry }) => [
         path,
         { file: path, reason: MODEL_REFUSED, retryable: canRetry },
      ]),
   );
   for (const { file, reason } of plan?.omittedFiles ?? []) {
      const own = declaringFile(mkSourceID("_", file));
      if (reason === MODEL_REFUSED || !own || files.has(own)) continue;
      files.set(own, { file: own, reason, ...retryableOf(reason) });
   }
   const omittedSources = (plan?.omittedSources ?? []).map(
      ({ sourceID, reason }) => ({
         sourceID: packageRelativeSourceID(COMPILE_ROOT, sourceID),
         reason,
         ...retryableOf(reason),
      }),
   );
   return {
      ...(files.size > 0 && {
         omittedFiles: [...files.values()].sort((a, b) =>
            a.file < b.file ? -1 : 1,
         ),
      }),
      ...(omittedSources.length > 0 && { omittedSources }),
   };
}
