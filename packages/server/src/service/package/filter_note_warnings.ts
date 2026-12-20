// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../../api";
import { refusesSource } from "../governance/filter";
import type { Model } from "./model";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

/**
 * A `#(filter)` note the query path cannot apply: the registry's code for a
 * filter that is written where nothing reads it or cannot be read.
 */
const FILTER_INVALID = "filter-invalid";

/**
 * The `#(filter)` warnings the annotation scan cannot make, on the source and
 * in the file that declares it: a malformed `required` or `implicit` note,
 * which makes the source refuse every query until it is fixed (an `error`,
 * beside the scan's own finding naming what is wrong), and a note written on
 * the source's name rather than above its statement, which Malloy files
 * where filters are not read. A malformed note that refuses nothing is the
 * scan's finding alone (annotation_near_miss.ts).
 */
export function filterNoteWarnings(
   models: ReadonlyMap<string, Model>,
): ApiPackageWarning[] {
   return Array.from(models).flatMap(([modelPath, model]) =>
      model
         .declaredFilterNoteFindings()
         .flatMap((finding): ApiPackageWarning[] => {
            if (finding.kind === "invalid") {
               const { note } = finding;
               if (!refusesSource(note)) return [];
               const flag = note.required ? "a required" : "an implicit";
               return [
                  {
                     model: modelPath,
                     subject: finding.source,
                     code: FILTER_INVALID,
                     severity: "error" as const,
                     message: `Source ${finding.source} has ${flag} #(filter) annotation that cannot be read (${note.message}), so the source answers no query until it is fixed: ${note.annotation}`,
                  },
               ];
            }
            return [
               {
                  model: modelPath,
                  subject: finding.source,
                  code: FILTER_INVALID,
                  severity: "warn" as const,
                  message: `Source ${finding.source} has a #(filter) annotation written on the source's name rather than above its statement, where filters are not read, so it does not apply. Move it above the source: statement, or declare a given: instead: ${finding.annotation}`,
               },
            ];
         }),
   );
}
