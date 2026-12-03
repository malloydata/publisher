// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../api";
import { refusesSource } from "./filter";
import type { Model } from "./model";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

/** A `#(filter)` note that does not parse. */
export const FILTER_ANNOTATION_INVALID = "filter-annotation-invalid";
/** A `#(filter)` note Malloy files where the filter walk does not read. */
export const FILTER_ANNOTATION_NOT_READ = "filter-annotation-not-read";

/**
 * One warning per `#(filter)` note the query path cannot apply as written,
 * on the source and in the file that declares it. A malformed note is
 * dropped alone (the source's well-formed filters still apply); a malformed
 * `required` or `implicit` note makes the source refuse its queries, so it is
 * an `error`.
 * A note under `notes` never applies, and says so.
 */
export function filterNoteWarnings(
   models: ReadonlyMap<string, Model>,
): ApiPackageWarning[] {
   return Array.from(models).flatMap(([modelPath, model]) =>
      model.declaredFilterNoteFindings().map((finding): ApiPackageWarning => {
         if (finding.kind === "invalid") {
            const { note } = finding;
            const refuses = refusesSource(note);
            const flag = note.required ? "a required" : "an implicit";
            return {
               model: modelPath,
               subject: finding.source,
               code: FILTER_ANNOTATION_INVALID,
               severity: refuses ? "error" : "warn",
               message: refuses
                  ? `Source ${finding.source} has ${flag} #(filter) annotation that does not parse (${note.message}), so the source answers no query until it is fixed: ${note.annotation}`
                  : `Source ${finding.source} has a #(filter) annotation that does not parse (${note.message}); it is ignored and the source's other filters still apply: ${note.annotation}`,
            };
         }
         return {
            model: modelPath,
            subject: finding.source,
            code: FILTER_ANNOTATION_NOT_READ,
            severity: "warn",
            message: `Source ${finding.source} has a #(filter) annotation written on the source's name rather than above its statement, where filters are not read, so it does not apply. Move it above the source: statement: ${finding.annotation}`,
         };
      }),
   );
}
