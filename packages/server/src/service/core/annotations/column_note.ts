// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(column)` route's check, on every note a package writes on a field:
 * a dimension, a measure, or a query's or view's output. The route reads one
 * key, `compare=`, and accepts one value, `"exact"`, which an extract's
 * output reads (service/extracts/extract_scan.ts) and which does nothing
 * anywhere else. A note that does not parse, sets another key (`type=`
 * included), sets another value, or reads the environment (`@env.`) fails
 * the load: a declaration that is silently not read is an invalid annotation.
 */

import { Annotations, type DocumentLocation } from "@malloydata/malloy";
import { readRouteTag, type AnnotationFinding } from "./annotation_reader";
import { hasEnvReference } from "./motly";

export const COLUMN_UNPARSEABLE_CODE = "column-unparseable";
export const COLUMN_UNKNOWN_KEY_CODE = "column-unknown-key";
export const COLUMN_INVALID_CODE = "column-invalid";

/** The one value `compare=` takes. */
export const COLUMN_COMPARE_VALUE = "exact";

const COMPARE_FIX =
   'write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note';

/** A location for a note that has none, so Malloy's parse can place it. */
const NOWHERE: DocumentLocation = {
   url: "internal://column",
   range: {
      start: { line: 0, character: 0 },
      end: { line: 0, character: 0 },
   },
};

/**
 * What one `#(column)` note (its full text, on the `column` route) declares:
 * its `compare=` when the note reads cleanly, and a `malformed` finding for
 * each reason it does not.
 */
export function readColumnNote(
   text: string,
   at?: DocumentLocation,
): { compare?: string; findings: AnnotationFinding[] } {
   const written = text.trim().split(/[\r\n]/, 1)[0] ?? "";
   const malformed = (
      code: string,
      message: string,
      rewrite: string,
   ): AnnotationFinding => ({
      route: "column",
      outcome: "malformed",
      code,
      message: `\`${written}\`: ${message}`,
      rewrite,
      ...(at ? { at } : {}),
   });
   // `compare=@env.X` is dropped by the reader, which would silently turn
   // the exact comparison off (annotation decision D1).
   if (hasEnvReference(text)) {
      return {
         findings: [
            malformed(
               COLUMN_INVALID_CODE,
               "reads the environment, which a #(column) note never does, so its compare= is not read",
               COMPARE_FIX,
            ),
         ],
      };
   }
   const annotations = new Annotations({
      notes: [{ text, at: at ?? NOWHERE }],
   } as unknown as ConstructorParameters<typeof Annotations>[0]);
   const { tag, log, findings } = readRouteTag(annotations, "column");
   const error = log.find((m) => m.severity === "error");
   if (error) {
      return {
         findings: [
            malformed(
               COLUMN_UNPARSEABLE_CODE,
               `does not parse (${error.message}), so its compare= cannot be read`,
               'fix its syntax, as #(column) compare="exact"',
            ),
         ],
      };
   }
   const problems = findings.map((f) =>
      malformed(
         COLUMN_UNKNOWN_KEY_CODE,
         f.message,
         "remove it: #(column) reads only compare=",
      ),
   );
   const compare = tag.text("compare");
   if (tag.has("compare") && compare !== COLUMN_COMPARE_VALUE) {
      problems.push(
         malformed(
            COLUMN_INVALID_CODE,
            compare === undefined
               ? "compare= has no quoted value"
               : `compare="${compare}" is not read`,
            COMPARE_FIX,
         ),
      );
   }
   return problems.length > 0 || compare === undefined
      ? { findings: problems }
      : { compare, findings: [] };
}
