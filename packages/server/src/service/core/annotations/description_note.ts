// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deprecated description spellings on a given. `#(doc)` is the one
 * description of what it sits on, a given's helper text included, so the two
 * spellings a given's helper text used to take warn as
 * `description-deprecated`, each with the exact `#(doc)` line to write. They
 * are in use, so until 0.31.0 fails the load on them a given with no `#(doc)`
 * still takes its helper text from them ({@link deprecatedDescriptionText}):
 *
 *  - `#(description="…")`, an app route that never existed (Malloy reports a
 *    value of more than one word as `malformed-route`), and `#(description) …`.
 *  - `# description="…"`, a key of the given's `#` control tag.
 *
 * Elsewhere `#(description)` is some other app's route, and a field's
 * `# description=` the renderer's: neither is Publisher's, so neither is
 * checked. A misplaced `#(markdown)` is the placement check's
 * (`misplacedAs` on its registry entry).
 */

import type { DocumentLocation } from "@malloydata/malloy";
import {
   payloadsOnRoute,
   publisherRouteOf,
   type AnnotationFinding,
} from "./annotation_reader";
import { hasEnvReference, parseBounded, tagText } from "./motly";

/** Every deprecated description spelling warns with this code. */
export const DESCRIPTION_DEPRECATED_CODE = "description-deprecated";

/** What every deprecated description spelling's warning says. */
const DEPRECATED =
   "is deprecated: a given's helper text is its `#(doc)`, the one description, and 0.31.0 fails the load on it";

/** The key a given's `#` control tag reads only until 0.31.0. */
export const RETIRED_GIVEN_TAG_KEY = "description";

/** `#(description`, spaced or glued, at either level: the deprecated route spelling. */
const DESCRIPTION_ROUTE = /^#{1,2}\|?\s*\(\s*description\b/i;

/** `#(description="…")` or `#(description='…')`: the quoted value. */
const GLUED_VALUE =
   /^#{1,2}\s*\(\s*description\s*=\s*(["'])((?:\\.|(?!\1).)*)\1/i;

/** `#(description) …`: the text after the route. */
const ROUTED_TEXT = /^#{1,2}\|?\s*\(\s*description\s*\)\s*([\s\S]*)$/i;

/** A `description=` key on a `#` tag line, found by its spelling. */
const ENV_KEYED = /(?:^|[\s{])description\s*=/;

/** A note on a given and where it was written. */
export interface GivenNote {
   text: string;
   at?: DocumentLocation;
   subject?: string;
}

/** The `#(doc)` line that says `text`, or a placeholder when there is none. */
function docLine(text: string | undefined): string {
   const said = text?.replace(/\s+/g, " ").trim();
   return `#(doc) ${said ? said : "<the helper text>"}`;
}

/** Unquote a `"…"` or `'…'` payload; anything else as written. */
function unquoted(text: string): string {
   const trimmed = text.trim();
   const quoted = /^(["'])((?:\\.|(?!\1).)*)\1$/.exec(trimmed);
   return quoted ? quoted[2].replace(/\\(.)/g, "$1") : trimmed;
}

/**
 * The helper text a given's notes say in a deprecated description spelling,
 * the first that says any, or undefined. Read only when the given has no
 * `#(doc)`.
 */
export function deprecatedDescriptionText(
   texts: readonly string[],
): string | undefined {
   for (const text of texts) {
      const said = deprecatedDescription({ text })?.said?.trim();
      if (said) return said;
   }
   return undefined;
}

/**
 * The `description-deprecated` finding for a note on a given written in a
 * deprecated description spelling, or undefined for any other note.
 */
export function deprecatedDescriptionFinding(
   note: GivenNote,
): AnnotationFinding | undefined {
   return deprecatedDescription(note)?.finding;
}

/** The finding for a deprecated description note, and the text it says. */
function deprecatedDescription(
   note: GivenNote,
): { finding: AnnotationFinding; said?: string } | undefined {
   const text = note.text.trim();
   const finding = (message: string, rewrite: string): AnnotationFinding => ({
      route: "doc",
      outcome: "deprecated",
      code: DESCRIPTION_DEPRECATED_CODE,
      message,
      rewrite,
      ...(note.subject ? { subject: note.subject } : {}),
      ...(note.at ? { at: note.at } : {}),
   });
   const keyMessage = `\`description=\` on a given's \`#\` tag ${DEPRECATED}`;
   const shown = text.split(/\r?\n/, 1)[0] ?? "";
   if (DESCRIPTION_ROUTE.test(text)) {
      const glued = GLUED_VALUE.exec(text);
      const said = glued
         ? glued[2].replace(/\\(.)/g, "$1")
         : unquoted(ROUTED_TEXT.exec(text)?.[1] ?? "");
      return {
         said,
         finding: finding(
            `\`${shown}\` ${DEPRECATED}`,
            `write \`${docLine(said)}\` in its place`,
         ),
      };
   }
   // A given's `#` control tag: `description=` is the deprecated key.
   if (publisherRouteOf(text) !== "") return undefined;
   // A line that reads the environment is never parsed (motly.ts), so the
   // key is found by its spelling, and its value is not read.
   if (hasEnvReference(text)) {
      if (!ENV_KEYED.test(text)) return undefined;
      return {
         finding: finding(
            keyMessage,
            `remove \`description=\`, and write \`${docLine(undefined)}\` on its own line above the given`,
         ),
      };
   }
   const [payload = ""] = payloadsOnRoute([text], "");
   const { tag, messages } = parseBounded([`# ${payload}`]);
   if (!tag || messages.length > 0 || !tag.has(RETIRED_GIVEN_TAG_KEY)) {
      return undefined;
   }
   const said = tagText(tag, RETIRED_GIVEN_TAG_KEY)?.trim();
   const others = [...tag.entries()].some(
      ([key]) => key !== RETIRED_GIVEN_TAG_KEY,
   );
   // Nothing said: the exact rewrite is to drop it.
   if (!said) {
      return {
         finding: finding(
            keyMessage,
            others ? "remove `description=` from the tag" : "remove the line",
         ),
      };
   }
   return {
      said,
      finding: finding(
         keyMessage,
         others
            ? `remove \`description=\` from the tag, and write \`${docLine(said)}\` on its own line above the given`
            : `write \`${docLine(said)}\` in its place`,
      ),
   };
}
