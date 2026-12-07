// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The index rule, on every field note that reaches for the dimension index
 * (`isIndexFamilyNote`): the only spelling read is `#(index)`, and its keys
 * are {@link INDEX_KEY_PATHS}. Each of these fails the load, the finding
 * naming the text it read and the fix:
 *
 *  - `#(index_values)`, or `#(index)` spelled any other way (`index-invalid`);
 *  - another note on the same line, `#(index) #(doc) "…"`, which the tag
 *    parser reads as a comment (`index-invalid`);
 *  - a bare word or a value list, `#(index) primary_key` (`index-invalid`);
 *  - a payload that does not parse (`index-unparseable`);
 *  - a key outside the set (`index-unknown-key`), or one the route retired
 *    (`index-retired-key`).
 *
 * Where the note sits is the registry's placement check: `index` attaches
 * to dimensions only (annotation_placement.ts).
 */

import type { DocumentLocation } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   INDEX_KEY_PATHS,
   isIndexNote,
   nearestKey,
   payloadOfNote,
   payloadsOnRoute,
   publisherRouteOf,
   PUBLISHER_ROUTES,
   tagPayloadKeys,
   type AnnotationFinding,
} from "./annotation_reader";
import { parseBounded } from "./motly";

export const INDEX_INVALID_CODE = "index-invalid";
export const INDEX_UNPARSEABLE_CODE = "index-unparseable";
export const INDEX_UNKNOWN_KEY_CODE = "index-unknown-key";
export const INDEX_RETIRED_KEY_CODE = "index-retired-key";

/** `refresh=, freshness.window= and freshness.fallback=`. */
const KEYS_WORDS = ((paths: string[]) =>
   `${paths.slice(0, -1).join(", ")} and ${paths.at(-1)}`)(
   INDEX_KEY_PATHS.map((path) => `${path}=`),
);

const REMOVE_IT = `remove it: #(index) reads only ${KEYS_WORDS}`;

/** Bare words an author writes for a key column, which the source declares. */
const PRIMARY_KEY_WORDS: ReadonlySet<string> = new Set([
   "primary_key",
   "primary",
]);

const PRIMARY_KEY_FIX =
   "remove it; a primary key is declared with `primary_key:` on the source";

/** Where the first `#` outside quotes is in `payload`, or -1. */
function unquotedHash(payload: string): number {
   let quote: string | undefined;
   for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (quote) {
         if (c === "\\") i++;
         else if (c === quote) quote = undefined;
      } else if (c === '"' || c === "'" || c === "`") {
         quote = c;
      } else if (c === "#") {
         return i;
      }
   }
   return -1;
}

/**
 * The findings on one note that reaches for the index (its full text): none
 * for a `#(index)` that reads cleanly.
 */
export function indexNoteFindings(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding[] {
   const trimmed = text.trimStart();
   const written = trimmed.split(/[\r\n]/, 1)[0]?.trimEnd() ?? "";
   const malformed = (
      code: string,
      message: string,
      rewrite: string,
   ): AnnotationFinding => ({
      route: "index",
      outcome: "malformed",
      code,
      message: `\`${written}\`: ${message}`,
      rewrite,
      ...(at ? { at } : {}),
   });

   if (!isIndexNote(trimmed)) {
      const route = publisherRouteOf(trimmed);
      const retired =
         route === "index_values" || /^#\s*\(\s*index_values\b/.test(trimmed);
      const [payload] =
         route === "index" || route === "index_values"
            ? payloadsOnRoute([trimmed], route)
            : [];
      const dropped = tagPayloadKeys(payload ?? "").filter(
         (key) => !INDEX_KEY_PATHS.some((path) => path.split(".")[0] === key),
      );
      return [
         malformed(
            INDEX_INVALID_CODE,
            retired
               ? "`#(index_values)` is no longer read"
               : "the index reads only `#(index)`, spelled exactly, on a line of its own",
            `write \`#(index)\`${dropped.length > 0 ? ` without ${dropped.map((key) => `${key}=`).join(", ")}, which it does not read` : ""}`,
         ),
      ];
   }

   const findings: AnnotationFinding[] = [];
   const payload = payloadOfNote(trimmed);
   const hash = unquotedHash(payload);
   const head = hash < 0 ? payload : payload.slice(0, hash);
   if (hash >= 0) {
      const rest = payload.slice(hash).trim();
      const doc = /^#\s*\(\s*doc\b/.test(rest) || rest.startsWith('#"');
      findings.push(
         malformed(
            INDEX_INVALID_CODE,
            `\`${rest}\` shares the line, where the tag parser reads it as a comment, so it is not read`,
            doc
               ? "move `#(doc)` to its own line"
               : `move \`${rest}\` to its own line`,
         ),
      );
   }

   const { tag, messages } = parseBounded([`# ${head}`]);
   if (!tag || messages.length > 0) {
      const valueList = /^\s*["'`[\d-]/.test(head);
      findings.push(
         valueList
            ? malformed(
                 INDEX_INVALID_CODE,
                 "#(index) takes keys, not a value list",
                 REMOVE_IT,
              )
            : malformed(
                 INDEX_UNPARSEABLE_CODE,
                 `does not parse (${messages[0] ?? "unreadable"}), so its keys cannot be read`,
                 `fix its syntax, as #(index) ${INDEX_KEY_PATHS[0]}="…"`,
              ),
      );
      return findings;
   }
   findings.push(...keyFindings(tag, "", malformed));
   return findings;
}

/** A finding for each word or key under `tag` that `#(index)` does not read. */
function keyFindings(
   tag: Tag,
   prefix: string,
   malformed: (
      code: string,
      message: string,
      rewrite: string,
   ) => AnnotationFinding,
): AnnotationFinding[] {
   const findings: AnnotationFinding[] = [];
   for (const [key, value] of tag.entries()) {
      // A deletion (`-key`) declares nothing.
      if (!tag.has(key)) continue;
      const path = prefix ? `${prefix}.${key}` : key;
      if (value.getEq() === undefined && !value.hasProperties()) {
         findings.push(
            PRIMARY_KEY_WORDS.has(path.toLowerCase())
               ? malformed(
                    INDEX_INVALID_CODE,
                    `\`${path}\` is a bare word #(index) does not read`,
                    PRIMARY_KEY_FIX,
                 )
               : INDEX_KEY_PATHS.includes(path)
                 ? malformed(
                      INDEX_INVALID_CODE,
                      `\`${path}\` has no value`,
                      `give it one, as ${path}="…"`,
                   )
                 : malformed(
                      INDEX_INVALID_CODE,
                      `\`${path}\` is a bare word #(index) does not read`,
                      REMOVE_IT,
                   ),
         );
         continue;
      }
      if (INDEX_KEY_PATHS.includes(path)) continue;
      if (INDEX_KEY_PATHS.some((known) => known.startsWith(`${path}.`))) {
         findings.push(...keyFindings(value, path, malformed));
         continue;
      }
      const retired = PUBLISHER_ROUTES.index?.retiredKeys;
      if (!prefix && retired && Object.hasOwn(retired, key)) {
         findings.push(
            malformed(
               INDEX_RETIRED_KEY_CODE,
               `\`${key}=\` is no longer read on #(index)`,
               retired[key] ?? REMOVE_IT,
            ),
         );
         continue;
      }
      const near = nearestKey(path, new Set(INDEX_KEY_PATHS));
      findings.push(
         malformed(
            INDEX_UNKNOWN_KEY_CODE,
            `\`${path}=\` is not a key #(index) reads, so it does nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
            REMOVE_IT,
         ),
      );
   }
   return findings;
}
