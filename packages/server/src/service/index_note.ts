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
   INDEX_ROUTE_WORD,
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

/**
 * Where trailing text starts in `payload`: the first `#`, `--` or `//`
 * outside quotes, or -1. The tag parser reads a `#` as a comment and
 * refuses the other two, so none of it is read.
 */
function trailingText(payload: string): number {
   let quote: string | undefined;
   for (let i = 0; i < payload.length; i++) {
      const c = payload[i];
      if (quote) {
         if (c === "\\") i++;
         else if (c === quote) quote = undefined;
      } else if (c === '"' || c === "'" || c === "`") {
         quote = c;
      } else if (
         c === "#" ||
         payload.startsWith("--", i) ||
         payload.startsWith("//", i)
      ) {
         return i;
      }
   }
   return -1;
}

/** Why a note that reaches for the index is not `#(index)`, and its fix. */
function spellingProblem(text: string): { why: string; fix: string } {
   const route = publisherRouteOf(text);
   const word = INDEX_ROUTE_WORD.exec(text)?.[1] ?? "";
   if (word === "index_values") {
      const [payload] =
         route === "index_values" ? payloadsOnRoute([text], route) : [];
      const dropped = tagPayloadKeys(payload ?? "").filter(
         (key) => !INDEX_KEY_PATHS.some((path) => path.split(".")[0] === key),
      );
      return {
         why: "`#(index_values)` is no longer read",
         fix: `write \`#(index)\`${dropped.length > 0 ? ` without ${dropped.map((key) => `${key}=`).join(", ")}, which it does not read` : ""}`,
      };
   }
   if (word !== "index") {
      return {
         why: `\`${word}\` is not read as \`#(index)\``,
         fix: "write `#(index)`",
      };
   }
   if (/^#\(index\)\S/.test(text)) {
      return {
         why: "nothing glued to `#(index)` is read",
         fix: "put a space after `#(index)`",
      };
   }
   if (
      /^#\(\s*index\b[^)]*\S\s*\)/.test(text) &&
      !/^#\(\s*index\s*\)/.test(text)
   ) {
      return {
         why: "its keys are inside the parentheses, where they are not read",
         fix: "write `#(index)` with its keys after it",
      };
   }
   if (/^#\s+\(|^#\(\s/.test(text) || /^#\(index\s+\)/.test(text)) {
      return {
         why: "a space inside or before the parentheses hides it from the index",
         fix: "write `#(index)`, with no spaces",
      };
   }
   return {
      why: "the index reads only `#(index)`, with parentheses, as a line note",
      fix: "write `#(index)`",
   };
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
      const { why, fix } = spellingProblem(trimmed);
      return [malformed(INDEX_INVALID_CODE, why, fix)];
   }

   const findings: AnnotationFinding[] = [];
   const payload = payloadOfNote(trimmed);
   const trailing = trailingText(payload);
   const head = trailing < 0 ? payload : payload.slice(0, trailing);
   if (trailing >= 0) {
      const rest = payload.slice(trailing).trim();
      const doc = /^#\s*\(\s*doc\b/.test(rest) || rest.startsWith('#"');
      findings.push(
         malformed(
            INDEX_INVALID_CODE,
            `\`${rest}\` shares the line, where it is not read`,
            doc
               ? "move `#(doc)` to its own line"
               : "remove the text after `#(index)`; write a comment as `// …` on the line above",
         ),
      );
   }

   const { tag, messages } = parseBounded([`# ${head}`]);
   if (!tag || messages.length > 0) {
      const valueList = /^\s*["'`[\d]/.test(head);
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
      // A group's key written bare (`window=`) means the grouped one.
      const near =
         INDEX_KEY_PATHS.find((known) => known.endsWith(`.${path}`)) ??
         nearestKey(path, new Set(INDEX_KEY_PATHS));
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
