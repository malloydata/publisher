// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The index rule, on every field note that reaches for the dimension index
 * (`isIndexFamilyNote`): the only spelling read is `#(index)`, and its keys
 * are {@link INDEX_KEY_PATHS}. Each of these fails the load, the finding
 * naming the text it read and the fix:
 *
 *  - `#(index_values)`, the retired spelling (`index-values-retired`);
 *  - `#(index)` spelled any other way (`index-near-miss`);
 *  - another note on the same line, `#(index) #(doc) "…"`, which the tag
 *    parser reads as a comment (`index-bad-value`);
 *  - a bare word or a value list, `#(index) primary_key` (`index-bad-value`);
 *  - a payload that does not parse (`index-unparseable`);
 *  - a key outside the set (`index-unknown-key`), or one the route retired
 *    (`index-retired-key`);
 *  - a value the key does not take (`index-bad-value`): a `refresh=` other
 *    than `full` or `incremental`, or a `freshness.window=` or
 *    `freshness.fallback=` the freshness grammar refuses, the retired
 *    `fallback="fail"` named as such (materialization/domain/freshness.ts).
 *
 * Where the note sits is the registry's placement check: `index` attaches
 * to dimensions only (annotation_placement.ts).
 */

import { Annotations, type DocumentLocation } from "@malloydata/malloy";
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
   writesPath,
   tagPayloadKeys,
   type AnnotationFinding,
} from "./annotation_reader";
import {
   FRESHNESS_FALLBACKS,
   freshnessKeyProblem,
} from "../../materialization/domain/freshness";
import { REFRESH_MODES } from "../../materialization/domain/incremental";
import { parseBounded, parseRouteTag } from "./motly";

/** A key with no value, a bad value, a value list or text sharing the line. */
const INDEX_BAD_VALUE_CODE = "index-bad-value";
/** A spelling that reaches for `#(index)` but is not it. */
const INDEX_NEAR_MISS_CODE = "index-near-miss";
const INDEX_VALUES_RETIRED_CODE = "index-values-retired";
const INDEX_UNPARSEABLE_CODE = "index-unparseable";
const INDEX_UNKNOWN_KEY_CODE = "index-unknown-key";
const INDEX_RETIRED_KEY_CODE = "index-retired-key";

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

const quoted = (values: readonly string[]) =>
   values.map((value) => `"${value}"`).join(" or ");

/**
 * Why `#(index)` refuses the value it read at `path`, and its fix, or
 * undefined for a value the key takes. The freshness keys give the message
 * every mechanism gives (materialization/domain/freshness.ts), split at its
 * fix.
 */
function valueProblem(
   path: string,
   text: string | undefined,
): { why: string; fix: string } | undefined {
   let problem: string | undefined;
   if (path === "refresh") {
      problem =
         text !== undefined &&
         (REFRESH_MODES as readonly string[]).includes(text)
            ? undefined
            : `has a refresh= that is not one of ${REFRESH_MODES.join(", ")}: use ${quoted(REFRESH_MODES)}`;
   } else if (path === "freshness.window") {
      problem = freshnessKeyProblem("window", text);
   } else if (path === "freshness.fallback") {
      problem = freshnessKeyProblem("fallback", text);
      if (problem !== undefined && !problem.includes(": ")) {
         problem = `${problem}: use ${quoted(FRESHNESS_FALLBACKS)}`;
      }
   }
   if (problem === undefined) return undefined;
   const split = problem.indexOf(": ");
   const why = problem.slice(0, split);
   return {
      why: why.startsWith("has a ") ? `#(index) ${why}` : why,
      fix: problem.slice(split + 2),
   };
}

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

/** Why a note that reaches for the index is not `#(index)`: its code, the reason and the fix. */
function spellingProblem(text: string): {
   code: string;
   why: string;
   fix: string;
} {
   const route = publisherRouteOf(text);
   const word = INDEX_ROUTE_WORD.exec(text)?.[1] ?? "";
   if (word === "index_values") {
      const [payload] =
         route === "index_values" ? payloadsOnRoute([text], route) : [];
      const keys = PUBLISHER_ROUTES.index?.keys;
      const dropped = tagPayloadKeys(payload ?? "").filter(
         (key) => !keys?.has(key),
      );
      return {
         code: INDEX_VALUES_RETIRED_CODE,
         why: "`#(index_values)` is no longer read",
         fix: `write \`#(index)\`${dropped.length > 0 ? ` without ${dropped.map((key) => `${key}=`).join(", ")}, which it does not read` : ""}`,
      };
   }
   if (word !== "index") {
      return {
         code: INDEX_NEAR_MISS_CODE,
         why: `\`${word}\` is not read as \`#(index)\``,
         fix: "write `#(index)`",
      };
   }
   if (/^#\(index\)\S/.test(text)) {
      return {
         code: INDEX_NEAR_MISS_CODE,
         why: "nothing glued to `#(index)` is read",
         fix: "put a space after `#(index)`",
      };
   }
   if (
      /^#\(\s*index\b[^)]*\S\s*\)/.test(text) &&
      !/^#\(\s*index\s*\)/.test(text)
   ) {
      return {
         code: INDEX_NEAR_MISS_CODE,
         why: "its keys are inside the parentheses, where they are not read",
         fix: "write `#(index)` with its keys after it",
      };
   }
   if (/^#\s+\(|^#\(\s/.test(text) || /^#\(index\s+\)/.test(text)) {
      return {
         code: INDEX_NEAR_MISS_CODE,
         why: "a space inside or before the parentheses hides it from the index",
         fix: "write `#(index)`, with no spaces",
      };
   }
   return {
      code: INDEX_NEAR_MISS_CODE,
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
      const { code, why, fix } = spellingProblem(trimmed);
      return [malformed(code, why, fix)];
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
            INDEX_BAD_VALUE_CODE,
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
                 INDEX_BAD_VALUE_CODE,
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
      const path = prefix ? `${prefix}.${key}` : key;
      // A deletion (`-key`) declares nothing: of a key the route reads or
      // has retired, it is fine; of any other, it is the unknown key. A
      // group a later note writes into is read below, key by key.
      if (!tag.has(key) && !writesPath(tag, key)) {
         const retired = PUBLISHER_ROUTES.index?.retiredKeys;
         const known =
            INDEX_KEY_PATHS.some(
               (k) => k === path || k.startsWith(`${path}.`),
            ) ||
            (!prefix && retired !== undefined && Object.hasOwn(retired, key));
         if (!known) {
            findings.push(
               malformed(
                  INDEX_UNKNOWN_KEY_CODE,
                  `\`${path}=\` is not a key #(index) reads, so it does nothing`,
                  REMOVE_IT,
               ),
            );
         }
         continue;
      }
      if (value.getEq() === undefined && !value.hasProperties()) {
         findings.push(
            PRIMARY_KEY_WORDS.has(path.toLowerCase())
               ? malformed(
                    INDEX_BAD_VALUE_CODE,
                    `\`${path}\` is a bare word #(index) does not read`,
                    PRIMARY_KEY_FIX,
                 )
               : INDEX_KEY_PATHS.includes(path)
                 ? malformed(
                      INDEX_BAD_VALUE_CODE,
                      `\`${path}\` has no value`,
                      `give it one, as ${path}="…"`,
                   )
                 : malformed(
                      INDEX_BAD_VALUE_CODE,
                      `\`${path}\` is a bare word #(index) does not read`,
                      REMOVE_IT,
                   ),
         );
         continue;
      }
      if (INDEX_KEY_PATHS.includes(path)) {
         const problem = valueProblem(path, tag.text(key));
         if (problem) {
            findings.push(
               malformed(INDEX_BAD_VALUE_CODE, problem.why, problem.fix),
            );
         }
         // A key's value takes no properties of its own.
         for (const [nested] of value.entries()) {
            findings.push(
               malformed(
                  INDEX_UNKNOWN_KEY_CODE,
                  `\`${path}.${nested}=\` is not a key #(index) reads, so it does nothing`,
                  REMOVE_IT,
               ),
            );
         }
         continue;
      }
      const grouped = INDEX_KEY_PATHS.filter((known) =>
         known.startsWith(`${path}.`),
      );
      if (grouped.length > 0) {
         // A group holds keys; a value written on it is never read.
         if (value.getEq() !== undefined) {
            findings.push(
               malformed(
                  INDEX_BAD_VALUE_CODE,
                  `\`${path}=\` has a value of its own, which #(index) does not read`,
                  `write ${grouped.map((known) => `\`${known}=…\``).join(" or ")}`,
               ),
            );
         }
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

/**
 * What a dimension's `#(index)` declares, as the API reports it
 * (`index.policy` on the compile response, `indexPolicy` on `…/entities`):
 * each key present only when the note writes it. Undefined when no line is
 * `#(index)`.
 */
export interface IndexPolicy {
   refresh?: "full" | "incremental";
   freshness?: { window?: string; fallback?: "live" | "refuse" };
}

/** Where a field line read from the API's text is placed: its location is not carried. */
const FIELD_NOTE: DocumentLocation = {
   url: "internal://index",
   range: {
      start: { line: 0, character: 0 },
      end: { line: 0, character: 0 },
   },
};

/**
 * The policy a field's annotation lines declare on `#(index)`, parsed by
 * `parseRouteTag` on the `index` route, the parse `readRouteTag` makes for
 * the load's checks. A note that fails those checks ({@link
 * indexNoteFindings}) fails the load, so a loaded field's note reads cleanly
 * and its findings need no second report here.
 */
export function indexPolicyOf(
   lines: readonly string[],
): IndexPolicy | undefined {
   const notes = lines.map((line) => line.trim()).filter(isIndexNote);
   if (notes.length === 0) return undefined;
   const annotations = new Annotations({
      notes: notes.map((text) => ({ text, at: FIELD_NOTE })),
   } as unknown as ConstructorParameters<typeof Annotations>[0]);
   const { tag } = parseRouteTag(annotations, "index");
   // The load's checks refuse any other value (`index-bad-value`).
   const refresh = tag.text("refresh") as IndexPolicy["refresh"];
   const window = tag.text("freshness", "window");
   const fallback = tag.text("freshness", "fallback") as NonNullable<
      IndexPolicy["freshness"]
   >["fallback"];
   return {
      ...(refresh !== undefined && { refresh }),
      ...((window !== undefined || fallback !== undefined) && {
         freshness: {
            ...(window !== undefined && { window }),
            ...(fallback !== undefined && { fallback }),
         },
      }),
   };
}
