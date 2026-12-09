// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired rollup spellings, `#(preaggregate)` and `#@ preaggregate`. Each
 * fails the load as `rollup-invalid`, the finding naming the note as written
 * and the exact `#(rollup)` line to write instead:
 *
 *  - `#(preaggregate) …` is `#(rollup) …`, the same keys as written;
 *  - `#@ preaggregate …` is `#(rollup)` with its keys translated one to one:
 *    `grain` (a comma-separated string becomes a list), `name`, `namespace`,
 *    `storage` and every `freshness.*` key. A key `#(rollup)` has no
 *    equivalent for is named, and left out of the rewrite;
 *  - `#@ -preaggregate`, which cleared the lines above it, is removed.
 *
 * The keys may be written beside the directive or inside it
 * (`#@ preaggregate { grain="a" }`); the nested form wins, key by key.
 */

import type { DocumentLocation } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   payloadOfNote,
   payloadsOnRoute,
   publisherRouteOf,
   ROLLUP_INVALID_CODE,
   sigilLineNames,
   sigilLineOpens,
   type AnnotationFinding,
} from "./annotation_reader";
import { annotationValue } from "./malloy_text";
import { parseBounded } from "./motly";

/** The retired bracketed spelling. */
const RETIRED_ROUTE = "preaggregate";

/** The `#@` keys carried onto `#(rollup)` with their value as written. */
const PLACEMENT_KEYS: ReadonlySet<string> = new Set([
   "name",
   "namespace",
   "storage",
]);

/** A key the rewrite can spell bare. */
const BARE_KEY = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** The fallback rewrite, for a line whose keys cannot be read. */
const SAME_KEYS =
   'write `#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`)';

/**
 * Whether `text` (a note's full text) is written in a retired rollup
 * spelling: on the `#(preaggregate)` route, or a `#@` line that names the
 * `preaggregate` directive.
 */
export function isRetiredPreaggregate(text: string): boolean {
   const trimmed = text.trimStart();
   if (publisherRouteOf(trimmed) === RETIRED_ROUTE) return true;
   if (
      sigilLineOpens(trimmed, "@", "preaggregate") ||
      sigilLineOpens(trimmed, "@", "- preaggregate")
   ) {
      return true;
   }
   // `#@ persist preaggregate grain="c"`: the directive after another key.
   if (!sigilLineNames(trimmed, "@", "preaggregate")) return false;
   const { tag, messages } = parseBounded([`# ${payloadOfNote(trimmed)}`]);
   return tag !== undefined && messages.length === 0 && tag.has("preaggregate");
}

/**
 * The finding for a note written in a retired rollup spelling, or undefined
 * for any other note.
 */
export function retiredPreaggregateFinding(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding | undefined {
   if (!isRetiredPreaggregate(text)) return undefined;
   const trimmed = text.trimStart();
   const written = trimmed.split(/[\r\n]/, 1)[0]?.trimEnd() ?? "";
   const { why, rewrite } =
      publisherRouteOf(trimmed) === RETIRED_ROUTE
         ? routeRewrite(written)
         : directiveRewrite(trimmed);
   return {
      route: "rollup",
      outcome: "malformed",
      code: ROLLUP_INVALID_CODE,
      message: `\`${written}\` is no longer read: ${why}`,
      rewrite,
      ...(at ? { at } : {}),
   };
}

/** `#(preaggregate) …` is `#(rollup) …`, its payload as written. */
function routeRewrite(written: string): { why: string; rewrite: string } {
   const level = written.startsWith("##") ? "##" : "#";
   const [payload = ""] = payloadsOnRoute([written], RETIRED_ROUTE);
   return {
      why: "`#(preaggregate)` is retired; `#(rollup)` takes the same keys",
      rewrite: `write \`${level}(rollup)${payload.trim() ? ` ${payload.trim()}` : ""}\``,
   };
}

/** `#@ preaggregate …` as the `#(rollup)` line it meant. */
function directiveRewrite(text: string): { why: string; rewrite: string } {
   const retired = "`#@ preaggregate` is retired";
   if (sigilLineOpens(text, "@", "- preaggregate")) {
      return {
         why: `${retired}, and \`#(rollup)\` lines are not cleared`,
         rewrite:
            "remove it, and the `#@ preaggregate` lines above it that it cleared",
      };
   }
   const { tag, messages } = parseBounded([`# ${payloadOfNote(text)}`]);
   if (!tag || messages.length > 0) {
      return { why: retired, rewrite: SAME_KEYS };
   }
   const translated = rollupLineOf(tag);
   if (translated === undefined) return { why: retired, rewrite: SAME_KEYS };
   const { line, dropped } = translated;
   const none =
      dropped.length === 0
         ? ""
         : `; ${dropped.map((key) => `\`${key}\``).join(", ")} ${dropped.length === 1 ? "has" : "have"} no \`#(rollup)\` equivalent, so the rewrite leaves ${dropped.length === 1 ? "it" : "them"} out`;
   return { why: `${retired}${none}`, rewrite: `write \`${line}\`` };
}

/**
 * The `#(rollup)` line a parsed `#@ preaggregate` payload means, and the
 * keys it has no equivalent for, or undefined when a key cannot be spelled.
 */
function rollupLineOf(
   tag: Tag,
): { line: string; dropped: string[] } | undefined {
   const inner = tag.tag("preaggregate");
   const keys = new Set<string>([
      ...[...tag.entries()]
         .map(([key]) => key)
         .filter((key) => key !== "preaggregate" && tag.has(key)),
      ...[...(inner?.entries() ?? [])]
         .map(([key]) => key)
         .filter((key) => inner?.has(key)),
   ]);
   const from = (key: string): Tag => (inner?.has(key) ? inner : tag);
   const parts: string[] = [];
   const dropped: string[] = [];
   for (const key of keys) {
      if (!BARE_KEY.test(key)) return undefined;
      const source = from(key);
      if (key === "grain") {
         parts.push(
            `grain=[${grainOf(source).map(annotationValue).join(", ")}]`,
         );
      } else if (PLACEMENT_KEYS.has(key)) {
         parts.push(`${key}=${annotationValue(source.text(key) ?? "")}`);
      } else if (key === "freshness") {
         const value = source.text("freshness");
         if (value !== undefined) {
            parts.push(`freshness=${annotationValue(value)}`);
         }
         for (const [sub, group] of source.tag("freshness")?.entries() ?? []) {
            if (!BARE_KEY.test(sub) || [...group.entries()].length > 0) {
               return undefined;
            }
            parts.push(
               `freshness.${sub}=${annotationValue(group.text() ?? "")}`,
            );
         }
      } else {
         dropped.push(key);
      }
   }
   return { line: ["#(rollup)", ...parts].join(" "), dropped };
}

/**
 * A grain as a list of names: a list as written, or a string split on
 * commas (whitespace around each name dropped, empty entries left out).
 */
function grainOf(tag: Tag): string[] {
   const items = tag.array("grain");
   if (items) {
      return items
         .map((item) => item.text())
         .filter((text): text is string => text !== undefined);
   }
   return (tag.text("grain") ?? "")
      .split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0);
}
