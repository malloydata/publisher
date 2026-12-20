// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The retired rollup spellings, `#(preaggregate)` and `#@ preaggregate`. Each
 * fails the load as `preaggregate-retired`, a guard that never expires: the
 * finding quotes the note as written, and its rewrite is the register's
 * generic one (deprecations/registry.ts, `preaggregate-annotation`). 0.27.0
 * removed the exact `#(rollup)` line it used to build.
 *
 * Detected from the note's parsed statements, never from its text: a `#@`
 * note is retired when any key it writes, at any depth and in any case, is
 * `preaggregate` (`#@ preaggregate`, `#@ Preaggregate{grain="a"}`,
 * `#@ preaggregate.grain="a"`, `#@ -preaggregate`); a bracketed note when its
 * route, trimmed and in any case, is `preaggregate` (`#(Preaggregate )`). A
 * `#@` note that does not parse is retired when the word appears outside its
 * quoted strings, so an unreadable one fails closed.
 */

import type { DocumentLocation } from "@malloydata/malloy";
// A deep import: the statement parser keeps each key as written, a deletion
// included, which the tag the readers see does not (old_key_forms.ts reads
// it the same way).
import { parse } from "@malloydata/motly-ts-parser/build/parser/src/parser";
import type { Statement } from "@malloydata/motly-ts-parser/build/parser/src/ast";
import {
   deprecatedRouteCode,
   payloadOfNote,
   publisherRouteOf,
   type AnnotationFinding,
} from "./annotation_reader";
import { guardRefusal } from "../../../deprecations/deprecation_notes";

/** The retired word, compared in lower case, and the route it is registered as. */
const RETIRED = "preaggregate";

/** `preaggregate-retired`: every note in a retired spelling fails with it. */
export const PREAGGREGATE_RETIRED_CODE = deprecatedRouteCode(RETIRED);

/**
 * A bracketed route spaced inside its brackets (`#(Preaggregate )`), which
 * the registry routes nowhere: read too, so it fails rather than goes unread.
 */
const SPACED_ROUTE = /^##?\|?\s*[([{<]\s*([A-Za-z_]\w*)\s*[)\]}>]/;

/** A payload wholly in braces: `{preaggregate grain="a"}`. */
const BRACED = /^\s*\{([\s\S]*)\}\s*$/;

/** A block note's closer, which its payload keeps. */
const BLOCK_CLOSER = /\|##?\s*$/;

/** A quoted string, removed before the fail-closed word scan. */
const QUOTED = /"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`(?:[^`\\]|\\.)*`/g;

/** The retired word as a whole word, in any case. */
const RETIRED_WORD = /(?:^|[^\w])preaggregate(?!\w)/i;

/** Which retired spelling a note is in. */
type Retired = "route" | "directive";

/**
 * Whether `text` (a note's full text) is written in a retired rollup
 * spelling.
 */
export function isRetiredPreaggregate(text: string): boolean {
   return readRetired(text) !== undefined;
}

/**
 * The finding for a note written in a retired rollup spelling, or undefined
 * for any other note.
 */
export function retiredPreaggregateFinding(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding | undefined {
   const retired = readRetired(text);
   if (retired === undefined) return undefined;
   const written =
      text
         .trimStart()
         .split(/[\r\n]/, 1)[0]
         ?.trimEnd() ?? "";
   const spelled =
      retired === "route" ? "`#(preaggregate)`" : "`#@ preaggregate`";
   return {
      route: RETIRED,
      outcome: "malformed",
      code: PREAGGREGATE_RETIRED_CODE,
      message: `\`${written}\` is no longer read: ${spelled} is retired`,
      rewrite: guardRefusal("preaggregate-annotation"),
      ...(at ? { at } : {}),
   };
}

/** `text` read as a retired spelling, or undefined when it is not one. */
function readRetired(text: string): Retired | undefined {
   const trimmed = text.trimStart();
   // The route as the registry reads it: every bracket (`#(…)`, `#[…]`,
   // `#<…>`, `#{…}`), a block note (`#|(…) … |#`), a glued payload.
   const route = publisherRouteOf(trimmed);
   if (route !== undefined && route !== "@") {
      return route.toLowerCase() === RETIRED ? "route" : undefined;
   }
   if (route === undefined) {
      const spaced = SPACED_ROUTE.exec(trimmed);
      if (spaced) {
         return spaced[1]?.toLowerCase() === RETIRED ? "route" : undefined;
      }
   }
   // `#@ …`, `#|@ … |#`, and `#@Preaggregate`, glued, which the registry
   // routes nowhere.
   // Read from the text, not the route, so a glued one fails closed too.
   if (route !== "@" && !trimmed.startsWith("#@")) return undefined;
   const payload = (
      route === "@" ? payloadOfNote(trimmed) : trimmed.slice("#@".length)
   ).replace(BLOCK_CLOSER, "");
   if (!payload.toLowerCase().includes(RETIRED)) return undefined;
   const written = keysOf(payload);
   if (written === undefined) {
      // Unparseable: fail closed on the word outside quoted strings.
      return RETIRED_WORD.test(payload.replace(QUOTED, " "))
         ? "directive"
         : undefined;
   }
   return written.some((path) => path.some((k) => k.toLowerCase() === RETIRED))
      ? "directive"
      : undefined;
}

/** The path of every key `payload` writes, or undefined when it does not parse. */
function keysOf(payload: string): string[][] | undefined {
   const read = (text: string): string[][] | undefined => {
      try {
         const out: string[][] = [];
         flatten(parse(text), [], out);
         return out;
      } catch {
         return undefined;
      }
   };
   // `#@ {preaggregate grain="a"}`: keys in braces, which the parser
   // refuses at the top level, read as the keys inside them.
   const braced = BRACED.exec(payload);
   return read(payload) ?? (braced ? read(braced[1] ?? "") : undefined);
}

function flatten(
   statements: readonly Statement[],
   prefix: string[],
   out: string[][],
): void {
   for (const statement of statements) {
      if (statement.kind === "clearAll") continue;
      const path = [...prefix, ...statement.path];
      out.push(path);
      if (statement.kind !== "define" && statement.properties)
         flatten(statement.properties, path, out);
   }
}
