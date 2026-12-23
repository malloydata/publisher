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
import { docOf } from "./doc_note";
import { hasEnvReference, parseBounded, tagText } from "./motly";

/** Every deprecated description spelling warns with this code. */
const DESCRIPTION_DEPRECATED_CODE = "description-deprecated";

/** What every deprecated description spelling's warning says. */
const DEPRECATED =
   "is deprecated: a given's helper text is its `#(doc)`, the one description, and 0.31.0 fails the load on it";

/** The key a given's `#` control tag reads only until 0.31.0. */
export const RETIRED_GIVEN_TAG_KEY = "description";

/** `#(description`, spaced or glued, at either level: the deprecated route spelling. */
const DESCRIPTION_ROUTE = /^#{1,2}\|?\s*\(\s*description\b/i;

/** `#(description="…")`, `#(description: '…')` or `#(description=Region)`: the value. */
const GLUED_VALUE =
   /^#{1,2}\|?\s*\(\s*description\s*[=:]\s*(?:(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1|([^\s()"']+)\s*\))/i;

/** `#(description) …`: the text after the route. */
const ROUTED_TEXT = /^#{1,2}\|?\s*\(\s*description\s*\)\s*([\s\S]*)$/i;

/** A `description=` key on a `#` tag line, found by its spelling. */
const ENV_KEYED = /(?:^|[\s{])description\s*=/;

/** What a given's helper text is read from: its `#(doc)`, this note, or another old spelling. */
type GivenShows = "doc" | "this" | "other";

/** A given that a note describes, and what that given shows today. */
export interface CoveredGiven {
   name: string;
   shows: GivenShows;
}

/** A note on a given and where it was written. */
interface GivenNote {
   text: string;
   at?: DocumentLocation;
   subject?: string;
   /**
    * The givens the note is on: one, or each that a `given:` statement
    * declares when the note is written before the statement. Absent, the note
    * is its `subject`'s only description.
    */
   covers?: readonly CoveredGiven[];
}

/** An old spelling as written: what it says, and how to take it off. */
interface OldSpelling {
   /** Its text; undefined for one that says nothing or cannot be read here. */
   said?: string;
   /** It says something, or should: `description=""` is only dropped. */
   asks: boolean;
   message: string;
   drop: string;
   /** The whole line is the description, so the `#(doc)` takes its place. */
   whole: boolean;
}

/** The `#(doc)` line that says `text`, or a placeholder when there is none. */
function docLine(text: string | undefined): string {
   const said = text?.replace(/\s+/g, " ").trim();
   return `#(doc) ${said ? said : "<the helper text>"}`;
}

/** Unquote a `"…"` or `'…'` payload; anything else as written. */
function unquoted(text: string): string {
   const trimmed = text.trim();
   const quoted = /^(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1$/.exec(trimmed);
   return quoted ? quoted[2].replace(/\\(.)/g, "$1") : trimmed;
}

/**
 * The index in `texts`, a given's notes in order, of the old spelling its
 * helper text is read from when it has no `#(doc)`: the last
 * `# description=`, as 0.29 read it, else the first `#(description…)`. One
 * whose text cannot be read counts only when no other says anything.
 */
function deprecatedDescriptionIndex(texts: readonly string[]): number {
   const tags: number[] = [];
   const routed: number[] = [];
   texts.forEach((text, i) =>
      (publisherRouteOf(text.trim()) === "" ? tags : routed).push(i),
   );
   const order = [...tags.reverse(), ...routed];
   const old = order.map((i) => oldSpelling(texts[i]));
   const said = old.findIndex((o) => o?.said);
   return order[said >= 0 ? said : old.findIndex((o) => o?.asks)] ?? -1;
}

/**
 * The helper text a given's notes say in a deprecated description spelling,
 * or undefined. Read only when the given has no `#(doc)`.
 */
export function deprecatedDescriptionText(
   texts: readonly string[],
): string | undefined {
   const text = texts[deprecatedDescriptionIndex(texts)];
   return text === undefined ? undefined : oldSpelling(text)?.said;
}

/** For each of a given's notes, in order, what the given shows beside it. */
export function givenShows(texts: readonly string[]): GivenShows[] {
   if (docOf(texts) !== undefined) return texts.map(() => "doc");
   const read = deprecatedDescriptionIndex(texts);
   return texts.map((_, i) => (i === read ? "this" : "other"));
}

/**
 * The `description-deprecated` finding for a note on a given written in a
 * deprecated description spelling, or undefined for any other note.
 */
export function deprecatedDescriptionFinding(
   note: GivenNote,
): AnnotationFinding | undefined {
   const old = oldSpelling(note.text);
   if (!old) return undefined;
   return {
      route: "doc",
      outcome: "deprecated",
      code: DESCRIPTION_DEPRECATED_CODE,
      message: old.message,
      rewrite: rewriteOf(
         old,
         note.covers ?? [{ name: note.subject ?? "", shows: "this" }],
      ),
      ...(note.subject ? { subject: note.subject } : {}),
      ...(note.at ? { at: note.at } : {}),
   };
}

/**
 * What to do with an old spelling so that each given it is on keeps exactly
 * the text it shows today: drop it where none of them reads it, write the
 * `#(doc)` line in its place where all of them do. Where only some do, no one
 * line keeps every text, so the `#(doc)` goes above each of those givens, and
 * the next load, where none reads the old line, says to drop it.
 */
function rewriteOf(old: OldSpelling, covers: readonly CoveredGiven[]): string {
   const one = covers.length === 1;
   const readers = covers.filter((given) => given.shows === "this");
   if (!old.asks) return old.drop;
   if (readers.length === 0) {
      const whose = one ? "the given's" : "each given's";
      return covers.every((given) => given.shows === "doc")
         ? `${old.drop}: ${whose} \`#(doc)\` already describes it`
         : `${old.drop}: ${whose} helper text is read from another note`;
   }
   const line = docLine(old.said);
   if (readers.length < covers.length) {
      const rest = covers.filter((given) => given.shows !== "this");
      return (
         `no one line keeps the text of every given this note is on, so write ` +
         `one \`#(doc)\` above each given that shows it, not above the ` +
         `\`given:\`: \`${line}\` above ${named(readers)} ` +
         `(${named(rest)} already ${rest.length === 1 ? "shows" : "show"} another text)`
      );
   }
   return old.whole
      ? `write \`${line}\` in its place`
      : `${old.drop}, and write \`${line}\` on its own line above the ${one ? "given" : "`given:`"}`;
}

/** Up to ten givens by name: A1, A2 and 3 more. */
function named(givens: readonly CoveredGiven[]): string {
   const names = givens.slice(0, 10).map(({ name }) => name);
   const more = givens.length - names.length;
   return names.join(", ") + (more > 0 ? ` and ${more} more` : "");
}

/** Read a note on a given as an old description spelling, or undefined. */
function oldSpelling(note: string): OldSpelling | undefined {
   const text = note.trim();
   if (DESCRIPTION_ROUTE.test(text)) {
      const glued = GLUED_VALUE.exec(text);
      const said = glued
         ? (glued[3] ?? glued[2].replace(/\\(.)/g, "$1"))
         : unquoted(ROUTED_TEXT.exec(text)?.[1] ?? "");
      return {
         said: said.trim() || undefined,
         asks: true,
         message: `\`${text.split(/\r?\n/, 1)[0] ?? ""}\` ${DEPRECATED}`,
         drop: "remove it",
         whole: true,
      };
   }
   // A given's `#` control tag: `description=` is the deprecated key.
   if (publisherRouteOf(text) !== "") return undefined;
   const message = `\`description=\` on a given's \`#\` tag ${DEPRECATED}`;
   // A line that reads the environment is never parsed (motly.ts), so the
   // key is found by its spelling, and its value is not read.
   if (hasEnvReference(text)) {
      return ENV_KEYED.test(text)
         ? {
              asks: true,
              message,
              drop: "remove `description=`",
              whole: false,
           }
         : undefined;
   }
   const [payload = ""] = payloadsOnRoute([text], "");
   const { tag, messages } = parseBounded([`# ${payload}`]);
   if (!tag || messages.length > 0 || !tag.has(RETIRED_GIVEN_TAG_KEY)) {
      return undefined;
   }
   const said = tagText(tag, RETIRED_GIVEN_TAG_KEY)?.trim() || undefined;
   const whole = [...tag.entries()].every(
      ([key]) => key === RETIRED_GIVEN_TAG_KEY,
   );
   return {
      said,
      asks: said !== undefined,
      message,
      drop: whole ? "remove the line" : "remove `description=` from the tag",
      whole,
   };
}
