// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deprecated description spellings on a given. `#(doc)` is the one
 * description of what it sits on, a given's helper text included, so the two
 * spellings a given's helper text used to take warn as
 * `description-deprecated`, each with the exact `#(doc)` line to write. A new
 * publish with them is refused (`newPublishRefusals`); a published version
 * still has them, so a given with no `#(doc)` takes its helper text from
 * them ({@link givenHelperText}):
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
   NEW_PUBLISH_REFUSED,
   payloadsOnRoute,
   publisherRouteOf,
   type AnnotationFinding,
} from "./annotation_reader";
import { notePositionKey, type AnnotationNote } from "./annotations";
import { docOf } from "./doc_note";
import { hasEnvReference, parseBounded, tagText } from "./motly";

/** Every deprecated description spelling warns with this code. */
export const DESCRIPTION_DEPRECATED_CODE = "description-deprecated";

/** What every deprecated description spelling's warning says. */
const DEPRECATED =
   "is deprecated: a given's helper text is its `#(doc)`, the one description; " +
   NEW_PUBLISH_REFUSED;

/** The key a given's `#` control tag reads only in a version published before. */
export const RETIRED_GIVEN_TAG_KEY = "description";

/** `#(description`, spaced or glued, at either level: the deprecated route spelling. */
const DESCRIPTION_ROUTE = /^#{1,2}\|?\s*\(\s*description\b/i;

/** `#(description="…")`, `#(description: '…')` or `#(description=Region)`: the value. */
const GLUED_VALUE =
   /^#{1,2}\|?\s*\(\s*description\s*[=:]\s*(?:(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1|([^\s()"']+)\s*\))/i;

/** `#(description "…")` or `#(description Region)`: the text inside the brackets, which was never read. */
const BRACKETED_TEXT =
   /^#{1,2}\|?\s*\(\s*description\s+(?:(["'])((?:\\.|(?!\1)[^\\\r\n])*)\1\s*|([^\s()"'=:][^()"'=:\r\n]*))\)$/i;

/** `#(description) …`: the text after the route. */
const ROUTED_TEXT = /^#{1,2}\|?\s*\(\s*description\s*\)\s*([\s\S]*)$/i;

/** A `description=` key on a `#` tag line, found by its spelling. */
const ENV_KEYED = /(?:^|[\s{])description\s*=/;

/** Some givens by name: the first ten, and how many there are. */
interface GivenNames {
   names: readonly string[];
   count: number;
}

/**
 * The givens a note is on: those whose helper text is read from it, and the
 * rest. More than one when it is written before a `given:` that declares
 * several. Names are capped, so a note's advice stays small on any model.
 */
interface CoveredGivens {
   readers: GivenNames;
   rest: GivenNames;
   /** Every given in `rest` has a `#(doc)`. */
   restHaveDoc: boolean;
}

/** The most givens a message names. */
const MAX_NAMES = 10;

/** A note on a given and where it was written. */
interface GivenNote {
   text: string;
   at?: DocumentLocation;
   subject?: string;
   /** Absent, the note is its `subject`'s only description. */
   covers?: CoveredGivens;
}

/** An old spelling as written: what it says, and how to take it off. */
interface OldSpelling {
   /** Its text; undefined for one that says nothing or cannot be read here. */
   said?: string;
   /** The text a reader of it never saw: only the line to write shows it. */
   unread?: string;
   /** It says something, or should: `description=""` is only dropped. */
   asks: boolean;
   message: string;
   drop: string;
   /** The whole line is the description, so the `#(doc)` takes its place. */
   whole: boolean;
   /** Written as a key of a `#` tag. */
   tag: boolean;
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

/** What a note says of the given it is on: its `#(doc)` text, or an old spelling of one. */
interface GivenNoteReading {
   doc?: string;
   old?: OldSpelling;
   /**
    * Which of a given's notes its helper text is read from: the highest. A
    * `#(doc)`; else, as 0.29 read them, the last `# description=`, then the
    * first `#(description…)`; one whose text cannot be read, only when no
    * other says anything. Absent for a note that describes nothing.
    */
   rank?: number;
}

const DOC_RANK = 4;

/** Reads a note's text; see {@link givenNoteReader}. */
export type GivenNoteReader = (text: string) => GivenNoteReading;

/**
 * A reader that reads each distinct note once. Malloy puts a note written
 * before a `given:` on every given it declares, so one reader is shared by
 * all of a model's givens.
 */
export function givenNoteReader(): GivenNoteReader {
   const readings = new Map<string, GivenNoteReading>();
   return (text) => {
      let reading = readings.get(text);
      if (reading === undefined) {
         const doc = docOf([text]);
         const old = doc === undefined ? oldSpelling(text) : undefined;
         reading = {
            ...(doc !== undefined ? { doc, rank: DOC_RANK } : {}),
            ...(old ? { old } : {}),
            ...(old?.asks
               ? { rank: (old.said ? 2 : 0) + (old.tag ? 1 : 0) }
               : {}),
         };
         readings.set(text, reading);
      }
      return reading;
   };
}

/** A note and its reading. */
interface ReadNote<N> {
   note: N;
   reading: GivenNoteReading;
}

/** The one of a given's notes, in order, its helper text is read from. */
function helperNote<N>(
   notes: Iterable<ReadNote<N> | undefined>,
): ReadNote<N> | undefined {
   let best: ReadNote<N> | undefined;
   for (const next of notes) {
      const rank = next?.reading.rank;
      if (rank === undefined) continue;
      const top = best?.reading.rank ?? -1;
      // The later of two tags wins, and the earlier of anything else.
      if (rank > top || (rank === top && next?.reading.old?.tag)) best = next;
   }
   return best;
}

/** A given's helper text, from its notes in order, or undefined. */
export function givenHelperText(
   texts: readonly string[],
   read: GivenNoteReader,
): string | undefined {
   const notes = texts.map((text) => ({ note: text, reading: read(text) }));
   const docs = notes.flatMap(({ reading }) => reading.doc ?? []);
   return docs.length > 0
      ? docs.join("\n")
      : helperNote(notes)?.reading.old?.said;
}

/** A given and its notes, as the lists Malloy keeps, in order. */
export interface GivenNotes {
   name: string;
   lists: readonly (readonly AnnotationNote[])[];
}

/**
 * The givens each old spelling is on, by {@link notePositionKey}. A
 * list that several givens share is read once, not once for each.
 */
export function coveredGivens(
   givens: Iterable<GivenNotes>,
): Map<string, CoveredGivens> {
   const read = givenNoteReader();
   interface NoteList {
      notes: readonly AnnotationNote[];
      best: ReadNote<AnnotationNote> | undefined;
      /** Each given the list is on, and the note it reads. */
      on: { name: string; reads?: string; doc: boolean }[];
   }
   const lists = new Map<readonly AnnotationNote[], NoteList>();
   const readers = new Map<string, string[]>();
   for (const given of givens) {
      const own = given.lists.map((notes) => {
         let list = lists.get(notes);
         if (list === undefined) {
            const readings = notes.map((note) => ({
               note,
               reading: read(note.text),
            }));
            list = { notes, best: helperNote(readings), on: [] };
            lists.set(notes, list);
         }
         return list;
      });
      const best = helperNote(own.map((list) => list.best));
      const reads = best?.note.at && notePositionKey(best.note.at);
      if (reads) {
         const names = readers.get(reads);
         if (names) names.push(given.name);
         else readers.set(reads, [given.name]);
      }
      const doc = best?.reading.rank === DOC_RANK;
      for (const list of own) list.on.push({ name: given.name, reads, doc });
   }
   const covers = new Map<string, CoveredGivens>();
   for (const { notes, on } of lists.values()) {
      const restHaveDoc = on.every((given) => given.doc);
      for (const note of notes) {
         if (!note.at || !read(note.text).old) continue;
         const key = notePositionKey(note.at);
         const reading = readers.get(key) ?? [];
         const rest: string[] = [];
         for (const given of on) {
            if (rest.length === MAX_NAMES) break;
            if (given.reads !== key) rest.push(given.name);
         }
         covers.set(key, {
            readers: {
               names: reading.slice(0, MAX_NAMES),
               count: reading.length,
            },
            rest: { names: rest, count: on.length - reading.length },
            restHaveDoc,
         });
      }
   }
   return covers;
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
         note.covers ?? {
            readers: { names: [note.subject ?? ""], count: 1 },
            rest: { names: [], count: 0 },
            restHaveDoc: false,
         },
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
function rewriteOf(
   old: OldSpelling,
   { readers, rest, restHaveDoc }: CoveredGivens,
): string {
   const one = readers.count + rest.count === 1;
   if (!old.asks) return old.drop;
   if (readers.count === 0) {
      const whose = one ? "the given's" : "each given's";
      return restHaveDoc
         ? `${old.drop}: ${whose} \`#(doc)\` already describes it`
         : `${old.drop}: ${whose} helper text is read from another note`;
   }
   const line = docLine(old.said ?? old.unread);
   if (rest.count > 0) {
      return (
         `no one line keeps the text of every given this note is on, so write ` +
         `one \`#(doc)\` above each given that shows it, not above the ` +
         `\`given:\`: \`${line}\` above ${named(readers)} ` +
         `(${named(rest)} already ${rest.count === 1 ? "shows" : "show"} another text)`
      );
   }
   return old.whole
      ? `write \`${line}\` in its place`
      : `${old.drop}, and write \`${line}\` on its own line above the ${one ? "given" : "`given:`"}`;
}

/** The givens by name: A1, A2 and 3 more. */
function named({ names, count }: GivenNames): string {
   const more = count - names.length;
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
      const inBrackets = BRACKETED_TEXT.exec(text);
      const unread = inBrackets?.[3] ?? inBrackets?.[2].replace(/\\(.)/g, "$1");
      return {
         said: said.trim() || undefined,
         ...(unread ? { unread } : {}),
         asks: true,
         message: `\`${text.split(/\r?\n/, 1)[0] ?? ""}\` ${DEPRECATED}`,
         drop: "remove it",
         whole: true,
         tag: false,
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
              tag: true,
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
      tag: true,
   };
}
