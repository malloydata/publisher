// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ preaggregate`, read as the synonym of `#(rollup)` it is: each line a
 * measure writes is turned into the `#(rollup)` line it means, which the
 * rollup leg's own reader then reads, so the two spellings share one key set,
 * one set of grain rules and one set of codes and messages.
 *
 * Two spellings `#(rollup)` does not take are normalized here:
 *
 *  - `grain="a, b"`, a comma-separated string, is `grain=["a", "b"]` (a list
 *    is read as written);
 *  - `#@ -preaggregate` clears every line above it on that measure.
 *
 * The keys may be written beside the directive or inside it
 * (`#@ preaggregate { grain="a" }`); the nested form wins, key by key.
 * `namespace=` is `name=`'s deprecated spelling on both routes, and passes
 * through. A line that reads the environment, does not parse, or writes a key
 * this cannot carry is handed to the reader as written, which refuses it.
 *
 * Pure: it reads notes and writes annotation text through the emitters.
 */

import { sigilLineOpens } from "../../annotation_reader";
import { annotationValue } from "../../malloy_text";
import { hasEnvReference } from "../../motly";
import type { AnnotationNote } from "../../annotations";
import { readNotes, type RouteTag } from "./declaration";

/** `preaggregate` as a word among a `#@` line's keys, read past its `#@`. */
const PREAGGREGATE_WORD = /^[^\n]*[\s{]preaggregate\b/;

/** The keys a line's value is carried for, as `#(rollup)` reads each. */
const PLACEMENT_KEYS = ["name", "namespace", "storage"] as const;

/** A key `#(rollup)`'s reader can be handed as written. */
const BARE_KEY = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** One `#@ preaggregate` line in effect on a measure. */
interface SynonymLine {
   /**
    * The note the rollup leg reads: the `#(rollup)` line this one means, at
    * the author's position, or the author's own note when it cannot be
    * carried (the reader refuses it).
    */
   note: AnnotationNote;
   /** The `#(rollup)` line it is read as; absent for a line read as written. */
   rollup?: string;
}

/**
 * The `#@ preaggregate` lines in effect among `notes` (a measure's own, in
 * source order), each with the `#(rollup)` line it is read as. A
 * `#@ -preaggregate` line clears the lines above it.
 */
export function preaggregateLines(
   notes: readonly AnnotationNote[],
): SynonymLine[] {
   let lines: SynonymLine[] = [];
   for (const note of notes) {
      if (!declaresPreaggregate(note)) continue;
      if (sigilLineOpens(note.text, "@", "- preaggregate")) {
         lines = [];
         continue;
      }
      const rollup = rollupTextOf(note);
      lines.push(
         rollup === undefined
            ? { note }
            : { note: { ...note, text: `${rollup}\n` }, rollup },
      );
   }
   return lines;
}

/**
 * Whether `note` is a `#@ preaggregate` line: one that opens with the
 * directive, or a `#@` line whose keys include it after another
 * (`#@ persist preaggregate grain="c"`), which is read too, so `#(rollup)`'s
 * reader names the key it does not take rather than the line going unread.
 */
function declaresPreaggregate(note: AnnotationNote): boolean {
   if (
      sigilLineOpens(note.text, "@", "preaggregate") ||
      sigilLineOpens(note.text, "@", "- preaggregate")
   ) {
      return true;
   }
   // Cheap, before the parse: the word after a space or a `{` on its first
   // line (or opening its second), past the `#@`.
   if (
      !sigilLineOpens(note.text, "@") ||
      !PREAGGREGATE_WORD.test(note.text.trimStart().slice("#@".length))
   ) {
      return false;
   }
   try {
      const parsed = readNotes([note], "@");
      return (
         !parsed.log.some((m) => m.severity === "error") &&
         parsed.tag.has("preaggregate")
      );
   } catch {
      return false;
   }
}

/**
 * The `#(rollup)` line a `#@ preaggregate` note means, or undefined when the
 * note cannot be carried: it reads the environment, does not parse, does not
 * write `preaggregate`, or writes a key that is not a bare name.
 */
function rollupTextOf(note: AnnotationNote): string | undefined {
   if (hasEnvReference(note.text)) return undefined;
   let tag: RouteTag;
   try {
      const parsed = readNotes([note], "@");
      if (parsed.log.some((m) => m.severity === "error")) return undefined;
      tag = parsed.tag;
   } catch {
      return undefined;
   }
   if (!tag.has("preaggregate")) return undefined;
   const inner = tag.tag("preaggregate");
   const keys = new Set<string>([
      ...[...tag.entries()].map(([k]) => k).filter((k) => k !== "preaggregate"),
      ...[...(inner?.entries() ?? [])].map(([k]) => k),
   ]);
   const at = (key: string, ...rest: string[]) =>
      inner?.has(key, ...rest) ? inner : tag;
   const parts: string[] = [];
   for (const key of keys) {
      if (!BARE_KEY.test(key)) return undefined;
      const from = at(key);
      if (key === "grain") {
         parts.push(`grain=[${grainOf(from).map(annotationValue).join(", ")}]`);
      } else if ((PLACEMENT_KEYS as readonly string[]).includes(key)) {
         parts.push(`${key}=${annotationValue(from.text(key) ?? "")}`);
      } else if (key === "freshness") {
         // Carried as written, a value on the key itself included
         // (`freshness=1h`), so `#(rollup)`'s reader judges it.
         const value = from.text("freshness");
         if (value !== undefined) {
            parts.push(`freshness=${annotationValue(value)}`);
         }
         for (const [sub, inner] of from.tag("freshness")?.entries() ?? []) {
            if (!BARE_KEY.test(sub) || [...inner.entries()].length > 0) {
               return undefined;
            }
            parts.push(
               `freshness.${sub}=${annotationValue(inner.text() ?? "")}`,
            );
         }
      } else {
         // A key `#(rollup)` does not read: carried bare, so its reader
         // names it.
         parts.push(key);
      }
   }
   return ["#(rollup)", ...parts].join(" ");
}

/**
 * A line's grain as a list of names: a list as written, or a string split on
 * commas (whitespace around each name dropped, empty entries left out). A
 * grain that is neither reads as no names, which the reader refuses.
 */
function grainOf(tag: RouteTag): string[] {
   const items = tag.array("grain");
   if (items) {
      return items
         .map((item) => item.text())
         .filter((t): t is string => t !== undefined);
   }
   return (tag.text("grain") ?? "")
      .split(",")
      .map((part) => part.trim())
      .filter((part) => part.length > 0);
}
