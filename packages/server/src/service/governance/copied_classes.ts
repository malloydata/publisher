// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an extract's own query says of its outputs' classes, held in the
 * stage that reads its copy.
 *
 * The copy is a table: its columns carry no `#(classification)`, and nothing
 * of what they were read from. A note needs a line of its own, which a
 * re-root may not have; so what the notes there do not say is held in a
 * `where:` that compares one string with itself, as the re-root's own marker
 * is (extract_scan.ts, `rerootMarker`). The lineage reads it
 * (governance/classification.ts). No caller may write one
 * (`assertNoCallerRerootMarker`): it begins as the re-root's marker does.
 *
 * Pure.
 */

import { stringLiteral } from "../core/malloy_text";

/** What a re-root's marker, and the classes beside it, begin with. */
export const REROOT_MARKER_PREFIX = "publisher-extract-reroot";

const CLASSES_PREFIX = `${REROOT_MARKER_PREFIX}-classes `;

/** What an extract's query says of one output's classes. */
export interface CopiedClasses {
   /** The classes it declares. */
   declared?: string[];
   /** The classes of what its value is read from. */
   value?: string[];
   /** The classes of what its rows are filtered on. */
   filter?: string[];
   /** Its value is a plain copy of one field. */
   copy?: true;
   /** What it reads could not be told. */
   unknown?: true;
}

/** An output by name; {@link EVERY_OUTPUT} for each that is not named. */
export type CopiedClassesByOutput = ReadonlyMap<string, CopiedClasses>;

export const EVERY_OUTPUT = "*";

/** The `where:` that holds `classes` in a stage. */
export function classesMarker(classes: CopiedClassesByOutput): string {
   const text = stringLiteral(
      `${CLASSES_PREFIX}${JSON.stringify([...classes])}`,
   );
   return `where: ${text} = ${text}`;
}

/** The text of a filter that compares one string with itself, when it begins as a re-root's marker does. */
export function markerText(filter: unknown): string | undefined {
   const e = (filter as { e?: { node?: unknown; kids?: unknown } } | undefined)
      ?.e;
   if (e?.node !== "=") return undefined;
   const { left, right } = (e.kids ?? {}) as Record<
      string,
      { node?: unknown; literal?: unknown } | undefined
   >;
   if (left?.node !== "stringLiteral" || right?.node !== "stringLiteral") {
      return undefined;
   }
   const text = left.literal;
   return typeof text === "string" &&
      text === right.literal &&
      text.startsWith(REROOT_MARKER_PREFIX)
      ? text
      : undefined;
}

/** The marker texts of a stage's filters. */
function markersOf(filters: unknown): string[] {
   return Array.isArray(filters)
      ? filters.flatMap((f) => markerText(f) ?? [])
      : [];
}

/** Whether a stage with these filters reads an extract's copy for a call of its target. */
export function readsCopyForACall(filters: unknown): boolean {
   return markersOf(filters).some((t) => !t.startsWith(CLASSES_PREFIX));
}

/** What a stage's filters hold of its outputs' classes. Undefined when they hold nothing. */
export function copiedClassesOf(
   filters: unknown,
): CopiedClassesByOutput | undefined {
   const held = markersOf(filters).find((t) => t.startsWith(CLASSES_PREFIX));
   if (held === undefined) return undefined;
   try {
      return new Map(
         JSON.parse(held.slice(CLASSES_PREFIX.length)) as [
            string,
            CopiedClasses,
         ][],
      );
   } catch {
      return new Map([[EVERY_OUTPUT, { unknown: true }]]);
   }
}
