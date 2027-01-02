// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { joinNotesOf, joinTargetIds } from "./hidden_joins";

/** Whether a top-level `run:` reads a source named in `published`. */
export function runReadsPublished(
   query: unknown,
   published: ReadonlySet<string>,
): boolean {
   const ref = (query as { structRef?: unknown }).structRef;
   const name =
      typeof ref === "string"
         ? ref
         : ((ref as { as?: string; name?: string } | undefined)?.as ??
           (ref as { name?: string } | undefined)?.name);
   return name !== undefined && published.has(name);
}

interface Note {
   text?: string;
   at?: { url?: string; range?: unknown };
}

/** Where a note was written; its text for one the compiler places nowhere. */
function placeOf({ text, at }: Note): string {
   return at?.url ? JSON.stringify([at.url, at.range]) : `text ${text}`;
}

/** What calls `found` for each annotation line within `value`, each object once. */
function notesWithin(
   found: (place: string) => void,
   skip: (record: Record<string, unknown>) => boolean,
): (value: unknown) => void {
   const seen = new Set<object>();
   return (value) => {
      const left = [value];
      while (left.length > 0) {
         const next = left.pop();
         if (!next || typeof next !== "object" || seen.has(next)) continue;
         seen.add(next);
         const record = next as Record<string, unknown>;
         if (skip(record)) continue;
         for (const [key, inner] of Object.entries(record)) {
            if (key === "notes" || key === "blockNotes") {
               for (const note of inner as Note[]) found(placeOf(note));
            } else {
               left.push(inner);
            }
         }
      }
   };
}

/** The places of the annotation lines on the fields of each record in `value` that `is` holds for. */
function notesInside(
   value: unknown,
   is: (record: Record<string, unknown>) => boolean,
): string[] {
   const places: string[] = [];
   const inside = notesWithin(
      (place) => places.push(place),
      () => false,
   );
   notesWithin(
      () => {},
      (record) => {
         if (!is(record)) return false;
         inside(record.fields);
         return true;
      },
   )(value);
   return places;
}

interface Compiled {
   contents?: Record<string, unknown>;
}

/** The keys of a compiled struct that hold a `name@file` identity of another
 *  source: what it extends, and what a join points at. */
const SOURCE_IDENTITY_KEYS = new Set(["extends", "sourceID", "referenceID"]);

/**
 * A copy of `def` without identities (`name@file`) of hidden sources. A
 * published source built on a hidden one (`source: pub is hidden extend
 * {...}`) records `extends: "hidden@file"`, and a join records the joined
 * source's identity even when the join is renamed.
 *
 * A join to a hidden source also carries that source's whole compiled
 * definition: its table path or SQL, its connection, and its fields. It is cut
 * down to what the published source's field paths need, the join's own name
 * and the names and types of the fields reached through it, and what is
 * written on the join itself. What the compiler copied from such a field onto
 * the output of a view or a query goes too. `def` may be a part of a model;
 * `whole` is then all of it, which a part can hold copies from.
 */
export function scrubHiddenIds<T extends object>(
   def: T,
   hidden: (id: string) => boolean,
   whole: Compiled = def as Compiled,
): T {
   const isCut = (record: Record<string, unknown>) =>
      typeof record.join === "string" && joinTargetIds(record).some(hidden);
   const isHidden = (record: Record<string, unknown>) =>
      isCut(record) ||
      (typeof record.sourceID === "string" && hidden(record.sourceID));
   // The compiler copies a field's lines onto each view and query that returns
   // it, also through sources that `def` no longer holds.
   const notes = new Set([
      ...notesInside(whole, isCut),
      ...notesInside(def, isHidden),
   ]);
   // What a query returns is no sign that the source it read is shown.
   notesWithin(
      (place) => notes.delete(place),
      (record) =>
         isHidden(record) ||
         record.type === "query_source" ||
         "pipeline" in record,
   )(def);
   const writtenOn = joinNotesOf(whole.contents);
   // A source joined from many places is one object: read, and copied, once.
   const copies = new Map<object, unknown>();
   const copyOf = (value: object): unknown => {
      if (Array.isArray(value)) return value.map(walk);
      const record = value as Record<string, unknown>;
      if (isCut(record)) {
         const own = writtenOn(record);
         return {
            ...joinOutline(record),
            ...(own.length > 0 && { annotations: { notes: own } }),
         };
      }
      const out: Record<string, unknown> = {};
      for (const [key, inner] of Object.entries(record)) {
         if (
            SOURCE_IDENTITY_KEYS.has(key) &&
            typeof inner === "string" &&
            hidden(inner)
         ) {
            continue;
         }
         out[key] =
            key === "notes" || key === "blockNotes"
               ? (inner as Note[]).filter((note) => !notes.has(placeOf(note)))
               : walk(inner);
      }
      return out;
   };
   const walk = (value: unknown): unknown => {
      if (!value || typeof value !== "object") return value;
      if (!copies.has(value)) copies.set(value, copyOf(value));
      return copies.get(value);
   };
   return walk(def) as T;
}

/** A field reached through a hidden join, as its name and type only, and a
 *  join nested inside one the same way. */
function joinOutline(field: Record<string, unknown>): Record<string, unknown> {
   const name = field.as ?? field.name;
   if (typeof field.join !== "string") {
      return { type: field.type, name };
   }
   const fields = Array.isArray(field.fields) ? field.fields : [];
   return {
      type: field.type,
      join: field.join,
      name,
      fields: fields.map((inner) =>
         inner && typeof inner === "object"
            ? joinOutline(inner as Record<string, unknown>)
            : inner,
      ),
   };
}
