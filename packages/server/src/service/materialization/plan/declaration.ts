// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one reader of materialization's annotations: every `#@` line
 * (`persist`, a persisted view's), `#(materialize)`,
 * `#(rollup)`, `#(extract)` and a model's `##` and `##!` lines are parsed
 * here and nowhere else in materialization or `service/extracts` (the
 * annotation ratchet, `layer_rules.spec.ts`), and a declaration's place is
 * decided by one rule, {@link placementOf}. Whether a note is on a route,
 * and which key opens it, is `declaresRoute` (annotation_reader.ts), which
 * serve and text read too.
 *
 * Read by plan, and by `service/extracts` (the extract scan and the
 * `storage=` rewrite): a table plan carries what it resolved.
 *
 * The placement rule, for every route alike: a table builds in the
 * database tier, in the source's own warehouse; `name=` names it, written
 * beside the route's key (`#@ persist name="t"`). A key inside
 * `#@ persist { … }` is never read here: it fails the load. A `storage=`
 * refuses that source alone, never placing it: one that names a destination
 * is rewritten into an extract at load (docs/extracts.md, "Rewritten
 * `storage=` declarations") and so never reaches here, and one that names
 * nothing (empty, only whitespace, or not text), or one a load did not
 * rewrite, places nothing. A rollup reads only an empty one
 * ({@link emptyStorageOf}): its named `storage=` is the rewrite's to drop or
 * refuse.
 *
 * Pure: reads only the annotations it is handed.
 */

import type { AnnotationFields } from "../domain/types";
import { Annotations, type DocumentLocation } from "@malloydata/malloy";
import {
   payloadOfNote,
   routeOfNote,
} from "../../core/annotations/annotation_reader";
import {
   hasEnvReference,
   parseRouteTag,
   routeHasKey,
   writesPath,
} from "../../core/annotations/motly";
import { Tag } from "@malloydata/malloy-tag";
import {
   noteAttribution,
   type NotedSourceDef,
} from "../../model/ir/declared_notes";

export type RouteTag = ReturnType<typeof parseRouteTag>["tag"];

type RouteParse = ReturnType<typeof parseRouteTag>;

/** Where a declaration asks its table to live: its own warehouse, under `name=` when given. */
type Placement = { tier: "database"; name?: string };

/** Why a declaration's placement is refused: it writes `storage=`. */
const EMPTY_STORAGE_REFUSAL = "empty_storage";

/**
 * What a source refused for {@link EMPTY_STORAGE_REFUSAL} is told, on every
 * route: the refusal and the package warning carry it.
 */
export const EMPTY_STORAGE_REASON =
   "its `storage=` places no table: a `storage=` naming a destination is " +
   "read as an extract when the package loads, and one naming nothing " +
   "names none. Remove the key to build it in its own warehouse, or " +
   "declare `#(extract)` to copy it into a lake";

/** {@link placementOf}'s answer: a place, or the refusal of that source. */
type PlacementRead =
   | { placement: Placement }
   | { refused: typeof EMPTY_STORAGE_REFUSAL };

/**
 * Parse `route` of compiled annotations (`"@"` for `#@`, `""` for `#` and
 * `##`), dropping a line that reads the environment as the parser's own
 * reader does. Throws as Malloy's parser does.
 */
export function readRoute(annotations: Annotations, route = ""): RouteParse {
   return parseRouteTag(annotations, route);
}

/** {@link readRoute}'s tag, or undefined when the route does not parse. */
export function readRouteIfAny(
   annotations: Annotations,
   route = "",
): RouteTag | undefined {
   try {
      return readRoute(annotations, route).tag;
   } catch {
      return undefined;
   }
}

/** {@link readRoute} over a list of compiled notes. */
export function readNotes(
   notes: readonly unknown[],
   route: string,
): RouteParse {
   return readRoute(
      new Annotations({ notes } as ConstructorParameters<
         typeof Annotations
      >[0]),
      route,
   );
}

/** {@link readNotes}'s tag, or undefined when the notes do not parse. */
export function readNotesIfAny(
   notes: readonly unknown[],
   route: string,
): RouteTag | undefined {
   try {
      return readNotes(notes, route).tag;
   } catch {
      return undefined;
   }
}

/**
 * Where the `#@` line that writes `persist` sits among `notes`: the last one
 * that does, so a finding about it points at its line. Undefined when no note
 * carries a location.
 */
export function persistNoteAt(
   notes: readonly { text: string; at?: DocumentLocation }[],
): DocumentLocation | undefined {
   for (const note of [...notes].reverse()) {
      if (routeOfNote(note.text) !== "@") continue;
      if (readNotesIfAny([note], "@")?.has("persist")) return note.at;
   }
   return undefined;
}

/**
 * Whether `route` declares `path`, decided as Malloy decides it: over every
 * line, a line that reads the environment included.
 */
export function declares(
   annotations: Annotations,
   route: string,
   ...path: string[]
): boolean {
   return routeHasKey(annotations, route, ...path);
}

/**
 * Whether a source's own notes (its statement's, not the ones it inherits)
 * declare `#@ persist`: a `#@` line that writes another key does not.
 */
export function notesDeclarePersist(
   notes: readonly { text: string; at?: unknown }[],
): boolean {
   const own = notes.filter((note) => routeOfNote(note.text) === "@");
   if (own.length === 0) return false;
   return declares(
      new Annotations({ notes: own } as ConstructorParameters<
         typeof Annotations
      >[0]),
      "@",
      "persist",
   );
}

/**
 * The `#@` keys that change which table a source is stored as, written in a
 * source's own notes with or without the word `persist`: its name, its
 * placement, and its refresh. `queryMetadata` never counts.
 */
const TABLE_KEYS = [
   "name",
   "storage",
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
] as const;

/**
 * Which leg owns a source's table: the ordered rules of the one ownership
 * rule, the first that matches deciding. `#@ persist` on a source is a
 * synonym of `#(materialize)` ({@link materializeNotes}), so a source either
 * stores a table through the `#(materialize)` leg or stores none.
 *
 *  1. `ambiguous`: its chain declares `persist`, and its notes cannot be
 *     attributed to its own statement or to the one it inherits from:
 *     refused alone, answered live;
 *  2. `both`: its own `#(materialize)` and an own `#@` note writing
 *     `persist`, an invalid declaration (declare one or the other);
 *  3. `materialize`: its own `#(materialize)`; or its chain declares
 *     `persist` (Malloy's own parse of the whole route, so `#@ -persist` is
 *     honoured and a line reading the environment counts) and an own `#@`
 *     note writes `persist` or a key that changes the table (name,
 *     placement, refresh);
 *  4. `none`: anything else. An extension that only inherits a `#@ persist`
 *     or a `#(materialize)` has no table of its own: it is a chain over its
 *     base's table. A source whose own notes write only `queryMetadata`
 *     claims no table.
 *
 * Every planner reads it, rather than a copy of the rule.
 */
type TableOwner = "materialize" | "none" | "both" | "ambiguous";

/** Whether `def`'s whole `#@` route declares `persist`; an unreadable one does. */
function chainDeclaresPersist(def: { annotations?: unknown }): boolean {
   try {
      return declares(
         new Annotations(
            (def.annotations ?? {}) as ConstructorParameters<
               typeof Annotations
            >[0],
         ),
         "@",
         "persist",
      );
   } catch {
      return true;
   }
}

/**
 * Whether `own` (a source's own notes) store a table through `#@ persist`:
 * an own `#@` note writes `persist`, or a key that changes the table while
 * the source's chain declares `persist`.
 */
function persistStoresTable(
   def: { annotations?: unknown },
   own: readonly { text: string }[],
): boolean {
   const ownRoute = own.filter((note) => routeOfNote(note.text) === "@");
   if (ownRoute.length === 0 || !chainDeclaresPersist(def)) return false;
   const ownAnnotations = new Annotations({
      notes: ownRoute,
   } as ConstructorParameters<typeof Annotations>[0]);
   return (
      notesDeclarePersist(own) ||
      TABLE_KEYS.some((key) => declares(ownAnnotations, "@", key))
   );
}

/** {@link TableOwner} of `def`, read in the compile that holds `contents`. */
export function tableOwnerOf(
   def: NotedSourceDef & { type?: unknown },
   contents: Readonly<Record<string, unknown>>,
): TableOwner {
   const attribution = noteAttribution(def, contents);
   if (attribution.kind === "unattributable") {
      return chainDeclaresPersist(def) ? "ambiguous" : "none";
   }
   const own = attribution.own;
   if (own.some((note) => routeOfNote(note.text) === "materialize")) {
      return notesDeclarePersist(own) ? "both" : "materialize";
   }
   return persistStoresTable(def, own) ? "materialize" : "none";
}

/**
 * A source's own notes (`own`, its statement's) as the `#(materialize)`
 * route reads them. Its own `#(materialize)` notes when it writes any;
 * otherwise, when its `#@ persist` stores a table ({@link tableOwnerOf}),
 * the one `#(materialize)` line its own `#@` notes mean together: their
 * route read whole, as the compiler reads it (a later line's `-key` clears
 * an earlier line's key), without the `persist` directive, at the first
 * line's position, so a finding names the declaration as written. Bare or
 * keyed, `#@ persist` on a source is a synonym of `#(materialize)`: one
 * reader, one set of rules, codes and messages. Notes that read the
 * environment or do not parse are handed over as written, behind the
 * `#(materialize)` sigil, so the reader refuses them as it refuses that
 * line on `#(materialize)`.
 */
export function materializeNotes<N extends { text: string }>(
   def: { annotations?: unknown },
   own: readonly N[],
): N[] {
   const declared = own.filter(
      (note) => routeOfNote(note.text) === "materialize",
   );
   if (declared.length > 0 || !persistStoresTable(def, own)) return declared;
   const persist = own.filter((note) => routeOfNote(note.text) === "@");
   return [{ ...persist[0], text: persistNotesAsMaterialize(def, persist) }];
}

/**
 * The keys a `#@ persist` source inherits along its `#@` chain: how its table
 * refreshes and when it goes stale. Its `name=` and `query_metadata` are its
 * own.
 */
const INHERITED_KEYS = [
   "refresh",
   "watermark",
   "merge_key",
   "lookback",
   "freshness",
] as const;

/**
 * The `#(materialize)` line `notes`, a source's own `#@` notes, mean
 * together, with the keys of {@link INHERITED_KEYS} read off the source's
 * whole `#@` chain (`def`'s), where a later `-key` clears an inherited one.
 */
function persistNotesAsMaterialize(
   def: { annotations?: unknown },
   notes: readonly { text: string }[],
): string {
   // Line or block notes alike: each one's payload, as Malloy routes it.
   const asWritten = `#(materialize) ${notes
      .map((note) => payloadOfNote(note.text).split("\n").join(" ").trim())
      .join(" ")}`;
   if (notes.some((note) => hasEnvReference(note.text))) return asWritten;
   try {
      const parsed = readNotes(notes, "@");
      if (parsed.log.some((m) => m.severity === "error")) return asWritten;
      const chainAnnotations = new Annotations(
         (def.annotations ?? {}) as ConstructorParameters<
            typeof Annotations
         >[0],
      );
      // A line the source inherits that reads the environment drops the
      // whole `#@` route its inherited keys are read from: handed over with
      // it, so the reader refuses the line as it refuses one that reads the
      // environment itself, rather than building without those keys.
      const inheritedEnv = chainAnnotations
         .texts("@")
         .filter((text) => hasEnvReference(text));
      if (inheritedEnv.length > 0) {
         return [
            asWritten,
            ...inheritedEnv.map((text) =>
               payloadOfNote(text).split("\n").join(" ").trim(),
            ),
         ].join(" ");
      }
      const chain = readRouteIfAny(chainAnnotations, "@");
      const inherited = new Set<string>(INHERITED_KEYS);
      const properties = Object.fromEntries([
         ...writtenEntries(parsed.tag).filter(
            ([key]) => key !== "persist" && !inherited.has(key),
         ),
         ...writtenEntries(chain ?? parsed.tag).filter(([key]) =>
            inherited.has(key),
         ),
      ]);
      return `#(materialize)${new Tag({ properties }).toString().slice("#".length)}`;
   } catch {
      return asWritten;
   }
}

/**
 * The top-level entries of `tag` as the compiler applies its route (the one
 * `-key` deletion policy, `writesPath`): a deleted key is left out, and a
 * group a `-key` deleted that a later line writes into keeps only the keys
 * written after the deletion.
 */
function writtenEntries(tag: Tag): [string, Tag][] {
   const written = (path: string[], node: Tag): Tag | undefined => {
      if (!writesPath(tag, ...path)) return undefined;
      const properties = Object.fromEntries(
         Object.entries(node.properties ?? {}).flatMap(([key, child]) => {
            const kept = written([...path, key], child);
            return kept ? [[key, kept]] : [];
         }),
      );
      return new Tag({
         ...(tag.has(...path) && node.eq !== undefined ? { eq: node.eq } : {}),
         ...(Object.keys(properties).length > 0 ? { properties } : {}),
      } as ConstructorParameters<typeof Tag>[0]);
   };
   return Object.entries(tag.properties ?? {}).flatMap(([key, node]) => {
      const kept = written([key], node);
      return kept ? [[key, kept] as [string, Tag]] : [];
   });
}

/**
 * Where a declaration read as `tag` asks its table to live (the rule in this
 * module's header). A key inside `#@ persist { … }` is never read here: it
 * fails the load (annotation_reader.ts `persistKeysRetiredFindings`).
 */
export function placementOf(tag: RouteTag): PlacementRead {
   const name = tag.text("name");
   const placement: Placement = {
      tier: "database",
      ...(name !== undefined ? { name } : {}),
   };
   if (!tag.has("storage")) return { placement };
   return { refused: EMPTY_STORAGE_REFUSAL };
}

/**
 * The destination a declaration read as `tag` names with `storage=`, trimmed,
 * or undefined when it writes none or one that names nothing (empty, only
 * whitespace, or not text: a list or a block).
 */
export function storageOf(tag: RouteTag): string | undefined {
   return tag.text("storage")?.trim() || undefined;
}

/** Whether `tag` writes a `storage=` that names nothing ({@link storageOf}). */
export function emptyStorageOf(tag: RouteTag): boolean {
   return tag.has("storage") && storageOf(tag) === undefined;
}

/** The {@link AnnotationFields} keys the control plane reads, each always a string. */
const STRING_FIELDS: ReadonlySet<string> = new Set(["name", "refresh"]);

/**
 * Every `key=value` of a source's `#@` route whose value is a string or a
 * list of strings, with `name=` as {@link placementOf} reads it; {} when
 * the route does not parse. The control plane reads `name` as the table's name; the rest
 * flows through unread.
 */
export function persistAnnotationFields(
   annotations: Annotations,
): AnnotationFields {
   const out: AnnotationFields = {};
   let tag: RouteTag;
   try {
      tag = readRoute(annotations, "@").tag;
   } catch {
      return out;
   }
   for (const [key, value] of tag.entries()) {
      const list = tag.array(key);
      if (list !== undefined) {
         if (STRING_FIELDS.has(key)) continue;
         const texts = list.map((item) => item.text());
         if (texts.every((t): t is string => typeof t === "string")) {
            out[key] = texts;
         }
         continue;
      }
      const text = value.text();
      if (text !== undefined) out[key] = text;
   }
   delete out.storage;
   const read = placementOf(tag);
   if ("placement" in read && read.placement.name !== undefined) {
      out.name = read.placement.name;
   }
   return out;
}
