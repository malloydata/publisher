// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one reader of materialization's annotations: every `#@` line
 * (`persist`, a v1 `preaggregate`, a persisted view's), `#(materialize)`,
 * `#(rollup)`, `#(extract)` and a model's `##` and `##!` lines are parsed
 * here and nowhere else in materialization or `service/extracts` (the
 * annotation ratchet, `layer_rules.spec.ts`), and a declaration's place is
 * decided by one rule, {@link placementOf}. Whether a note is on a route,
 * and which key opens it, is `declaresRoute` (annotation_reader.ts), which
 * serve and text read too.
 *
 * Read by plan, and by `service/extracts` (the extract scan and the
 * `storage=` rewrite, rule R12): a table plan carries what it resolved.
 *
 * The placement rule, for every route alike: a table builds in the
 * database tier, in the source's own warehouse; `name=` names it, written
 * beside the route's key (`#@ persist name="t"`) or inside it
 * (`#@ persist { name="t" }`), the form inside winning. A `storage=`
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
import { Annotations } from "@malloydata/malloy";
import { isQueryShaped } from "../domain/query_shaped";
import { routeOfNote } from "../../annotation_reader";
import { parseRouteTag, routeHasKey } from "../../motly";
import {
   noteAttribution,
   type NotedSourceDef,
} from "../../governance/ir/declared_notes";

/** A route's parsed tag. */
export type RouteTag = ReturnType<typeof parseRouteTag>["tag"];

/** A route's parse: its tag and the parser's log. */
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
 * declare `#@ persist`: a `#@` line that writes another key (a v1
 * `preaggregate`) does not.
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
 * rule, the first that matches deciding.
 *
 *  1. `ambiguous`: its chain declares `persist`, and its notes cannot be
 *     attributed to its own statement or to the one it inherits from:
 *     refused alone, answered live;
 *  2. `materialize`: its own `#(materialize)`, and no own `#@` note writing
 *     `persist` (whatever other own `#@` keys it carries);
 *  3. `both`: its own `#(materialize)` and an own `#@` note writing
 *     `persist`, an invalid declaration (declare one or the other);
 *  4. `persist` or `not_materializable`: its chain declares `persist`
 *     (Malloy's own parse of the whole route, so `#@ -persist` is honoured
 *     and a line reading the environment counts), and an own `#@` note
 *     writes `persist` or a key that changes the table (name, placement,
 *     refresh): the persist leg's on a query-shaped source, an invalid
 *     annotation on a table-shaped one;
 *  5. `none`: anything else. An extension that only inherits a `#@ persist`
 *     or a `#(materialize)` has no table of its own: it is a chain over its
 *     base's table. A source whose own notes write only `queryMetadata`
 *     claims no table.
 *
 * Every planner reads it, rather than a copy of the rule.
 */
type TableOwner =
   | "persist"
   | "materialize"
   | "none"
   | "not_materializable"
   | "both"
   | "ambiguous";

/** {@link TableOwner} of `def`, read in the compile that holds `contents`. */
export function tableOwnerOf(
   def: NotedSourceDef & { type?: unknown },
   contents: Readonly<Record<string, unknown>>,
): TableOwner {
   let chainPersists = false;
   try {
      chainPersists = declares(
         new Annotations(
            (def.annotations ?? {}) as ConstructorParameters<
               typeof Annotations
            >[0],
         ),
         "@",
         "persist",
      );
   } catch {
      chainPersists = true;
   }
   const attribution = noteAttribution(def, contents);
   if (chainPersists && attribution.kind === "unattributable") {
      return "ambiguous";
   }
   const own = attribution.kind === "unattributable" ? [] : attribution.own;
   const ownPersist = notesDeclarePersist(own);
   if (own.some((note) => routeOfNote(note.text) === "materialize")) {
      return ownPersist ? "both" : "materialize";
   }
   if (!chainPersists) return "none";
   const ownRoute = own.filter((note) => routeOfNote(note.text) === "@");
   const ownTableKey =
      ownRoute.length > 0 &&
      TABLE_KEYS.some((key) =>
         declares(
            new Annotations({ notes: ownRoute } as ConstructorParameters<
               typeof Annotations
            >[0]),
            "@",
            key,
         ),
      );
   if (!ownPersist && !ownTableKey) return "none";
   return isQueryShaped(def) ? "persist" : "not_materializable";
}

/**
 * Where a declaration read as `tag` asks its table to live (the rule in this
 * module's header). `key` is the route's own key when the route is shared
 * (`persist` or `preaggregate` on `#@`), whose `storage=` and `name=` may be
 * written inside it; a route of its own (`#(materialize)`,
 * `#(rollup)`) has none.
 */
export function placementOf(tag: RouteTag, key?: string): PlacementRead {
   const nested = key !== undefined && tag.has(key, "storage");
   const name = placedNameOf(tag, key);
   const placement: Placement = {
      tier: "database",
      ...(name !== undefined ? { name } : {}),
   };
   if (!nested && !tag.has("storage")) return { placement };
   return { refused: EMPTY_STORAGE_REFUSAL };
}

/** The `name=` a declaration read as `tag` writes, inside `key` or beside it, the form inside winning. */
export function placedNameOf(tag: RouteTag, key?: string): string | undefined {
   return (
      (key === undefined ? undefined : tag.text(key, "name")) ??
      tag.text("name")
   );
}

/**
 * The destination a declaration read as `tag` names with `storage=`, trimmed,
 * or undefined when it writes none or one that names nothing (empty, only
 * whitespace, or not text: a list or a block). The nested form wins whenever
 * it is written, even when it is unusable.
 */
export function storageOf(tag: RouteTag, key?: string): string | undefined {
   const nested = key !== undefined && tag.has(key, "storage");
   const storage = nested ? tag.text(key, "storage") : tag.text("storage");
   return storage?.trim() || undefined;
}

/** Whether `tag` writes a `storage=` that names nothing ({@link storageOf}). */
export function emptyStorageOf(tag: RouteTag, key?: string): boolean {
   const nested = key !== undefined && tag.has(key, "storage");
   if (!nested && !tag.has("storage")) return false;
   return storageOf(tag, key) === undefined;
}

/** The {@link AnnotationFields} keys the control plane reads, each always a string. */
const STRING_FIELDS: ReadonlySet<string> = new Set(["name", "refresh"]);

/**
 * Every `key=value` of a source's `#@` route whose value is a string or a
 * list of strings, with `name=` as {@link placementOf} reads it for
 * `#@ persist` (written inside the key or beside it); {} when the route does
 * not parse. The control plane reads `name` as the table's name; the rest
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
   const read = placementOf(tag, "persist");
   if ("placement" in read && read.placement.name !== undefined) {
      out.name = read.placement.name;
   }
   return out;
}
