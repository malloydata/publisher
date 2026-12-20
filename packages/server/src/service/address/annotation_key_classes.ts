// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The class of every key a stored table's annotation takes: what its text
 * address reads of the annotation (docs/addressing-design.md §1.1).
 *
 * | Class         | Hashed | What it holds                                                   |
 * |---------------|--------|-----------------------------------------------------------------|
 * | `content`     | yes    | what the table's rows or columns are: folded canonical, parsed   |
 * | `placement`   | no     | where the table is written (`name=`), folded only as a table fold |
 * | `non-content` | no     | when and how it is rebuilt or served, and what is logged          |
 *
 * The body the text address hashes holds no annotation, so a content key is
 * hashed only through its canonical fold here ({@link materializeContent})
 * or, for a rollup, its parsed grain (D25). `annotation_key_classes.spec.ts`
 * fails when a route gains a key this table does not class, and when a
 * content key has no fold. A retired key fails the load, so it never
 * reaches an address and has no class.
 *
 * A leaf: it imports nothing.
 */

export type AnnotationKeyClass = "content" | "placement" | "non-content";

/** `#(materialize)`'s keys, on a source, a view or a named query. */
export const MATERIALIZE_KEY_CLASSES: Readonly<
   Record<string, AnnotationKeyClass>
> = Object.freeze({
   // The joins whose columns the table stores, and a pair table's layout.
   inline: "content",
   name: "placement",
   // Rewritten to an `#(extract)`, which its own address keys by `into=`.
   storage: "non-content",
   // The incremental rule: how a rebuild adds rows, never which rows.
   refresh: "non-content",
   watermark: "non-content",
   merge_key: "non-content",
   lookback: "non-content",
   freshness: "non-content",
   query_metadata: "non-content",
});

/** `#@ persist`'s keys: on a source, the `#(materialize)` line they mean. */
export const PERSIST_KEY_CLASSES: Readonly<Record<string, AnnotationKeyClass>> =
   Object.freeze({
      // The directive itself, which marks the declaration stored.
      persist: "non-content",
      name: "placement",
      storage: "non-content",
      refresh: "non-content",
      watermark: "non-content",
      merge_key: "non-content",
      lookback: "non-content",
      freshness: "non-content",
      query_metadata: "non-content",
   });

/** `#(rollup)`'s keys. */
export const ROLLUP_KEY_CLASSES: Readonly<Record<string, AnnotationKeyClass>> =
   Object.freeze({
      // Folded as the text's rollup grain, parsed and sorted (D25).
      grain: "content",
      name: "placement",
      // Read only to refuse an empty one: a rollup is built in its base's warehouse.
      storage: "non-content",
      freshness: "non-content",
   });

/** The `#(materialize)` keys the text address folds, each a field of {@link MaterializeContent}. */
export const MATERIALIZE_CONTENT_KEYS = ["inline"] as const;

/** A `#(materialize)` annotation's content keys, canonical. */
export interface MaterializeContent {
   /** `inline=`, parsed: each entry once, sorted. */
   readonly inline: readonly string[];
   /**
    * For a pair table that stores more than one inlined path, each block's
    * path in block order: `inline=`'s order sets which block a path's rows
    * are written under, so it is content there, and only there.
    */
   readonly lanes?: readonly string[];
}

/**
 * The canonical fold of a `#(materialize)` annotation's content keys, as the
 * plan parsed them; undefined when it sets none, so an annotation without
 * one hashes as it did before the key existed.
 */
export function materializeContent(parsed: {
   inline?: readonly string[];
   lanes?: readonly string[];
}): MaterializeContent | undefined {
   const inline = [...new Set(parsed.inline ?? [])].sort((a, b) =>
      a < b ? -1 : a > b ? 1 : 0,
   );
   if (inline.length === 0) return undefined;
   return parsed.lanes && parsed.lanes.length > 1
      ? { inline, lanes: [...parsed.lanes] }
      : { inline };
}
