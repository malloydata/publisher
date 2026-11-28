// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the rollup planners read off a rollup's base source: whether it joins
 * anything with a fan-out join, and the container its database `name=` lends
 * its rollups. Shared by both rollup readers (`#(rollup)` and
 * `#@ preaggregate`).
 *
 * Pure: takes compiled IR, returns facts, touches no I/O.
 */

import { Annotations, isJoined } from "@malloydata/malloy";
import { placementOf, readRouteIfAny } from "./declaration";
import { nameContainer } from "./rollup_container";

/** The shape of a compiled field this module reads. */
interface JoinLike {
   join?: string;
}

/**
 * A join that can multiply rows: `join_many`, `join_cross`, and a repeated record,
 * which the IR also spells `join: "many"`. A `join_one` is excluded because it
 * cannot duplicate a row, which is the whole basis of the restriction.
 *
 * Malloy does not *enforce* the declared cardinality — a `join_one` on a
 * non-unique key really does fan out at the warehouse — so this trusts the model
 * exactly as far as Malloy's own symmetric-aggregate machinery already does.
 */
export function isFanoutJoin(f: JoinLike): boolean {
   return isJoined(f as never) && f.join !== "one";
}

/**
 * Whether a source joins anything with a fan-out join, the case in which its
 * `#@ preaggregate` rollups are refused alone (`base_source_has_fanout_join`):
 * the planners skip them, so nothing is built and the measures answer live.
 */
export function hasFanoutJoin(source: { fields?: unknown[] }): boolean {
   return (source.fields ?? []).some((f) => isFanoutJoin(f as JoinLike));
}

/**
 * The container a rollup inherits from its base's database `name=`: its
 * `#@ persist name=`, else (with `materialize`, the switch that reads it) its
 * `#(materialize) name=`, everything before the last dot; undefined when there
 * is none to inherit. A rollup of a table belongs beside it, `#(rollup)`
 * and `#@ preaggregate` alike.
 *
 * Read from annotations because synthesis runs before a build plan exists.
 * Unreadable annotations are treated as absent, as in
 * `readPreaggregateAnnotation`.
 *
 * **A `storage=` base lends nothing — not its destination, and not a container.**
 *
 * Not the DESTINATION: a rollup's placement is its own line's and part of its
 * identity (the rollup's name digests it), so adding or removing `storage=` on
 * a base never moves its rollups' tables. A rollup over a stored base builds
 * from the author's rows, not the base's table, wherever its own line puts it.
 *
 * Not the CONTAINER, because the base's `name=` is a name in the destination's
 * catalog and means nothing in the source warehouse where the rollup is built.
 */
export function basePersistNamespace(
   source: { annotations?: unknown },
   options: { materialize?: boolean } = {},
): string | undefined {
   if (!source.annotations) return undefined;
   try {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const annotations = new Annotations(source.annotations as any);
      const persist = readRouteIfAny(annotations, "@");
      const declared = persist?.has("persist")
         ? placementOf(persist, "persist")
         : options.materialize
           ? (() => {
                const tag = readRouteIfAny(annotations, "materialize");
                return tag ? placementOf(tag) : undefined;
             })()
           : undefined;
      // A base built in a destination, or refused, lends no container.
      if (
         !declared ||
         !("placement" in declared) ||
         declared.placement.tier !== "database"
      ) {
         return undefined;
      }
      return nameContainer(declared.placement.name);
   } catch {
      return undefined;
   }
}
