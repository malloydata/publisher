// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the rollup planner reads off a rollup's base source: the container its
 * database `name=` lends its rollups, under either spelling (`#(rollup)` and
 * its synonym `#@ preaggregate`).
 *
 * Pure: takes compiled IR, returns facts, touches no I/O.
 */

import { Annotations } from "@malloydata/malloy";
import { placementOf, readRouteIfAny } from "./declaration";
import { nameContainer } from "./rollup_container";

/**
 * The container a rollup inherits from its base's database `name=`: its
 * `#@ persist name=`, else (with `materialize`, the switch that reads it) its
 * `#(materialize) name=`, everything before the last dot; undefined when there
 * is none to inherit. A rollup of a table belongs beside it, `#(rollup)`
 * and `#@ preaggregate` alike.
 *
 * Read from annotations because the rollup leg runs before a build plan
 * exists. Unreadable annotations are treated as absent.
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
