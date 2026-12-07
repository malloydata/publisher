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
      // A refused base lends no container.
      if (!declared || !("placement" in declared)) return undefined;
      return nameContainer(declared.placement.name);
   } catch {
      return undefined;
   }
}
