// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A call of a view or named query target (`run: q`, `run: s -> v`, either
 * refined) is answered from its copy through its re-root's projection stage
 * (extract_scan.ts, `rerootMarker`), which reads the copy's columns with
 * `select:`. Malloy derives each output's result metadata from that stage:
 * no output is a measure (live marks an aggregate `#(malloy) calculation`),
 * and each drill expression names the copy's column, not the target's own
 * (live's names its view: `path = [by_region]`). A client's drill builds its
 * rows from that metadata, so it would resolve against the wrong fields.
 *
 * Before the result is wrapped, each output of a call's final stage takes
 * the result metadata live gives it, the rows untouched: a view call's, as
 * the caller's own call compiles over the served model (where its source
 * and view are live), refinement and all; a named query's, as read when its
 * re-root was written (a refinement changes no output's metadata there). When that cannot be done (the metadata
 * was not read, or the call outputs something the target does not), the
 * result is marked not drillable, so a client offers no rows rather than
 * wrong ones. The re-root's marker filter is never shown as a drill filter.
 *
 * A refinement that aggregates the copy (`q + { aggregate: c is count() }`)
 * does not compile on the projection stage, and is refused
 * (`EXTRACT_REFINEMENT_REFUSED`), so live's metadata is never put on rows
 * live would not give.
 */

import type { Result } from "@malloydata/malloy";
import { markedTarget, type ExtractQueryTarget } from "./extract_query_checks";

/** A result struct, as much of Malloy's internal definition as this reads. */
interface ResultStruct {
   fields?: { name: string; resultMetadata?: unknown }[];
   resultMetadata?: { filterList?: unknown[]; drillable?: boolean };
}

/**
 * `result`'s outputs given live's result metadata when its final stage is a
 * call of one of `targets`; nothing for any other result. `viewCall` is a
 * view call's own live metadata, by output name.
 */
export function restoreTargetOutputMetadata(
   result: Result,
   targets: readonly ExtractQueryTarget[],
   viewCall?: ReadonlyMap<string, unknown>,
): void {
   const structs = (result as { _queryResult?: { structs?: ResultStruct[] } })
      ._queryResult?.structs;
   const root = structs?.[structs.length - 1];
   const meta = root?.resultMetadata;
   const filters = meta?.filterList ?? [];
   const marked = [
      ...new Set(
         filters.map(markedTarget).filter((t): t is string => t !== undefined),
      ),
   ];
   if (!root || !meta || marked.length === 0) return;
   meta.filterList = filters.filter((f) => markedTarget(f) === undefined);
   const target =
      marked.length === 1
         ? targets.find((t) => t.declaredBy.target.toLowerCase() === marked[0])
         : undefined;
   const live =
      target?.kind === "view"
         ? viewCall
         : target?.kind === "query"
           ? target.liveOutputs
           : undefined;
   const fields = root.fields ?? [];
   if (!live || !fields.every((f) => live.get(f.name) !== undefined)) {
      meta.drillable = false;
      return;
   }
   for (const field of fields) {
      field.resultMetadata = structuredClone(live.get(field.name));
   }
}
