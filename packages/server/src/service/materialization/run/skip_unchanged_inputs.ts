// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Skip-when-unchanged (freshness design v1, docs/freshness.md §3.3): a table
 * built only from the package's own stored tables is skipped when it comes
 * due (a scheduled fire, or past its window) and none of those tables has
 * new data since it was built; it is rebuilt when one next advances. Its
 * age keeps counting from the data it holds (freshness_stamp.ts: a carried
 * table keeps its `dataAsOf`, which its build anchored at its inputs').
 *
 * "Built only from stored tables" is read off the plan: the table has at
 * least one stored upstream (the plan's edges), and its definition reads no
 * warehouse table itself: every relation it reaches is a stored source's
 * (`directTableReads`), so it reads nothing live of its own. A definition
 * whose reads cannot be known (author SQL) is never skipped.
 *
 * Pure.
 */

import type { RunPlan } from "./run_plan";
import { directTableReads } from "../../governance/ir/source_reads";
import { edgesBySourceID } from "../domain/compiled_build_plan";
import type { BuildInstruction, ManifestEntry } from "../domain/types";

/**
 * Why a due table's refresh was skipped. `inputs_unchanged`: it is built
 * only from the package's stored tables, and none has new data since its
 * build. Reported as a table's `lastSkipReason`.
 */
export type SkipReason = "inputs_unchanged";

export const SKIP_INPUTS_UNCHANGED: SkipReason = "inputs_unchanged";

/**
 * The stored upstreams (sourceIDs) of the table planned for `sourceID`
 * when it is built only from them; undefined when it reads any warehouse
 * table itself (directly, not through a stored source, even one a stored
 * input reads too), or reads no stored table, or what it reads cannot be
 * known.
 */
export function storedInputsOnly(
   compiled: RunPlan,
   sourceID: string,
   edges: ReadonlyMap<string, readonly string[]> = edgesBySourceID(
      compiled.builds,
   ),
): string[] | undefined {
   const upstreams = [...new Set(edges.get(sourceID) ?? [])].filter(
      (u) => u !== sourceID,
   );
   if (upstreams.length === 0) return undefined;
   const source = compiled.tables[sourceID]?.source;
   if (!source) return undefined;
   const direct = directTableReads(source, (id) =>
      Object.hasOwn(compiled.tables, id),
   );
   return direct !== undefined && direct.length === 0 ? upstreams : undefined;
}

/**
 * Whether a prior entry records a build from each of `addresses`: its
 * `builtFrom` names every one, so which build of each it read is known.
 */
export function builtFromEach(
   prior: Pick<ManifestEntry, "builtFrom">,
   addresses: readonly string[],
): boolean {
   const read = new Set((prior.builtFrom ?? []).map((b) => b.sourceEntityId));
   return addresses.every((a) => read.has(a));
}

/**
 * Settle the tables held back as skip candidates, once the run knows what
 * it rebuilds: a candidate whose stored inputs are not all carried (one is
 * rebuilt, or neither carried nor built, so its data is not known to be
 * unchanged) is moved from `carried` (and `recheck`) to `instructions`.
 * Returns the moved addresses; the caller rebuilds their readers.
 */
export function unskipUnsettled(
   candidates: ReadonlyMap<string, readonly string[]>,
   carried: Record<string, ManifestEntry>,
   carriedInstructions: ReadonlyMap<string, BuildInstruction>,
   recheck: Record<string, BuildInstruction>,
   instructions: BuildInstruction[],
): string[] {
   const moved: string[] = [];
   for (const [address, inputs] of candidates) {
      if (carried[address] === undefined) continue;
      if (inputs.every((input) => carried[input] !== undefined)) continue;
      const instruction = carriedInstructions.get(address);
      if (instruction === undefined) continue;
      delete carried[address];
      delete recheck[address];
      instructions.push(instruction);
      moved.push(address);
   }
   return moved;
}
