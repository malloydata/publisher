// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run may not build because an input is refused (docs/inputs.md, §5),
 * decided once, before the run claims a table. Each source is judged by what
 * its build compiles, so an input that only a stored table it reads was built
 * from does not stop it, unless this run was to build that table again: then
 * both fail, for the same input.
 *
 * Such a table is not written, so the run does not claim it, and a standalone
 * run keeps the entry of the one built last.
 */

import type { BuildRefusal, MaterializationPackage } from "../host";
import { plannedModelDefOf, sourceDefOf } from "../../model/ir/compiled_model";
import { edgesBySourceID } from "../domain/compiled_build_plan";
import type { ExtractBuildOrder } from "../domain/extract_generation";
import type {
   BuildInstruction,
   ManifestEntry,
   SourceFailure,
} from "../domain/types";
import { overStoredSource, rollupStoredBaseIDs } from "./rollup_key_checks";
import { plannedAddressOf, type RunPlan } from "./run_plan";

type Refusal = NonNullable<BuildRefusal>;

export interface InputRefusals {
   /** The refusal of a stored source, by its sourceID. */
   sources: ReadonlyMap<string, Refusal>;
   /** The refusal of an extract, by its target. */
   extracts: ReadonlyMap<string, Refusal>;
   /** Every table the run leaves unwritten for one, by content address. */
   addresses: ReadonlySet<string>;
}

/**
 * The run's {@link InputRefusals}. An address a source not refused shares is
 * built, so it is not among them. An extract over stored tables is judged by
 * its build, once they are there; here only by whether they will be.
 */
export async function inputRefusalsOf(
   pkg: Pick<MaterializationPackage, "buildRefusal" | "extractBuildRefusal">,
   compiled: RunPlan,
   instructions: readonly BuildInstruction[],
   extractOrders: readonly Pick<ExtractBuildOrder, "planned">[],
): Promise<InputRefusals> {
   const instructed = new Set(
      instructions.flatMap((i) => [i.sourceEntityId, i.sourceID]),
   );
   const planned = Object.entries(compiled.tables).flatMap(
      ([sourceID, { source, target }]) => {
         let address: string | undefined;
         try {
            address = plannedAddressOf(compiled, sourceID, source, target);
         } catch {
            // No address: the build loop fails the source with why.
         }
         return instructed.has(sourceID) ||
            (address !== undefined && instructed.has(address))
            ? [{ sourceID, source, address }]
            : [];
      },
   );
   const sources = new Map<string, Refusal>();
   await Promise.all(
      planned.map(async ({ sourceID, source }) => {
         const built = overStoredSource(compiled, sourceID) ?? source;
         const refusal = await pkg.buildRefusal?.(
            source.name,
            sourceDefOf(built),
            plannedModelDefOf(built),
         );
         if (refusal) sources.set(sourceID, refusal);
      }),
   );
   const edges = edgesBySourceID(compiled.builds);
   const refusedUpstream = (sourceID: string) =>
      [
         ...(edges.get(sourceID) ?? []),
         ...(rollupStoredBaseIDs(compiled, sourceID) ?? []),
      ]
         .filter((id) => id !== sourceID)
         .map((id) => sources.get(id))
         .find((refusal) => refusal !== undefined);
   for (let before = -1; before !== sources.size; ) {
      before = sources.size;
      for (const { sourceID } of planned) {
         const refusal = refusedUpstream(sourceID);
         if (refusal && !sources.has(sourceID)) sources.set(sourceID, refusal);
      }
   }
   const byAddress = new Map<string, Refusal>();
   for (const { sourceID, address } of planned) {
      const refusal = sources.get(sourceID);
      if (refusal && address !== undefined) byAddress.set(address, refusal);
   }
   for (const { sourceID, address } of planned) {
      if (!sources.has(sourceID)) byAddress.delete(address ?? "");
   }

   const extracts = new Map<string, Refusal>();
   const unbuilt = new Set<string>();
   for (const { planned: extract } of extractOrders) {
      const upstreams = extract.storedUpstreams ?? [];
      const refusal =
         upstreams.length === 0 || extract.refusal
            ? await pkg.extractBuildRefusal?.(extract)
            : refusedStoredUpstream(upstreams, byAddress);
      if (refusal) extracts.set(extract.target, refusal);
   }
   for (let before = -1; before !== unbuilt.size; ) {
      before = unbuilt.size;
      for (const { planned: extract } of extractOrders) {
         if (
            extracts.has(extract.target) ||
            extract.upstreams.some((u) => unbuilt.has(u))
         ) {
            unbuilt.add(extract.target);
         }
      }
   }
   return {
      sources,
      extracts,
      addresses: new Set([
         ...byAddress.keys(),
         ...extractOrders
            .filter((o) => unbuilt.has(o.planned.target))
            .map((o) => o.planned.sourceEntityId),
      ]),
   };
}

/** Why an extract over `upstreams` has no table to read: one it needs, or every rollup it may read. */
export function refusedStoredUpstream<R extends Error>(
   upstreams: NonNullable<ExtractBuildOrder["planned"]["storedUpstreams"]>,
   refused: ReadonlyMap<string, R>,
): R | undefined {
   const of = (u: (typeof upstreams)[number]) => refused.get(u.sourceEntityId);
   const needed = upstreams.filter((u) => u.origin !== "rollup").find(of);
   if (needed) return of(needed);
   const rollups = upstreams.filter((u) => u.origin === "rollup");
   return rollups.length > 0 && rollups.every(of) ? of(rollups[0]) : undefined;
}

/**
 * The entries of `prior` that a standalone run keeps for the tables whose
 * build an input stopped only once it had begun: nothing replaced them.
 */
export function keptWhereRefused(
   prior: Readonly<Record<string, ManifestEntry>>,
   failures: Readonly<Record<string, SourceFailure>>,
): Record<string, ManifestEntry> {
   return Object.fromEntries(
      Object.entries(prior).filter(
         ([address]) => failures[address]?.code === "source_refused",
      ),
   );
}
