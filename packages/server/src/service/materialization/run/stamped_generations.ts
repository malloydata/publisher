// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stamp half of standalone minting (docs/design/stored-generations.md,
 * W5): before a standalone run builds, the build stamp each of its tables
 * already carries, so the run numbers its build past one its run store no
 * longer records. One catalog probe per table built; reads only, never throws.
 */

import { isGeneration } from "../domain/generation";
import type { WrittenGeneration } from "../domain/serving_line";
import type { BuildInstruction } from "../domain/types";
import type { RunPlan } from "./run_plan";
import { readBuildStamp } from "./table_ownership";
import { stampAddress } from "./table_mark_sql";
import { databaseTableSite } from "./table_site";

/**
 * Raise, in place, the generation of each of a standalone run's
 * `instructions` past the build stamp on the table it is about to replace
 * (table_ownership.ts, `readBuildStamp`), where the stamp names the
 * instruction's own address (as a stamp abbreviates it, `stampAddress`) at
 * that generation or a later one: a build the run store no longer records.
 * The generation marks cover a record deleted on this release; the stamp
 * covers one deleted on a release without them, and a store restored from an
 * older backup. Called on the run's final instructions, once nothing more
 * moves from its carried tables to its build.
 *
 * On a resume, a table stamped with the very generation the run it resumes
 * swapped in (`resumed`) keeps it: the resume keeps that table, or builds one
 * past it (run_resume.ts, `keptByResume`, `generationPastResumed`).
 *
 * Best-effort: a dialect whose stamps Publisher cannot read, a table that is
 * not there or a probe that fails reads as nothing, and the generation minted
 * from the run store stands.
 */
export async function mintPastStamps(
   instructions: readonly BuildInstruction[],
   compiled: Pick<RunPlan, "addresses" | "tables" | "connections">,
   resumed: readonly WrittenGeneration[],
   /** The options a probe on a connection carries: the run's query metadata. */
   runOptions: (connectionName: string) => Record<string, unknown>,
): Promise<void> {
   const connectionOf = new Map<string, string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const address = compiled.addresses?.[sourceID];
      if (typeof address === "string") {
         connectionOf.set(address, table.source.connectionName);
      }
   }
   await Promise.all(
      instructions.map(async (instruction) => {
         const address = instruction.sourceEntityId;
         const minted = instruction.generation;
         const name = connectionOf.get(address);
         if (name === undefined || !isGeneration(minted)) return;
         const connection = compiled.connections.get(name);
         if (connection === undefined) return;
         const stamp = await readBuildStamp(
            databaseTableSite(connection, runOptions(name)),
            instruction.physicalTableName,
         );
         if (
            typeof stamp !== "object" ||
            stamp.address !== stampAddress(address) ||
            !isGeneration(stamp.generation) ||
            stamp.generation < minted
         ) {
            return;
         }
         const keeps =
            stamp.generation === minted &&
            resumed.some(
               (r) => r.address === address && r.generation === minted,
            );
         if (!keeps) instruction.generation = stamp.generation + 1;
      }),
   );
}
