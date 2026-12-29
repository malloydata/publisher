// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stamp half of standalone minting (docs/design/stored-generations.md,
 * W5): before a standalone run builds, the build stamp each of its tables
 * already carries, so the run numbers its build past one its run store no
 * longer records. One catalog probe per table built; reads only, never throws.
 */

import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { isGeneration } from "../domain/generation";
import type { WrittenGeneration } from "../domain/serving_line";
import type { BuildInstruction } from "../domain/types";
import type { RunPlan } from "./run_plan";
import { readBuildStamp } from "./table_ownership";
import { stampAddress } from "./table_mark_sql";
import {
   atTableSite,
   type TableSite,
   type TableSiteContext,
} from "./table_site";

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
 * from the run store stands. Where the build can then read a newer stamp, it
 * refuses to write (database_build_strategy.ts), and the next run counts on.
 */
export async function mintPastStamps(
   instructions: readonly BuildInstruction[],
   compiled: Pick<RunPlan, "addresses" | "tables">,
   resumed: readonly WrittenGeneration[],
   siteContext: TableSiteContext,
): Promise<void> {
   const connectionOf = new Map<string, string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const address = compiled.addresses?.[sourceID];
      if (typeof address === "string") {
         connectionOf.set(address, table.source.connectionName);
      }
   }
   const onConnection = new Map<string, BuildInstruction[]>();
   for (const instruction of instructions) {
      const name = connectionOf.get(instruction.sourceEntityId);
      if (name === undefined || !isGeneration(instruction.generation)) continue;
      onConnection.set(name, [...(onConnection.get(name) ?? []), instruction]);
   }
   await Promise.all(
      [...onConnection].map(([connectionName, built]) =>
         // Where the build reads the stamp it refuses an older generation
         // by: the view of a managed connection that a package with an
         // extract has refuses the probe (extract_binding.ts).
         atTableSite(
            { connectionName },
            siteContext,
            (site) =>
               Promise.all(built.map((i) => mintPastStamp(site, i, resumed))),
            { write: true },
         ).catch((error: unknown) =>
            logger.warn(
               "Could not read the build stamps of a connection's tables before a run; the run's own generations stand",
               { connectionName, code: errorCodeOf(error) },
            ),
         ),
      ),
   );
}

/** {@link mintPastStamps} for the one table `instruction` builds, at `site`. */
async function mintPastStamp(
   site: TableSite,
   instruction: BuildInstruction,
   resumed: readonly WrittenGeneration[],
): Promise<void> {
   const { sourceEntityId: address, generation: minted } = instruction;
   const stamp = await readBuildStamp(site, instruction.physicalTableName);
   if (
      typeof stamp !== "object" ||
      stamp.address !== stampAddress(address) ||
      !isGeneration(stamp.generation) ||
      stamp.generation < minted!
   ) {
      return;
   }
   const keeps =
      stamp.generation === minted &&
      resumed.some((r) => r.address === address && r.generation === minted);
   if (!keeps) instruction.generation = stamp.generation + 1;
}
