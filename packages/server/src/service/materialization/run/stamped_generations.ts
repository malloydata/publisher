// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stamp half of standalone minting (docs/design/stored-generations.md,
 * W5): before a standalone run builds, the build stamp each of its tables
 * already carries, so the minter mints past a build its run store no longer
 * records. One catalog probe per table built; reads only, never throws.
 */

import { isGeneration } from "../domain/generation";
import type { WrittenGeneration } from "../domain/serving_line";
import type { BuildInstruction } from "../domain/types";
import type { RunPlan } from "./run_plan";
import { readBuildStamp } from "./table_ownership";
import { stampAddress } from "./table_mark_sql";
import { databaseTableSite } from "./table_site";

/**
 * For a standalone run, the generation each table it is about to build is
 * stamped with (table_ownership.ts, `readBuildStamp`), where the stamp names
 * the instruction's own address (as a stamp abbreviates it, `stampAddress`)
 * at a generation no lower than the one the run minted for it: a build the run
 * store no longer records, which the minter must mint past, or, on a resume,
 * the build the resume keeps, whose generation the minter names again. The
 * generation marks cover a record deleted on this release; the stamp covers
 * one deleted on a release without them, and a store restored from an older
 * backup.
 *
 * Best-effort: a dialect whose stamps Publisher cannot read, a table that is
 * not there or a probe that fails reads as nothing, and the run mints from
 * its store alone.
 */
export async function stampedGenerations(
   instructions: readonly BuildInstruction[],
   compiled: Pick<RunPlan, "addresses" | "tables" | "connections">,
   runOptions: (connectionName: string) => Record<string, unknown> = () => ({}),
): Promise<WrittenGeneration[]> {
   const connectionOf = new Map<string, string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const address = compiled.addresses?.[sourceID];
      if (typeof address === "string") {
         connectionOf.set(address, table.source.connectionName);
      }
   }
   const found = await Promise.all(
      instructions.map(async (instruction) => {
         const address = instruction.sourceEntityId;
         const minted = instruction.generation;
         const name = connectionOf.get(address);
         const connection =
            name === undefined ? undefined : compiled.connections.get(name);
         if (!isGeneration(minted) || connection === undefined) return [];
         const stamp = await readBuildStamp(
            databaseTableSite(connection, runOptions(name!)),
            instruction.physicalTableName,
         );
         return typeof stamp === "object" &&
            stamp.address === stampAddress(address) &&
            isGeneration(stamp.generation) &&
            stamp.generation >= minted
            ? [{ address, generation: stamp.generation }]
            : [];
      }),
   );
   return found.flat();
}
