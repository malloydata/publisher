// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A re-sent host instruction for a build that already happened: the same
 * generation of the same address into the same table. A host re-sends an
 * instruction whose answer it never received (a crash, a timeout), and may
 * send it to another runner; building it again would cost a rebuild, and for
 * an incremental table could write a key twice. It succeeds without building
 * when either proves the build:
 *
 * - **a record**: a `swapped` target of another host-instructed run in this
 *   run store names the build, with its entry. That entry is committed
 *   again, marked `reused: "already_built"`, while the table's build stamp
 *   still names the build; a table dropped since builds again, and one a
 *   newer generation rebuilt is refused (database_build_strategy.ts).
 * - **the warehouse**: with no record (another runner built it), the table's
 *   build stamp names the build, as a host-instructed one (`:h`), with the
 *   time it was written (table_mark_sql.ts). The entry is read back from the
 *   table: its columns, warehouse types and contract, and that time as its
 *   `builtAt`, never later than the build's. An incremental table is not
 *   taken from its stamp: its boundary cannot be proven from it, so it is
 *   rebuilt in full (a reseed).
 *
 * A standalone run's build never proves a re-send: its generations are its
 * own store's, and can meet a host's numbers. Neither adopts a table a swap
 * cut short left its backup beside (`<name>_o…`): the re-send settles the
 * cut first (cut_swap.ts), and builds; one it cannot settle is refused,
 * retryably. A source over a stored table this run built (not one it
 * answered "already built") builds again: its table was built over the
 * earlier copy. Anything else, including a stamp that cannot be read,
 * builds.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { PersistSource } from "@malloydata/malloy";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { isGeneration } from "../domain/generation";
import { persistSourceDeclaredColumns } from "../stored_column_types";
import { captureDatabaseContract } from "./column_contract_capture";
import { builtTableSchema } from "./database_schema_capture";
import { capturedNativeSchema } from "./database_native_types";
import { stampNames } from "./table_mark_sql";
import {
   settleCutSwap,
   type CutSwapSettled,
   type SettleIntent,
} from "./cut_swap";
import { TablePath } from "../../core/quoting";
import { CutSwapUnsettledError } from "../../../errors";
import { swapRenamesAside } from "./database_build_strategy";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";
import type { RunTargets } from "./target_checkpoints";

/** The `reused` an entry a re-sent instruction did not build carries. */
export const ALREADY_BUILT = "already_built";

/** What a re-sent instruction's proof decided. */
type AlreadyBuilt =
   /**
    * Built before: commit this entry, build nothing. `readBack`: the entry
    * was read back from the table, so it carries no key checks of its build.
    */
   | { entry: ManifestEntry; readBack?: true }
   /** An incremental table whose build only the stamp proves: rebuild it in full. */
   | { reseed: true };

/**
 * Whether `instruction`, at `address`, was already built ({@link AlreadyBuilt}),
 * or undefined when it must be built: no generation, no proof.
 */
export async function alreadyBuilt(args: {
   instruction: BuildInstruction;
   /** The content address the build is at, which its stamp names. */
   address: string;
   persistSource: PersistSource;
   connection: MalloyConnection;
   runOptions?: Record<string, unknown>;
   targets?: RunTargets;
   /** The source is refreshed incrementally. */
   incremental: boolean;
   /**
    * A stored table the source reads was built in this run (not carried,
    * not answered "already built"): its table was built over the earlier
    * copy, so it builds again.
    */
   upstreamBuilt?: boolean;
   /**
    * A host instructed the run. Only a host re-sends an instruction: a
    * standalone run mints a generation of its own, and resuming one a crash
    * cut short is not this (a run's resume on boot is its own feature).
    */
   hostInstructed: boolean;
   /** This run's id: the scratch name it parks a table under is its own. */
   runId?: string;
   /**
    * Whether a committed manifest names a build (its table at its address
    * and generation): a committed run of this store, or a host's registered
    * manifest; `unknown` when that cannot be read. The repair's own check
    * (Reclaimer.committedBuildOf). Absent: unknown.
    */
   committed?: (build: {
      physicalTableName: string;
      address: string;
      generation: number;
      run?: string;
   }) => Promise<boolean | "unknown">;
   /** Record tables this re-send leaves owed on its target. */
   owe?: (names: string[]) => Promise<void>;
   /**
    * Record on this re-send's target that its settle parks a table, before
    * it does (cut_swap.ts, {@link SettleIntent}).
    */
   settleIntent?: SettleIntent;
}): Promise<AlreadyBuilt | undefined> {
   const { instruction, address, connection } = args;
   const generation = instruction.generation;
   if (!args.hostInstructed || !isGeneration(generation)) return undefined;
   // A swap another runner cut short: settled first, and never adopted.
   const settled = await settleResentCut(args, generation);
   if (settled.owes.length > 0) await args.owe?.(settled.owes);
   if (settled.refuse !== undefined) {
      throw new CutSwapUnsettledError(
         instruction.physicalTableName,
         settled.refuse,
      );
   }
   if (settled.found || args.upstreamBuilt) return undefined;
   const recorded = await args.targets?.swappedEntry(
      address,
      generation,
      instruction.physicalTableName,
   );
   const site = databaseTableSite(connection, args.runOptions ?? {});
   const stamp = await readBuildStamp(site, instruction.physicalTableName);
   if (recorded !== undefined) {
      // The table must still hold that build: one dropped since, or whose
      // stamp cannot be read, is built again, and the build refuses one a
      // newer generation rebuilt. A dialect
      // whose marks Publisher cannot read takes the record alone.
      if (
         stamp !== "unsupported" &&
         !(typeof stamp === "object" && stampNames(stamp, address, generation))
      ) {
         return undefined;
      }
      return {
         entry: {
            ...(recorded as unknown as ManifestEntry),
            // The id is the current instruction's, which the host echoes;
            // the build's own timestamps, contract and ledger are kept.
            materializedTableId: instruction.materializedTableId,
            reused: ALREADY_BUILT,
         },
      };
   }
   // Only a host-instructed build proves a host's re-send, and only one
   // whose stamp says when it was written can say when it was built.
   if (
      typeof stamp !== "object" ||
      !stampNames(stamp, address, generation) ||
      stamp.host !== true ||
      stamp.at === undefined
   ) {
      return undefined;
   }
   if (args.incremental) return { reseed: true };
   return {
      entry: await entryReadBack(
         args,
         generation,
         new Date(stamp.at * 1000).toISOString(),
      ),
      readBack: true,
   };
}

/**
 * Settle a swap cut short at this table before this re-send does anything
 * else (cut_swap.ts): the host's re-send is the one actor that may change a
 * host-instructed build's table, so a runner's repair leaves the cut to it.
 * Only where the swap renames aside: a transactional swap (Postgres, DuckDB)
 * never leaves a backup, so nothing is read there. A scratch copy an earlier
 * re-send of this table parked and could not drop (owed on its target) is
 * dropped first; a backup an earlier target owes (a cut at an older
 * generation) is settled with this one, and struck from what it owes.
 */
async function settleResentCut(
   args: Parameters<typeof alreadyBuilt>[0],
   generation: number,
): Promise<CutSwapSettled> {
   const { instruction, connection, persistSource, runOptions } = args;
   const dialect = persistSource.dialectName;
   if (!swapRenamesAside(connection, dialect))
      return { found: false, owes: [] };
   const physical = instruction.physicalTableName;
   await args.targets?.settleOwedScratches(physical, (name) =>
      connection.runSQL(
         `DROP TABLE IF EXISTS ${TablePath.renderManifest(name, dialect)}`,
         runOptions ?? {},
      ),
   );
   const settled = await settleCutSwap({
      connection,
      ...(runOptions ? { runOptions } : {}),
      physicalTableName: physical,
      sourceEntityId: instruction.sourceEntityId,
      address: args.address,
      generation,
      // A cut at an older generation, which an earlier target owes.
      priorRuns: (await args.targets?.owedBackupRuns(physical)) ?? [],
      settlingRun: args.runId,
      ...(args.committed ? { committed: args.committed } : {}),
      ...(args.settleIntent ? { intent: args.settleIntent } : {}),
   });
   await args.targets?.strikeOwed(physical, settled.settled ?? []);
   return settled;
}

/**
 * The entry of a table its stamp proves was built: what a build would have
 * reported of it, read back from the table, with no cost or duration (this
 * run spent none), and `builtAt` the time its stamp was written.
 */
async function entryReadBack(
   args: Parameters<typeof alreadyBuilt>[0],
   generation: number,
   builtAt: string,
): Promise<ManifestEntry> {
   const { instruction, persistSource, connection } = args;
   const physicalTableName = instruction.physicalTableName;
   const dialect = persistSource.dialectName;
   const run = (sql: string, options?: Record<string, unknown>) =>
      connection.runSQL(sql, { ...(args.runOptions ?? {}), ...options });
   const nativeSchema = await capturedNativeSchema({
      run,
      physicalTableName,
      dialect,
      sourceName: persistSource.name,
   });
   const schema = await builtTableSchema({
      connection,
      physicalTableName,
      dialect,
      sourceName: persistSource.name,
      ...(nativeSchema?.length ? { nativeSchema } : {}),
      declared: persistSource,
   });
   if (!schema?.length) {
      throw new Error(
         `the columns of the table already built for ${persistSource.name} could not be read, so no manifest entry is written for it`,
      );
   }
   const contract = await captureDatabaseContract({
      connection: { dialectName: dialect, runSQL: run },
      tableName: physicalTableName,
      physicalTableName,
      declared: persistSourceDeclaredColumns(persistSource),
   });
   return {
      sourceEntityId: instruction.sourceEntityId,
      sourceName: persistSource.name,
      materializedTableId: instruction.materializedTableId,
      physicalTableName,
      connectionName: persistSource.connectionName,
      realization: "COPY",
      generation,
      builtAt,
      rowCount: null,
      buildDurationMs: null,
      queryCostBytes: null,
      schema,
      ...(nativeSchema?.length ? { nativeSchema } : {}),
      contract,
      reused: ALREADY_BUILT,
   };
}
