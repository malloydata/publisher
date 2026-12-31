// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone (`auto`) run's extract orders (docs/extracts.md, "Building
 * a generation"): which generation each extract writes, and whether it
 * extends its newest prior generation or writes in full, read against the
 * destination's tables and the catalog's tagged snapshots.
 */

import {
   autoGeneration,
   autoMode,
   generationPrefix,
   generationTable,
   type EchoedGeneration,
   type ExtractBuildOrder,
   type PlannedExtract,
} from "../domain/extract_generation";
import { entryGeneration } from "../domain/generation";
import { readEchoedGeneration } from "../domain/extract_instructions";
import { taggedSnapshots } from "../domain/extract_snapshots";
import type { ManifestEntry } from "../domain/types";
import type { BuildEnvironment } from "./build_upstreams";
import { duckdbString } from "../domain/duckdb_sql";
import { rowsOf, siteOf, tableHead } from "./extract_catalog";
import { withDestinationSession } from "./materialization_build_session";

/** What a standalone run's orders read of its environment and request. */
interface AutoOrdersContext {
   environment: Pick<
      BuildEnvironment,
      "getStorageDestination" | "getEnvironmentPath"
   >;
   signal?: AbortSignal;
   runId: string;
   reseed: boolean;
   sourceNames?: readonly string[] | null;
}

/**
 * One order per extract the run may build (not refused for good, with a
 * destination, named by `sourceNames` when given), each writing generation
 * {@link autoGeneration} (one past every generation its prior entries, the
 * destination's tables and the catalog's tagged snapshots know). An
 * incremental extract whose newest prior generation is still its table's
 * head, with no newer generation tagged, extends it (`autoMode`); else it
 * writes in full. Its upstreams' generations are their newest prior ones.
 */
export async function autoExtractOrders(
   planned: readonly PlannedExtract[],
   prior: Readonly<Record<string, ManifestEntry>>,
   context: AutoOrdersContext,
): Promise<ExtractBuildOrder[]> {
   const wanted = planned.filter(
      (p) =>
         (!p.refusal || p.refusal.undecided) &&
         p.destination &&
         (!context.sourceNames ||
            context.sourceNames.length === 0 ||
            context.sourceNames.includes(p.queryName)),
   );
   const echoed = (address: string, target: string, destination: string) =>
      Object.values(prior)
         .filter((e) => e.extract?.address === address)
         .flatMap((e) => {
            const read = readEchoedGeneration(e, {
               target,
               address,
               destination,
            });
            return "problem" in read ? [] : [read];
         })
         .sort((a, b) => b.generation - a.generation);
   const orders: ExtractBuildOrder[] = [];
   for (const p of wanted) {
      const site = siteOf(p.destination!.name, context.environment);
      const mine = echoed(p.address, p.target, site.destinationName);
      // The newest prior entry's table, whose head an incremental build
      // must extend.
      const newestTable = Object.values(prior)
         .filter((e) => e.extract?.address === p.address)
         .sort(
            (a, b) => (entryGeneration(b) ?? 0) - (entryGeneration(a) ?? 0),
         )[0]?.physicalTableName;
      const { listed, tagged, head } = await withDestinationSession(
         site,
         { purpose: "extract_check", readOnly: true, signal: context.signal },
         async (session) => ({
            listed: (
               await rowsOf(
                  session,
                  `SELECT lower(table_name) AS t FROM duckdb_tables() WHERE lower(database_name) = lower(${duckdbString(site.destinationName)}) AND lower(schema_name) = lower(${duckdbString(site.schema)}) AND starts_with(lower(table_name), ${duckdbString(generationPrefix(p.address))})`,
               )
            ).map((r) => String(r.t)),
            tagged: await taggedSnapshots(
               (sql) => rowsOf(session, sql),
               site.destinationName,
               [p.address],
            ),
            head:
               newestTable !== undefined
                  ? await tableHead(session, site, newestTable).catch(
                       () => undefined,
                    )
                  : undefined,
         }),
      );
      const generation = autoGeneration(p.address, {
         stored: mine.map((g) => g.generation),
         listed,
         tagged: tagged.map((t) => t.generation),
      });
      const extendable =
         mine[0] !== undefined &&
         head === mine[0].snapshot &&
         !tagged.some((t) => t.generation > mine[0].generation);
      const mode = autoMode(p, mine[0], {
         reseed: context.reseed,
         tableHeld: (table) => listed.includes(table),
         notHead: !extendable,
      });
      const upstreamEntries: Record<string, EchoedGeneration> = {};
      for (const target of p.upstreams) {
         const upstream = planned.find(
            (u) => u.target.toLowerCase() === target,
         );
         const newest =
            upstream?.destination &&
            echoed(
               upstream.address,
               upstream.target,
               upstream.destination.name,
            )[0];
         if (newest) upstreamEntries[target] = newest;
      }
      const table =
         mode.mode === "incremental"
            ? mine[0].table
            : generationTable(p.address, generation);
      orders.push({
         instruction: {
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `${context.runId}:${p.address}__g${generation}`,
            physicalTableName: table,
            destination: site.destinationName,
            generation,
            extract: {
               ...(mode.mode === "incremental"
                  ? { mode: "incremental", base: { generation: mode.base } }
                  : {}),
            },
         } as ExtractBuildOrder["instruction"],
         planned: p,
         generation,
         mode: mode.mode,
         ...(mode.mode === "incremental"
            ? { base: mode.base, baseEntry: mine[0] }
            : mode.reason
              ? { fullReason: mode.reason }
              : {}),
         table,
         upstreamEntries,
      });
   }
   return orders;
}
