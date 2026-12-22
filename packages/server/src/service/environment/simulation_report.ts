// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { recordSimulationReads } from "../../materialization_metrics";
import { logger } from "../../logger";
import { emitEvent, jsonAttribute } from "../logs/events";

/**
 * A simulated build's reads, counted
 * (`publisher_materialization_simulation_reads_total`), and the build
 * logged as `materialization.simulation.finished`: how many tables it
 * predicted, how many reads answered, timed out or never answered (a read
 * that failed, or never started once the budget was spent), and how long
 * it took.
 */
export interface SimulationReport {
   environmentName: string;
   packageName: string;
   tables: number;
   reads: {
      read: number;
      failed: number;
      timedOut: number;
      budgetSpent: number;
   };
   durationMs: number;
}

export function reportSimulationFinished(args: SimulationReport): void {
   const { read, failed, timedOut, budgetSpent } = args.reads;
   recordSimulationReads("read", read);
   recordSimulationReads("failed", failed);
   recordSimulationReads("timed_out", timedOut);
   recordSimulationReads("budget_spent", budgetSpent);
   logger.info("materialization.simulation.finished", {
      environmentName: args.environmentName,
      packageName: args.packageName,
      tables: args.tables,
      read,
      unread: failed + budgetSpent,
      timedOut,
      durationMs: args.durationMs,
   });
   emitEvent("publisher.build_run", {
      "publisher.build_run.environment": args.environmentName,
      "publisher.build_run.package": args.packageName,
      "publisher.build_run.event": "simulated",
      "publisher.build_run.mode": "simulated",
      "publisher.build_run.source_count": args.tables,
      "publisher.build_run.duration_ms": args.durationMs,
      "publisher.build_run.counts": jsonAttribute({
         tables: args.tables,
         read,
         unread: failed + budgetSpent,
         timedOut,
      }),
   });
}
