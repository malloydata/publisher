// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization's guard (`materialize.simulate`). While it is on,
 * the server is an authoring server and makes no materialization write on any
 * path: every write refuses with 409 `SIMULATION_ACTIVE` at its service seam,
 * the scheduler and the reclaimer stay off, and no host manifest or run-store
 * table is bound. See docs/materialization.md, "Simulated materialization
 * (groundwork)".
 *
 * It is an explicit opt-in, read only from a variable or a flag
 * (`fileForbidden`), which is what keeps it off hosted workers.
 */

import { SimulationActiveError } from "../errors";
import { settings } from "../settings";
import { PUBLISHER } from "./dialects/publisher";

/** Whether simulated materialization is on (`materialize.simulate`). */
export function simulationActive(): boolean {
   return settings.get("materialize.simulate");
}

/**
 * Throw 409 `SIMULATION_ACTIVE` when simulation is on. `action` names the
 * write as the message reads it ("dropping a materialized table").
 */
export function refuseUnderSimulation(action: string): void {
   if (simulationActive()) throw new SimulationActiveError(action);
}

/**
 * Whether a storage destination entry is a proxy to another Publisher's
 * connection (the host's lake, under simulation). Such an entry is read for
 * its type and existing tables only: no lookup of a destination by name finds
 * it, so nothing builds into it, drops from it or queries through it.
 */
export function isProxyDestination(
   destination: { type?: unknown } | null | undefined,
): boolean {
   return destination?.type === PUBLISHER.type;
}

/** What {@link simulationStartupRefusal} reads. */
export interface SimulationStartup {
   simulate: boolean;
   frozenConfig: boolean;
   watchEnvironments: readonly string[];
}

/**
 * Why a server with simulation on must not start, or undefined when it may:
 * under `frozenConfig`, since a frozen server cannot be authored, and with no
 * watched environment, since simulation runs for the packages `--watch-env`
 * mounts in place. Startup prints it as `PUBLISHER_INIT_FAILED` and exits.
 */
export function simulationStartupRefusal(
   startup: SimulationStartup,
): string | undefined {
   if (!startup.simulate) return undefined;
   const on =
      "Simulated materialization is on (PUBLISHER_MATERIALIZE_SIMULATE, --materialize-simulate)";
   const off = "or start without simulation (--no-materialize-simulate)";
   if (startup.frozenConfig) {
      return `${on}, and frozenConfig is true. Simulation is an authoring mode, and a frozen server cannot be authored. Fix: set frozenConfig to false, ${off}.`;
   }
   if (startup.watchEnvironments.length === 0) {
      return `${on}, but no environment is watched. Simulation runs for the packages watch mode mounts in place. Fix: name the environment to author with --watch-env <environment> (PUBLISHER_WATCH_ENVIRONMENTS), ${off}.`;
   }
   return undefined;
}
