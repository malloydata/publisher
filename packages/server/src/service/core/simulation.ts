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

import { SimulationActiveError } from "../../errors";
import { settings } from "../../settings";

/** Whether simulated materialization is on (`materialize.simulate`). */
export function simulationActive(): boolean {
   return settings.get("materialize.simulate");
}

/**
 * Whether a package's plan plans each `publisher` proxy as the host
 * connection it stands for, so a proxy `storage=` source meets the host's
 * rules instead of being refused as a proxy: under simulation, for an
 * unversioned package. A published version keeps planning proxies as
 * proxies. The one rule for every load that plans (a publish, a reload, a
 * package-scope compile, a connection edit's re-derivation): the package
 * load pool applies it to each job, so no caller passes it.
 *
 * Deliberately broader than which packages simulation serves
 * (`Environment.simulates`: also not bound to a `manifestLocation`, and
 * watch-mounted). The plan says what the host would do with the package,
 * and an author reads it at compile, reload and `/status` whether or not
 * this server simulates the package; one that is not simulated builds
 * nothing here either way, since every write refuses under simulation.
 */
export function plansProxiesAsHost(package_: {
   publishedVersion: boolean;
}): boolean {
   return !package_.publishedVersion && simulationActive();
}

/**
 * Throw 409 `SIMULATION_ACTIVE` when simulation is on. `action` names the
 * write as the message reads it ("dropping a materialized table").
 */
export function refuseUnderSimulation(action: string): void {
   if (simulationActive()) throw new SimulationActiveError(action);
}

/**
 * The `publisher` connection type (connections/types/publisher.ts), spelled
 * here so core/ does not import a connection type; simulation.spec.ts holds
 * the two equal.
 */
const PUBLISHER_TYPE = "publisher";

/**
 * Whether a storage destination entry is a proxy to another Publisher's
 * connection (the host's lake, under simulation). Such an entry is read for
 * its type and existing tables only: no lookup of a destination by name finds
 * it, so nothing builds into it, drops from it or queries through it.
 */
export function isProxyDestination(
   destination: { type?: unknown } | null | undefined,
): boolean {
   return destination?.type === PUBLISHER_TYPE;
}

/** What {@link simulationStartupRefusal} reads. */
export interface SimulationStartup {
   simulate: boolean;
   frozenConfig: boolean;
   watchEnvironments: readonly string[];
}

const SIMULATION_ON =
   "Simulated materialization is on (PUBLISHER_MATERIALIZE_SIMULATE, --materialize-simulate)";
const START_WITHOUT = "or start without simulation (--no-materialize-simulate)";

/**
 * Why a server with simulation on must not start, or undefined when it may:
 * under `frozenConfig`, since a frozen server cannot be authored, and with no
 * watched environment, since simulation runs for the packages `--watch-env`
 * mounts in place. Startup prints it as `PUBLISHER_INIT_FAILED` and exits,
 * before anything binds. Whether each watched environment exists is known
 * only once the environments load: {@link simulationWatchRefusal}.
 */
export function simulationStartupRefusal(
   startup: SimulationStartup,
): string | undefined {
   if (!startup.simulate) return undefined;
   if (startup.frozenConfig) {
      return `${SIMULATION_ON}, and frozenConfig is true. Simulation is an authoring mode, and a frozen server cannot be authored. Fix: set frozenConfig to false, ${START_WITHOUT}.`;
   }
   if (startup.watchEnvironments.length === 0) {
      return `${SIMULATION_ON}, but no environment is watched. Simulation runs for the packages watch mode mounts in place. Fix: name the environment to author with --watch-env <environment> (PUBLISHER_WATCH_ENVIRONMENTS), ${START_WITHOUT}.`;
   }
   return undefined;
}

/**
 * Why a simulating server must not report ready, once its environments have
 * loaded: a watched environment that did not load (the config does not
 * declare it, the database does not hold it, or its load failed). Every name
 * must load, not one of them. Undefined when each did, or simulation is off.
 */
export function simulationWatchRefusal(
   watchEnvironments: readonly string[],
   loadedEnvironments: readonly string[],
): string | undefined {
   if (!simulationActive()) return undefined;
   const missing = watchEnvironments.filter(
      (name) => !loadedEnvironments.includes(name),
   );
   if (missing.length === 0) return undefined;
   const quote = (names: readonly string[]) =>
      names.map((name) => `"${name}"`).join(", ");
   const loaded =
      loadedEnvironments.length > 0
         ? `the environments that loaded are ${quote(loadedEnvironments)}`
         : "no environment loaded";
   return `${SIMULATION_ON}, but the watched environment ${quote(missing)} did not load (${loaded}). Simulation authors the packages watch mode mounts in place. Fix: name environments the config or the database holds with --watch-env <environment> (PUBLISHER_WATCH_ENVIRONMENTS), fix the environment's load error, ${START_WITHOUT}.`;
}

/**
 * The line a simulating server exits with when watch mode fails to start for
 * `environmentName` (it would otherwise serve, authoring nothing), or
 * undefined when simulation is off and the failure is only logged.
 */
export function simulationWatchFailure(
   environmentName: string,
   error: unknown,
): string | undefined {
   if (!simulationActive()) return undefined;
   const reason = error instanceof Error ? error.message : String(error);
   return `${SIMULATION_ON}, but watch mode failed to start for environment "${environmentName}" (${reason}), so simulation would author nothing. Fix: name an environment that loads with --watch-env <environment>, ${START_WITHOUT}.`;
}
