// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a bind site binds a loaded copy, by its own row of
 * {@link BIND_POLICY}: under simulation, beside a manifest of its host, or on
 * a version that a host owns, it may not.
 */
import { BIND_POLICY, type BindSite } from "./bind_policy";
import type { BindableCopy } from "./bindable";

/** Why a site binds nothing: the guard of its row that stopped it. */
export type BindSkip = "simulation" | "host_manifest" | "host_owned";

/** What the coordinator asks of the environment. */
export interface BindingPorts<C extends BindableCopy = BindableCopy> {
   /**
    * Whether the owner of the version `pkg` is a copy of excludes this
    * server's run store (`ownerPolicy(owner).bindingSources`): a version a
    * host owns. An unversioned copy has no owner and never is.
    */
   ownerExcludesRunStore(pkg: C): boolean;
   /** Whether simulated materialization is on. */
   simulationActive(): boolean;
}

export class BindingCoordinator<C extends BindableCopy = BindableCopy> {
   constructor(private readonly ports: BindingPorts<C>) {}

   /** The guard of `site`'s row that stops a bind to `pkg`, if one does. */
   skip(pkg: C, site: BindSite): BindSkip | undefined {
      const policy = BIND_POLICY[site];
      if (policy.simulationSkip && this.ports.simulationActive())
         return "simulation";
      if (policy.hostManifestSkip && pkg.getManifestLocation()) {
         return "host_manifest";
      }
      if (policy.ownerCheck && this.ports.ownerExcludesRunStore(pkg)) {
         return "host_owned";
      }
      return undefined;
   }

   /** Simulation left `pkg`'s manifest unbound: it serves live, and says why. */
   markSkippedUnderSimulation(pkg: C): void {
      pkg.materialization().markManifestSkippedUnderSimulation();
   }
}
