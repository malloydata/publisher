// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which guards each bind site applies, as data: one row per place that binds
 * tables of this server's own to a loaded copy. A site asks
 * {@link BindingCoordinator} whether to skip, and the coordinator reads the site's
 * row; nothing about a bind's guard set is decided inline at the site
 * (docs/design/server-domain.md §4.2, "Binding").
 *
 * The guards:
 *
 * - `simulationSkip`: under simulated materialization the site binds none of
 *   its tables (the simulation binds a watched package's predicted build).
 * - `hostManifestSkip`: a copy bound to a host manifest (`manifestLocation`)
 *   is the host's: the site binds none of its own tables over it.
 * - `ownerCheck`: a version whose owner's policy excludes the source
 *   (`ownerPolicy(owner).bindingSources`, a version a host owns) binds none
 *   of it.
 */

/** Every site that asks whether it may bind a loaded copy. */
export type BindSite =
   | "simulateAndBind"
   | "loadRunManifest"
   | "rebindPackageFromStore";

interface BindPolicy {
   readonly simulationSkip: boolean;
   readonly hostManifestSkip: boolean;
   readonly ownerCheck: boolean;
}

const EVERY_GUARD: BindPolicy = {
   simulationSkip: true,
   hostManifestSkip: true,
   ownerCheck: true,
};

/**
 * Each site's guard set. A guard a row leaves off is a guard that site does
 * not apply; a difference between two rows is a decision, and changing one
 * changes what serves. Every bind of this server's own tables skips under
 * simulation, a copy bound to a host manifest, and a version a host owns.
 */
export const BIND_POLICY: Readonly<Record<BindSite, BindPolicy>> = {
   // A watched package's simulated build. The caller binds it only to a
   // copy no host manifest binds.
   simulateAndBind: {
      simulationSkip: false,
      hostManifestSkip: true,
      ownerCheck: false,
   },
   // A run's commit binds its own manifest into the slot it built.
   loadRunManifest: EVERY_GUARD,
   // An unversioned package's tables, read from the store under its lock.
   rebindPackageFromStore: EVERY_GUARD,
};
