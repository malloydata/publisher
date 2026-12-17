// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which guards each bind site applies, as data: one row per place that moves
 * what a loaded copy serves. A site asks {@link BindingCoordinator} to skip,
 * apply or restore, and the coordinator reads the site's row; nothing about
 * a bind's guard set is decided inline at the site (docs/design/server-domain.md
 * §4.2, "Binding").
 *
 * The guards:
 *
 * - `simulationSkip`: under simulated materialization the site binds none of
 *   its tables (the simulation binds a watched package's predicted build).
 * - `hostManifestSkip`: a copy bound to a host manifest (`manifestLocation`)
 *   is the host's: the site binds none of its own tables over it.
 *   `versioned` skips only a published version's copy.
 * - `ownerCheck`: a version whose owner's policy excludes the source
 *   (`ownerPolicy(owner).bindingSources`, a version a host owns) binds none
 *   of it.
 * - `replanBeforeBind`: the build plan is checked for containers that
 *   appeared before the bind admits tables a run elsewhere built.
 * - `unchangedSkip`: a bind of what the copy already binds from the same
 *   source does nothing.
 * - `transientUnreadHold`: a table served from a stored table now whose read
 *   failed on a transient database error stops the bind before it applies
 *   anything, so the tables bound before keep serving.
 * - `retry`: a failure that may pass is tried again: `workers_busy` while the
 *   compile workers answer 503, `transient` in the background with backoff.
 * - `restoreOnRefusal`: a bind the caller may refuse puts back what served
 *   before it.
 * - `deadline`: the source is read under its own timeout.
 * - `atomicTiers`: the two tiers (the database tables the models compile
 *   over, and the extract generations in a storage destination) commit
 *   together or not at all: an extract tier that fails after the database
 *   tier moved puts the database tier back.
 *
 * And the apply's shape, which is not a guard:
 *
 * - `database`: `recompile` recompiles the models over the database entries
 *   (when there are any, or were any to clear); `bind` binds them over the
 *   models that serve; `none` leaves the database tier alone. A `live`
 *   source clears both tiers when either was bound.
 * - `extracts`: when the extract tier is applied: `always`, `changed` (there
 *   are entries now or were before), `non_empty`, `given` (when the source
 *   names an extract tier at all), or `none`.
 */

/** Where a bind's entries come from (see `binding_sources.ts`). */
export type BindingSourceKind =
   /** This server's run store: what its runs committed for the package. */
   | "run_store"
   /** One run's own manifest, at its commit. */
   | "run"
   /** A host's build manifest (`manifestLocation`). */
   | "host"
   /** What the copy a reload replaces bound. */
   | "replaced"
   /** A simulated build's predicted tables. */
   | "simulated"
   /** Nothing: both tiers revert to live. */
   | "live";

/** Every site that moves what a loaded copy serves. */
export type BindSite =
   | "rebindServeBindingsFromLocalStore"
   | "rebindFromReplaced"
   | "simulateAndBind"
   | "reloadAllModelsForPackage"
   | "rebindVersionFromStore"
   | "bindStoreEntries"
   | "bindLocalStoreOrLive"
   | "markVersionHostOwned"
   | "bindVersionManifest"
   | "restoreBinding"
   | "loadRunManifest"
   | "rebindPackageFromStore"
   | "bindManifestUncounted";

export interface BindPolicy {
   readonly source: BindingSourceKind;
   readonly simulationSkip: boolean;
   /** `versioned`: only a published version's copy is skipped. */
   readonly hostManifestSkip: boolean | "versioned";
   readonly ownerCheck: boolean;
   readonly replanBeforeBind: boolean;
   readonly unchangedSkip: boolean;
   readonly transientUnreadHold: boolean;
   readonly retry: "none" | "workers_busy" | "transient";
   readonly restoreOnRefusal: boolean;
   readonly deadline: boolean;
   readonly atomicTiers: boolean;
   readonly database: "recompile" | "bind" | "none";
   readonly extracts: "always" | "changed" | "non_empty" | "given" | "none";
}

/** A row with every guard off, which each row below states its differences from. */
const NO_GUARDS = {
   simulationSkip: false,
   hostManifestSkip: false,
   ownerCheck: false,
   replanBeforeBind: false,
   unchangedSkip: false,
   transientUnreadHold: false,
   retry: "none",
   restoreOnRefusal: false,
   deadline: false,
   atomicTiers: false,
} as const;

/**
 * Each site's guard set. A guard a row leaves off is a guard that site does
 * not apply; a difference between two rows of the same source is a
 * decision, and changing one changes what serves. Every bind of this
 * server's own tables (a `run` or `run_store` source) skips under
 * simulation, a copy bound to a host manifest, and a version a host owns,
 * except where a row says why not (`bind_policy.spec.ts`).
 */
export const BIND_POLICY: Readonly<Record<BindSite, BindPolicy>> = {
   // A load's bind of what this server's store holds for the copy. Under
   // simulation it binds the simulation instead; the plan was derived by
   // the load itself, so it is not checked again.
   rebindServeBindingsFromLocalStore: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run_store",
      simulationSkip: true,
      hostManifestSkip: true,
      ownerCheck: true,
      database: "bind",
      extracts: "non_empty",
   },
   // An unversioned reload's bind of what the copy it replaces bound.
   rebindFromReplaced: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "replaced",
      simulationSkip: true,
      hostManifestSkip: true,
      database: "bind",
      extracts: "non_empty",
   },
   // A watched package's simulated build. The caller binds it only to a
   // copy no host manifest binds.
   simulateAndBind: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "simulated",
      hostManifestSkip: true,
      database: "recompile",
      extracts: "always",
   },
   // A run's database manifest into a slot's models.
   reloadAllModelsForPackage: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run",
      simulationSkip: true,
      hostManifestSkip: true,
      ownerCheck: true,
      database: "recompile",
      extracts: "none",
   },
   // A loaded version's tables, read from the store under its lock.
   rebindVersionFromStore: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run_store",
      simulationSkip: true,
      hostManifestSkip: true,
      ownerCheck: true,
      replanBeforeBind: true,
      unchangedSkip: true,
      retry: "workers_busy",
      database: "recompile",
      extracts: "always",
   },
   // Store entries a caller read: a step of rebindVersionFromStore and
   // bindLocalStoreOrLive, whose rows guard it.
   bindStoreEntries: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run_store",
      replanBeforeBind: true,
      database: "recompile",
      extracts: "always",
   },
   // After a host manifest is cleared: the store, or live. An unversioned
   // package's restore of a refused manifest reads the store with the
   // manifest it had put back still named.
   bindLocalStoreOrLive: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run_store",
      simulationSkip: true,
      hostManifestSkip: "versioned",
      ownerCheck: true,
      database: "recompile",
      extracts: "always",
   },
   // A host's instructed run committed: the copy goes live. A recompile
   // that fails never fails the run before it commits, so the extract
   // tier goes live even when the database tier could not: the one row
   // whose tiers are not atomic, reported not live until both are.
   markVersionHostOwned: {
      ...NO_GUARDS,
      source: "live",
      hostManifestSkip: true,
      database: "recompile",
      extracts: "always",
   },
   // A host names, or clears, a version's manifest.
   bindVersionManifest: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "host",
      restoreOnRefusal: true,
      deadline: true,
      database: "recompile",
      extracts: "changed",
   },
   // A refused manifest's undo: the manifest bound before, from memory, or
   // the store, or live.
   restoreBinding: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "host",
      database: "recompile",
      extracts: "changed",
   },
   // A run's commit binds its own manifest into the slot it built.
   loadRunManifest: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run",
      simulationSkip: true,
      hostManifestSkip: true,
      ownerCheck: true,
      database: "recompile",
      extracts: "always",
   },
   // An unversioned package's tables, read from the store under its lock.
   rebindPackageFromStore: {
      ...NO_GUARDS,
      atomicTiers: true,
      source: "run_store",
      simulationSkip: true,
      hostManifestSkip: true,
      ownerCheck: true,
      replanBeforeBind: true,
      database: "recompile",
      extracts: "given",
   },
   // A host's build manifest.
   bindManifestUncounted: {
      ...NO_GUARDS,
      source: "host",
      simulationSkip: true,
      replanBeforeBind: true,
      unchangedSkip: true,
      transientUnreadHold: true,
      retry: "transient",
      restoreOnRefusal: true,
      deadline: true,
      atomicTiers: true,
      database: "recompile",
      extracts: "changed",
   },
};
