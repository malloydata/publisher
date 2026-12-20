# Binding

The one writer of what a loaded copy serves. A copy (`Package`) compiles its
models over two **tiers** of bound tables: the database tier (stored tables
in the source's own warehouse, a "table-name manifest" the models compile
over) and the extract tier (extract generations in a storage destination).
Every place that moves either tier is a **bind site**, and every bind site
asks the `BindingCoordinator` here, under its own row of `BIND_POLICY`, to
skip, check the plan, apply a **binding source**'s entries, or go live. This
is the "Binding" seam of
[server-domain.md §4.2](../../../../../../docs/design/server-domain.md#42-seams);
the binding's place in the model is
[§1.5](../../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding).
What a binding means to serving (the `Snapshot`, the pin) is
`materialization/README.md`'s.

## The model

**Binding source** (`binding_sources.ts`). Where a bind's entries come from,
in one shape, `SourcedEntries {database?, extracts?}`; an absent tier is not
applied. Its kind is one of `run_store` (what this server's runs committed),
`run` (one run's own manifest at its commit), `host` (a host's build
manifest, `manifestLocation`), `replaced` (what the copy a reload replaces
bound), `simulated` (a simulated build's prediction) or `live` (nothing:
both tiers revert to live). `BindingSources` builds the common ones; a site
may build the rest inline.

**Bind site and policy** (`bind_policy.ts`). Eleven sites, each a method of
`Environment` with the same name (`rebindVersionFromStore`,
`bindVersionManifest`, `loadRunManifest`, ...). Each row of `BIND_POLICY`
states its source kind, its guards (`simulationSkip`, `hostManifestSkip`,
`ownerCheck`, `replanBeforeBind`, `unchangedSkip`, `transientUnreadHold`,
`retry`, `restoreOnRefusal`, `deadline`, `atomicTiers`) and the shape of its
apply (`database`: `recompile`, `bind` or `none`; `extracts`: `always`,
`changed`, `non_empty`, `given` or `none`). A difference between two rows of
one source is a decision, and changing one changes what serves. The rule
the table holds: every bind of this server's own tables (`run`, `run_store`)
skips under simulation, over a host manifest, and on a version a host owns,
unless the row says why not.

**The coordinator** (`binding_coordinator.ts`, `BindingCoordinator<C>`).
Stateless; one instance is a field of `Environment`.

- `skip(copy, site)` returns the guard that stops a bind: `simulation`,
  `host_manifest`, or `host_owned` (the version's `ownerPolicy` excludes
  `run_store`, asked through the `ownerExcludesRunStore` port).
- `prepare(copy, site)` re-checks the build plan when the row asks.
- `apply(copy, site, source)` applies a source in the row's shape. With
  `atomicTiers`, both tiers go in one `BindingLifecycle` commit (through
  `Package.reloadAllModels` for a recompile, or `bindCompiled` for a bind),
  which moves both or neither, so a reader never sees one tier moved without
  the other. `markVersionHostOwned` is the one non-atomic row: a failed
  revert is logged and the extract tier goes live alone.
- `goLive`, `markBound`, `markBindFailed`, `markSkippedUnderSimulation` write
  the copy's binding status (bound, live, `bind_failed`).

A source whose kind is not its row's is a wiring mistake: thrown under test,
logged in production.

**State and locks.** Nothing here holds state: the bound tables and status
live on each copy's `BindingLifecycle` (`materialization/binding_lifecycle.ts`),
whose `commitChain` serializes commits. The caller holds the copy's
`package` lock (unversioned) or `versionSlot` lock (a version).

**Planned, not built:** the binding moving from each copy to the
`VersionSlot`, so two copies of one version cannot disagree (SD-K-D3, after
v1's B3); a single `rebind(versionSlot, source, reason)` entry point in place
of the per-site methods; this directory moving under `service/environment/`
(§4.1), which does not exist yet.

## Map

| File                     | Holds                                                                                                                                                     |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `binding_coordinator.ts` | `BindingCoordinator`, its `BindingPorts`, `TierApply`, `BindSkip`                                                                                         |
| `bind_policy.ts`         | `BIND_POLICY` (one row per bind site), `BindPolicy`, `BindSite`, `BindingSourceKind`                                                                      |
| `binding_sources.ts`     | `BindingSource`, `SourcedEntries`, the `BindingSources` constructors                                                                                      |
| `bindable.ts`            | The structural shapes the coordinator calls on a copy and its materialization (`BindableCopy`, `BindableMaterialization`, `BindableBinding`); `messageOf` |

## Seams

- **Imports nothing** outside this directory: `bindable.ts` declares what it
  needs of `Package` and `PackageMaterialization` structurally, and the
  environment supplies ownership, the plan check, simulation and logging
  through `BindingPorts`.
- **Imported by** `environment.ts` alone (`BindingCoordinator`,
  `BindingSources`).
- **Rules:** `bind_policy.spec.ts` holds that each row names a method of
  `environment.ts` and every coordinator call there names a row;
  `reload_all_models_callers_ratchet.spec.ts` (in `service/`) holds that no
  other code moves either tier; `bind_one_policy.spec.ts` holds the
  both-or-neither commit and what a reader sees during one.
