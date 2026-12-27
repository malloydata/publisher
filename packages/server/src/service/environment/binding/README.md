# binding

## Purpose

Which places may bind tables of this server's own to a loaded copy
(`Package`). A **bind site** asks the `BindingCoordinator` here, which reads
the site's row of `BIND_POLICY`, and binds nothing when a guard of the row
stops it. This is a part of the "Binding" seam of
[server-domain.md §4.2](../../../../../../docs/design/server-domain.md#42-seams);
the binding's place in the model is
[§1.5](../../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding),
and the rule is [`docs/design/bindings.md`](../../../../../../docs/design/bindings.md).

What it does not do: bind. What holds a version makes its binding and hands
it to the copy ([`service/start/`](../../start/README.md)); the copy's
`BindingLifecycle` keeps it
([`materialization/README.md`](../../materialization/README.md)).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

- [`binding_coordinator.ts`](./binding_coordinator.ts): `BindingCoordinator<C>`,
  constructed with its `BindingPorts`; `BindSkip`.
- [`bind_policy.ts`](./bind_policy.ts): `BIND_POLICY`, `BindPolicy`, `BindSite`.

Imported by [`../environment.ts`](../environment.ts) alone, where one
coordinator is a field of `Environment`. Under lint rule R18 a file outside
`service/environment/` may not import this subdirectory at all.

## Domain model

**Bind site and policy** ([`bind_policy.ts`](./bind_policy.ts)). Three sites,
each a method of `Environment` with the same name (`simulateAndBind`,
`loadRunManifest`, `rebindPackageFromStore`). Each row of `BIND_POLICY` states
its guards (`simulationSkip`, `hostManifestSkip`, `ownerCheck`). A difference
between two rows is a decision, and changing one changes what serves. The rule
the table holds: every bind of this server's own tables skips under simulation,
over a host manifest, and on a version a host owns.

## Architecture

**The coordinator** ([`binding_coordinator.ts`](./binding_coordinator.ts)).
Stateless. `skip(copy, site)` returns the guard that stops a bind:
`simulation`, `host_manifest`, or `host_owned` (the version's `ownerPolicy`
excludes `run_store`, asked through the `ownerExcludesRunStore` port).
`markSkippedUnderSimulation(copy)` records that simulation left a manifest
unbound.

**State and locks.** Nothing here holds state or takes a lock.

**Dependencies.** Imports nothing outside this directory:
[`bindable.ts`](./bindable.ts) declares what it needs of `Package` and
`PackageMaterialization` structurally (`BindableCopy`,
`BindableMaterialization`), and the environment supplies ownership and
simulation through `BindingPorts`.

**Rules.** `bind_policy.spec.ts` holds that each row names a method of
`environment.ts` and every coordinator call there names a row;
`bind_one_policy.spec.ts` holds what a reader sees while a bind of both kinds
of table is made.

**Planned, not built:** the binding moving from each copy to the
`VersionSlot`, so two copies of one version cannot disagree (SD-K-D3, after
v1's B3); a single `rebind(versionSlot, source, reason)` entry point in place
of the per-site methods.

## Where to start reading

1. [`bind_policy.ts`](./bind_policy.ts): the guard list in the header, then
   `BIND_POLICY`.
2. [`binding_coordinator.ts`](./binding_coordinator.ts).
