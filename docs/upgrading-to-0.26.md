<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses and response fields.
3. [Operators](#3-operators): configuration, startup and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

### Freshness declaration (freshness design v1)

0.26.0 builds the declaration half of freshness design v1: a table's freshness is its own
declaration, else the package default, and no freshness is inherited between tables, except that
an extension's own keys keep folding into its base's table for one more release. Nine new checks
warn where a package's freshness settings contradict each other; each warns in 0.26.0 and fails
the load from 0.27.0.

[docs/freshness.md](freshness.md#22-where-a-window-comes-from) is the reference.

Nothing that loads on 0.25.x fails the load on 0.26.0. A model file's `## freshness` group with a
value the grammar refuses, which failed the load before, now loads with a warning, since the group
is no longer read.

#### Freshness resolves from the table and the package only

| Written                                                                              | 0.25.x                                                                                                                        | 0.26.0                                                                                                                                                                                                               | What to do                                                                                                                                |
| ------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| A model file's `## freshness.*` or `## materialization.freshness.*`                  | A layer between the table's own declaration and the package default; an invalid value failed the load (`materialize-invalid`) | **Changed:** not read; warns `freshness-key-unknown`. Tables that took their window or fallback from it take the package default, or none                                                                            | Move the keys to each table's `#(materialize)` (or `#(rollup)`, `#(extract)`) line, or to `materialization.freshness` in `publisher.json` |
| A rollup over a stored base, with no freshness of its own                            | Its base's own declaration, then the model file's, then the package's                                                         | Its base's resolved freshness (the base's own declaration, else the package default)                                                                                                                                 | Nothing, unless the model file's `##` layer gave it a value                                                                               |
| A rollup over a stored base, with freshness keys of its own                          | Read, over its base's                                                                                                         | Still read, and warns `freshness-key-on-follower`; fails the load from 0.27.0                                                                                                                                        | Remove the keys; for a rollup slower than its base, write it as its own `#(materialize)` source with a longer window                      |
| A rollup over a live source                                                          | Its own keys, then the model file's, then the package's                                                                       | Its own keys, else the package default                                                                                                                                                                               | Nothing, unless it relied on the model file's `##` layer                                                                                  |
| An extension (no table of its own) that writes `#@ freshness.*`                      | Folded into its base's table: the narrowest window and bound, the strictest fallback                                          | Still folds, and warns `freshness-key-on-follower`; from 0.27.0 it fails the load                                                                                                                                    | Declare the freshness on the base, or give the extension its own `#(materialize)` table                                                   |
| Two sources that build the same SQL into one table, with different freshness         | Both carried the narrowest window and bound and the strictest fallback                                                        | **Changed:** each keeps its own on the build plan; a standalone run stamps the table with the declaration of the source whose `sourceID` sorts first. Warns `freshness-shared-table-mismatch` (`24h` and `1d` agree) | Give them the same `freshness.window`, `freshness.max` and `freshness.fallback`                                                           |
| `materialization.schedule` beside `materialization.freshness.fallback` and no window | Refused at publish                                                                                                            | **Looser:** allowed                                                                                                                                                                                                  | Nothing                                                                                                                                   |

#### New warnings, each failing the load from 0.27.0

| Code                                  | Fires on                                                                                                                                                                                                                                                                                                                                                                                                          |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `freshness-schedule-with-window`      | `materialization.schedule` together with any window: the package default, or one on a source, rollup or index. A schedule beside a source or package window is still refused at publish, as before                                                                                                                                                                                                                |
| `freshness-reader-fresher-than-input` | a stored table built from another with a shorter window, or with a window when that one has none. A link through a view, a named query or a rollup's join stays a warning from 0.27.0; reference and inlined joins are not links                                                                                                                                                                                  |
| `freshness-key-on-follower`           | a freshness key on a rollup, index or extension whose source has a stored table                                                                                                                                                                                                                                                                                                                                   |
| `freshness-shared-table-mismatch`     | sources sharing one table with different resolved freshness                                                                                                                                                                                                                                                                                                                                                       |
| `freshness-max-below-window`          | `freshness.max` shorter than the window a table takes from the package default or the table it follows, or a rollup's own window longer than the `freshness.max` it takes from its stored base. An extract whose `freshness.max` is shorter than the package default window used to fail the load (`extract-invalid`); it now warns, since before 0.26.0 a model file's `## freshness` window could stand between |
| `freshness-fallback-not-allowed`      | `freshness.fallback` on `#(index)`                                                                                                                                                                                                                                                                                                                                                                                |
| `materialization-key-unknown`         | a key under `materialization` in `publisher.json` other than `scope`, `schedule`, `freshness` and `queryMetadata`, and `materialization.freshness.max` (declare the bound on the table)                                                                                                                                                                                                                           |
| `freshness-key-unknown`               | a key in `materialization.freshness` other than `window` and `fallback` (`check` included), `refresh=` on `#(index)`, and a model file's `## freshness`                                                                                                                                                                                                                                                           |
| `freshness-max-below-schedule-gap`    | under a schedule, `freshness.max` (a stored table's or an extract's) shorter than the longest gap between firings                                                                                                                                                                                                                                                                                                 |

## 2. API clients and hosts

### `/status` per version

| Reads | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A version entry with `loaded: false` | Said nothing more: a version whose load failed read like one not loaded yet | Carries `notLoadedReason` (`not_requested`, `memory_unloaded`, `load_failed`, `bind_failed`, `archived`) and `notLoadedMessage`; so does `GET …/packages/{packageName}/status` | `not_requested`, `memory_unloaded`: loads on its next request. `load_failed`, `bind_failed`: the last attempt failed (`notLoadedMessage` says why); send requests with backoff, and the reason clears when one succeeds. `archived`: does not load. Read an unknown value as `load_failed` |
| A version entry's `status.loading` | **Breaking:** `true` on every version of a package while any of them published or loaded | `true` only for a load of that version, or of the whole package | Read `loading` per version |
| `loadErrors` for a version's rebind or manifest bind a transient error stopped | Merged into the package's one stale entry; the version named only in `message`; dropped once the version's copy was gone | **Breaking:** one entry per version, with `versionId`; kept without `stale` after the version stops serving, until it loads or binds again | Join on `versionId`, not on `message` |
| A held version missing from `environments` | Could mean its rows were not read yet, or that describing it threw | `versionsUnread` names the environment or package whose rows are not read; an entry that threw is listed with `describeError` | Treat a version missing where `versionsUnread` names it as unknown, not deleted |

### Freshness declaration values

| Field or value                                                                        | 0.25.x                                     | 0.26.0                                                         |
| ------------------------------------------------------------------------------------- | ------------------------------------------ | -------------------------------------------------------------- |
| Build plan `sources[].freshness`, `freshnessMaxSeconds` of sources that share a table | The folded value, the same on every sharer | Each source's own resolved value                               |
| Package `warnings[].code`                                                             |                                            | The nine codes above, each `warn`                              |
| `publisher_annotation_findings_total{code}`                                           |                                            | Counts `freshness-key-unknown` (a model file's `## freshness`) |

A host that stamps its manifest from the build plan now stamps each source's own declaration. For
a table two sources share with different freshness, the package warns
`freshness-shared-table-mismatch`.

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

- Search the package's model files for `## freshness` and `## materialization.freshness`, and move
  each key onto the tables or into `publisher.json`.
- Search for `#@ freshness` on a source that extends a stored source without its own
  `#(materialize)`: those keys warn now, and fail the load from 0.27.0.
- Load the package on 0.26.0 and read its `warnings` for the nine codes above; fix each before
  0.27.0, where they fail the load.
