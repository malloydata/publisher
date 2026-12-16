<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses and response fields.
3. [Operators](#3-operators): configuration, startup and metrics.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## 1. Package authors (models)

### Refresh and status (freshness design v1)

0.26.0 carries freshness design v1 ([freshness](freshness.md)): its new load failures warn in
0.26.0 and fail the load in 0.27.0.

| Written                                                                                                                                | 0.25.x                                                                                                         | 0.26.0                                                                                                                                                                                                                                                                                                                                                                                                                                                | What to do                                                                                                                  |
| -------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `materialization.schedule` in `publisher.json` with `scope` `package` (the default)                                                    | Fails a publish; a published version loads with a warning, and the scheduler skips it                          | Loads and fires: a schedule holds in either scope. Under scope `package` it fires once, for the newest active version, since the versions share their tables                                                                                                                                                                                                                                                                                          | Nothing. A `"scope": "version"` added only to satisfy the old rule can stay or go                                           |
| A schedule beside `freshness.fallback` or `freshness.max` and no window (on the package or a source)                                   | Fails a publish                                                                                                | Allowed. Under a schedule `freshness.max` is optional and has no default bound                                                                                                                                                                                                                                                                                                                                                                        | Nothing                                                                                                                     |
| A table built only from the package's own stored tables, due (past its window, or on a scheduled fire) while none of them has new data | Rebuilt                                                                                                        | Skipped, and rebuilt when one of its inputs next advances. Status reports the skip as `lastSkipReason: inputs_unchanged`. In 0.26.0 this is narrow: in windows mode a table is skipped only when none of its inputs is rebuilt in that run, and under a schedule every input is rebuilt, so nothing built over them is skipped. A run that names a table and forces it always rebuilds that table. It becomes useful with `freshness.check` in 0.27.0 | Nothing. A reader that also reads a warehouse table of its own is still rebuilt                                             |
| `#(index)` on a dimension over a live source (one that reads no stored table)                                                          | Re-read at an index build (load, reload, restart, or a bind of new data) once its stored read was 24 hours old | Re-read on its own `freshness.window`, else the package default window, else once the package schedule has fired, else every 24 hours. The first request after it is due triggers the re-read, behind the index that keeps answering                                                                                                                                                                                                                  | Nothing. A package default window or schedule now sets how often live-source dimensions are read again: check its read cost |

## 2. API clients and hosts

### `/status` per version

| Reads | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A version entry with `loaded: false` | Said nothing more: a version whose load failed read like one not loaded yet | Carries `notLoadedReason` (`not_requested`, `memory_unloaded`, `load_failed`, `bind_failed`, `archived`) and `notLoadedMessage`; so does `GET …/packages/{packageName}/status` | `not_requested`, `memory_unloaded`: loads on its next request. `load_failed`, `bind_failed`: the last attempt failed (`notLoadedMessage` says why); send requests with backoff, and the reason clears when one succeeds. `archived`: does not load. Read an unknown value as `load_failed` |
| A version entry's `status.loading` | **Breaking:** `true` on every version of a package while any of them published or loaded | `true` only for a load of that version, or of the whole package | Read `loading` per version |
| `loadErrors` for a version's rebind or manifest bind a transient error stopped | Merged into the package's one stale entry; the version named only in `message`; dropped once the version's copy was gone | **Breaking:** one entry per version, with `versionId`; kept without `stale` after the version stops serving, until it loads or binds again | Join on `versionId`, not on `message` |
| A held version missing from `environments` | Could mean its rows were not read yet, or that describing it threw | `versionsUnread` names the environment or package whose rows are not read; an entry that threw is listed with `describeError` | Treat a version missing where `versionsUnread` names it as unknown, not deleted |

### Freshness fields

| Field                                                                         | 0.25.x              | 0.26.0                                                                                                      |
| ----------------------------------------------------------------------------- | ------------------- | ----------------------------------------------------------------------------------------------------------- |
| Serve verdicts and `materializationSummary` items (package status, `/status`) | No freshness fields | `freshnessWindow`, `freshnessOrigin`, `freshnessState`, `nextDueAt`, `lastSkipReason` on each planned table |

## 3. Operators

Nothing yet.
