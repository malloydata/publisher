<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is expected to carry freshness design v1 ([freshness](freshness.md)). This guide lists each
behaviour change by who has to act. It is filled in as the changes merge.

## 1. Package authors (models)

### Refresh and status (freshness design v1)

| Written                                                                                                                                | 0.25.x                                                                                                         | 0.26.0                                                                                                                                                                                                                               | What to do                                                                                                                  |
| -------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------- |
| `materialization.schedule` in `publisher.json` with `scope` `package` (the default)                                                    | Fails a publish; a published version loads with a warning, and the scheduler skips it                          | Loads and fires: a schedule holds in either scope                                                                                                                                                                                    | Nothing. A `"scope": "version"` added only to satisfy the old rule can stay or go                                           |
| A schedule beside `freshness.fallback` or `freshness.max` and no window (on the package or a source)                                   | Fails a publish                                                                                                | Allowed. Under a schedule `freshness.max` is optional and has no default bound                                                                                                                                                       | Nothing                                                                                                                     |
| A table built only from the package's own stored tables, due (past its window, or on a scheduled fire) while none of them has new data | Rebuilt                                                                                                        | Skipped, and rebuilt when one of its inputs next advances. Status reports the skip as `lastSkipReason: inputs_unchanged` (name pending)                                                                                              | Nothing. A reader that also reads a warehouse table of its own is still rebuilt                                             |
| `#(index)` on a dimension over a live source (one that reads no stored table)                                                          | Re-read at an index build (load, reload, restart, or a bind of new data) once its stored read was 24 hours old | Re-read on its own `freshness.window`, else the package default window, else once the package schedule has fired, else every 24 hours. The first request after it is due triggers the re-read, behind the index that keeps answering | Nothing. A package default window or schedule now sets how often live-source dimensions are read again: check its read cost |

## 2. API clients and hosts

| Field                                                                         | 0.25.x              | 0.26.0                                                                                                                                                                        |
| ----------------------------------------------------------------------------- | ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Serve verdicts and `materializationSummary` items (package status, `/status`) | No freshness fields | `freshnessWindow`, `freshnessOrigin`, `freshnessState`, `nextDueAt`, `lastSkipReason` on each planned table. All five names are pending sign-off and may change before 0.26.0 |
