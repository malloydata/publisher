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

### A joined query-shaped source's own stages are judged

A query answered from a stored table that joins a query-shaped source that is not stored itself
(`join_one: q is picks -> { group_by: id, region } on id = q.id`) runs that source's query when the
table is read. The check of what a result orders and groups by now judges that query's stages as it
judges any other stage: its `group_by:`, its ordering and its conditions. Before, it read only the
columns the query passed through, so a string the joined source groups, orders or compares inside
its own stages was never judged. Answers do not change. Such a query is answered from the stored
table only when its stored tables compare those strings as their sources do, and otherwise live,
which costs more warehouse compute.

| Written | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A stored source joined to a query-shaped source that is not stored, whose stages group, order or compare a string | Served from the stored table without judging the joined source's stages | Served from the stored table only when those strings compare as the source's do; otherwise answered live, with the same answer | Nothing. To serve it from a table, materialize the joined source too, or keep strings out of its stages |
| The same join, whose stages compare no string | Served from the stored table | Unchanged | Nothing |
| An `#(extract)` whose query reads such a join over a stored table, and whose stages group, order or compare a string the stored table does not compare as its source does | Built from the stored table | Its build fails, as one no leg answers ([extracts.md](extracts.md)); an extract never reads its origin instead. Under a host's run, the generation already bound keeps serving until it expires. Under a standalone run, its manifest has no entry for the extract, so once the run commits the extract awaits a build: its readers get 409 `SOURCE_REFUSED` (`load-table-unbuilt`) until a build succeeds | Materialize the joined source too, or keep strings out of its stages |

## 2. API clients and hosts

Nothing yet.

## 3. Operators

Nothing yet.
