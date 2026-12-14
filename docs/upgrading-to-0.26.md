<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

This guide lists, by who has to act, each change in 0.26.0 that a package author, an API client or
an operator can observe. It grows as changes merge.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Every row below cites the pull request that made it: #2540.

## 1. Package authors (models)

### Two stored sources of one build that a query reads in conflict are refused (#2540)

Two sources that compile to the same SQL share one Malloy build key. Publisher files one table
under that key. When the two are bound to different tables (placed apart by `name=`, for example),
or one is bound and the other is refused, there is no single table to file. In 0.25.0 the first
source in plan order filled the key, so a query that reached the other one by its build key read
that first source's table.

| Written | 0.25.0 | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A query that reaches, by the shared build key, a stored source whose twin of the same build is bound to another table, or is refused, and whose answer is not that table itself | Read the table of the first source in plan order | **Stricter:** refused with 409 `SOURCE_REFUSED`, with the new finding code `load-table-key-conflict` (two manifest entries claim the table's compiler key; the host must send one), before any statement runs. A build alone does not clear it | Give the two sources one `name=`, so they share one table, or query the source whose table answers. A query answered from a source's own table, and one that never reads the shared key, is answered as before |
| Two stored sources of one build, one bound and one not built, with the unbuilt one's `freshness.fallback` left at `live` | Answered | Answered as before: a stored table equals live | Nothing |
| Two stored sources of one build where one keeps the build's own address (no `name=`) and the other is placed apart | A query reached by the build key read the address-keeper's table | The same: the address-keeper's own query, and a twin reached by the key, read its table | Nothing |
