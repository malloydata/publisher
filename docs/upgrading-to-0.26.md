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

Nothing yet.

## 2. API clients and hosts

### `/status` per version

| Reads | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A version entry with `loaded: false` | Said nothing more: a version whose load failed read like one not loaded yet | Carries `notLoadedReason` (`not_requested`, `memory_unloaded`, `load_failed`, `bind_failed`, `archived`) and `notLoadedMessage`; so does `GET …/packages/{packageName}/status` | `not_requested`, `memory_unloaded`: loads on its next request. `load_failed`, `bind_failed`: the last attempt failed (`notLoadedMessage` says why); send requests with backoff, and the reason clears when one succeeds. `archived`: does not load. Read an unknown value as `load_failed` |
| A version entry's `status.loading` | **Breaking:** `true` on every version of a package while any of them published or loaded | `true` only for a load of that version, or of the whole package | Read `loading` per version |
| `loadErrors` for a version's rebind or manifest bind a transient error stopped | Merged into the package's one stale entry; the version named only in `message`; dropped once the version's copy was gone | **Breaking:** one entry per version, with `versionId`; kept without `stale` after the version stops serving, until it loads or binds again | Join on `versionId`, not on `message` |
| A held version missing from `environments` | Could mean its rows were not read yet, or that describing it threw | `versionsUnread` names the environment or package whose rows are not read; an entry that threw is listed with `describeError` | Treat a version missing where `versionsUnread` names it as unknown, not deleted |

### HTTP statuses and request shapes

| Request | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A query (REST, MCP `execute_query`, a report tile) whose text names a source or query the model does not export in a join, or as the base of a source or query the text declares | `404`, `Query target is not queryable.` (a model with no gate: a `404` that says the source is off the surface) | Exactly the answer the same text gets naming a name the model does not declare: for a join, usually `400` with the compiler's `problems` (`Reference to undefined object '…'`). A `run:` target off the surface keeps its `404` | A client that read that `404` as "hidden" reads the answer for a missing name; the fix is the same, query what the model publishes ([discovery-and-access.md](discovery-and-access.md)) | #2558 |
| A query whose text declares a source, query, join, field or output column under the name of a source or query the model does not export | `400 Cannot redefine`, or a `404` or `403` | Answered: the name is the text's own | Nothing | #2558 |
| `/compile` and MCP `compile_model` at `append` scope naming a source or query the model does not export | Compiled against it (its schema, and with `includeSql` its SQL), or a `404` when a gate refused the caller | The compile result a name the model does not declare gets: `problems` with `Reference to undefined object '…'`, and no SQL. Scopes `file` and `package` are unchanged | Compile a hidden source at scope `file` or `package` | #2558 |

## 3. Operators

Nothing yet.

## 4. Check before you upgrade

1. If a client or test matches `Query target is not queryable.` on a query that joins a source,
   expect the compiler's `400` for a name the model does not publish
   ([section 2](#http-statuses-and-request-shapes)).
