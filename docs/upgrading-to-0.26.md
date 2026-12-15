<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26

0.26.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): configuration and startup.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change.

## What 0.26.0 includes

Each row cites the pull request that made it. Until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue lists every merged
change, including those that need no action.

## 1. Package authors (models)

Nothing yet.

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| `includeHiddenFilesAndSources=true` on `GET …/models`, `GET …/models/{path}`, `GET …/entities` or `POST …/models/{path}/query` | Answered from every file and source, whoever sent it | `400`, its message naming `rest.includeHiddenFilesAndSources`, unless the server runs with that setting on. `false` or no value is answered from the surface, as before. `/status` reports the setting as `includeHiddenFilesAndSources` | A host that sends the flag (a gateway that passes it for a package's editors, an indexer reading `…/entities`) sets `PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true` on every server it reaches **before taking 0.26.0**, or those requests answer `400`; it keeps passing the flag only for the callers allowed to send it. A workspace scaffolded by 0.26.0 or later has `npm start` turn it on; one scaffolded earlier needs the flag added ([section 3](#configuration-and-startup)) | #2601 |

## 3. Operators

### Configuration and startup

- **`rest.includeHiddenFilesAndSources`** (`PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES`,
  `--rest-include-hidden-files-and-sources`, default off) is new. It decides whether the REST API
  accepts `includeHiddenFilesAndSources=true`, which lists, reads and queries what a package's
  `index.malloy` hides. Turn it on for an authoring server, or behind a gateway that admits the flag
  only for a package's editors. A workspace scaffolded by 0.26.0 or later has `npm start` and
  `reset` turn it on (`--rest-include-hidden-files-and-sources`). One scaffolded earlier keeps its
  scripts, and a rerun without `--force` leaves them as they are: add the flag to both scripts in
  its `package.json`, or set `PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true`, or its Console
  stops listing hidden files. The Console offers a hidden file's Code view, in the
  environment the server watches, only when it is on. See
  [discovery-and-access.md](discovery-and-access.md).

## 4. Check before you upgrade

1. **Find callers that send `includeHiddenFilesAndSources=true`** over REST (an editor's Code view
   behind a gateway, an indexer reading `…/entities`), and set
   `PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true` on every server they reach before taking
   0.26.0, or they answer `400`.
