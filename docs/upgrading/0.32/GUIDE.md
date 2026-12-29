<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.32

0.32.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a run now builds.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, the store, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

**Upgrade every server to 0.31.3 or later first.** It is the oldest release that opens a store that
0.32.0 has opened.

If you skip 0.31, read the [0.31 guide](../../upgrading-to-0.31.md) first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. A row marked "(additive)" is not a breaking change.

## 1. Package authors (models)

| Situation | 0.31.x | 0.32.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: authors -->

The annotation mistakes that 0.31.x said 0.32.0 would refuse still only warn. Make the change that each
warning names before the release that refuses it:

- **From 0.33.0:** a given's helper text in an old form (`#(description="…")`, `#(description) …`,
  `# description="…"`); `#(markdown)` on a source, a named query or a given; a near miss of a route, such as
  `#(docs)` or `#(clasification)`; `#(classification)` or `#(carries)` where nothing reads it; and a word such
  as `#(pii)`.
- **From 1.0.0:** `#(agent-hidden)`.

For `#(classification)`, `#(carries)` and words such as `#(pii)`, 0.33.0 fails the load, versions already
published included. For the others the named release refuses a new publish, and a published version keeps
loading.

## 2. API clients and hosts

| Situation | 0.31.x | 0.32.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: clients -->

## 3. Operators

| Situation | 0.31.x | 0.32.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: operators -->

The first start on 0.32.0 lists every stored version again, and plans its stored tables again, before the
server is ready, so it takes longer than usual. It does this from the saved models and compiles no model
file, and later starts take the usual time. Meanwhile `GET /health/liveness` answers 200 and `GET /health/readiness` answers 503, so a
startup limit that waits for readiness has to allow for it.

### Rolling back

**You started 0.31.2 or older on the store by mistake, and it refused.** The store is unchanged: start 0.31.3 or
0.32.0 on it. Do not use `--initialize-storage`, although that release's own message offers it: it discards what
was created through the API.

Roll back to 0.31.3 or a later 0.31.x, with the same `store.secretsKey`. That release reads the
encrypted secrets, but stores each secret written while it runs as plaintext, until 0.32.0 starts again and
encrypts it.

What else changes when you go back:

<!-- rollback -->

## 4. Check before you upgrade

Read the rows above that apply to you, then check:

<!-- checks -->
