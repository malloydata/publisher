<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Changesets

A file here gives a change a narrative release note. It is optional: every PR
that changes shipped code is in the next release whether or not it has one, listed
by its title. [RELEASING.md](../RELEASING.md) says when to write one and how.

Name the file `<date>-<short-title>.md`, dated the day you write it, such as
`2026-12-02-sql-server-connections.md`, so this directory sorts by date. A
changeset that has shipped is never read again, so old ones can be deleted in
any PR.

```md
---
"@malloy-publisher/server": patch
---

The title: what changed, for a user

The note: what they will notice, what to do, where the docs are.
```

A breaking change ends its changeset with an `## Upgrading` section: its rows
in the upgrade guide, which the release builds at the top of its notes.
RELEASING.md, "Landing a breaking change", has the format.
