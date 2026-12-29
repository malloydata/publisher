<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Releases from an older line

One file per release, `<version>.md`, each approved by the maintainer. It allows that one release, of
that one commit, and nothing else. With no file here, only `main` releases.
The conditions and the steps are in
[the release process](../../release-process.md#maintenance-patches-for-a-held-version-exception).

```markdown
---
date: 2026-01-31
line: 0.9
version: 0.9.5
commit: <the full sha of release/0.9's head>
why: A user cannot move to the current line yet
evidence: <the maintainer's approval, and the pull request>
---
```
