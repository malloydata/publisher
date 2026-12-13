---
id: malloy-version
paths:
  - "package.json"
  - "packages/*/package.json"
  - "patches/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

When the diff changes the `@malloydata/*` version (Publisher pins the compiler and every `db-*`
connection together), compare the old and new versions in malloydata/malloy: the GitHub releases and
`CHANGELOG.md` between the two `vX.Y.Z` tags (breaking entries are marked `*`) and the compare view.
Give a heads-up, labelled Follow-up and never blocking, for each change that can reach a Publisher
user: new syntax or reserved words; compiler or SQL changes for a dialect Publisher serves; an
experimental feature (`##! experimental.<name>`) promoted, renamed or removed; annotations or render
tags parsed differently; a deprecated API Publisher calls; and anything that makes a package that
loaded on the old version fail or warn on the new one, which RELEASING.md counts as breaking. A
patch in `patches/` names the old version and needs regenerating or dropping.
