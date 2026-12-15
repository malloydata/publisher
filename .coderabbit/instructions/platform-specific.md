---
id: platform-specific
paths:
  - "packages/server/src/**/*.ts"
  - "packages/cli/**"
  - "packages/create-malloy-package/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

The macOS and Windows suites do not run on pull requests. Code that builds paths by hand, uses
`path.sep` or a backslash, compares file names case-sensitively, turns paths into `file://` URLs,
handles signals or uids, or creates symlinks is read for those platforms too, and the pull request
says whether it ran there (the `cross-platform` label runs them).
