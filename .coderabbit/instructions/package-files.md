---
id: package-files
paths:
  - "packages/server/src/service/package_sources/**"
  - "packages/server/src/service/versions/**"
  - "packages/server/src/service/environment/environment.ts"
  - "packages/server/src/service/skills/**"
  - "packages/server/src/storage/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

A file read through a path an author controls is resolved as the kernel resolves it, opened once
without following a link, and refused with one fixed message that names no path and is the same
whether or not the target exists; `publisher.json` is written through a temp file and a rename,
never through a link; a zip entry that is a symlink is refused (docs/security-posture.md).

A new file or directory the server writes under its root, or a new multi-step publish, delete or
run, is listed in docs/local-state.md with its owner and whether it is safe to delete, and has a
crash recovery: a version's row is what makes its folder real, folders are write-once, and nothing
half-made is served.

Serving a new kind of file over a skills route or tool is a disclosure: the exclusion list
(`.skillignore`, dotfiles, `node_modules/`, `.malloy`, `CLAUDE.md`, `AGENTS.md`, `publisher.json`)
holds.
