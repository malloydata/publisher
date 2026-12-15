---
id: docs
paths:
  - "docs/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Docs are where plans and designs for implementation are written, as well as user documentation. For
a plan or design: check its claims about current behavior against the code at this commit, that its
status line is accurate, and that it agrees with the docs and contracts it cites (RELEASING.md's
breaking rules, api-doc.yaml); flag a step that would break a shipped contract without saying so,
and a decision left open that the plan depends on. For user documentation: flag behavior it
describes that the code does not have.
