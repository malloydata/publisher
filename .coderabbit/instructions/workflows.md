---
id: workflows
paths:
  - ".github/workflows/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

A workflow on `pull_request_target` or `workflow_run` holds a write token: flag one that checks out
or runs a pull request's code. Flag broad `permissions:` and a third-party action not pinned to a
full commit SHA.
