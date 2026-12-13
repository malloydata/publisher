---
id: workflows
paths:
  - ".github/workflows/**"
  - ".github/actions/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

A workflow on `pull_request_target` or `workflow_run` holds a write token: flag one that checks out
or runs a pull request's code. Flag broad `permissions:` and a third-party action not pinned to a
full commit SHA.

.github/workflows/CONTEXT.md holds the rules the YAML does not show: a required check also runs on
`merge_group` and has no path filter; a job with secrets, an OIDC token, publishing or
`pull_request_target` stays off the donated runners; every `bun install` goes through
`scripts/ci-install-with-retry.sh`; every job has `timeout-minutes`; `release.yml` and
`docker-image.yml` are named in trust policies outside the repository, so renaming them breaks
publishing and signing.
