---
id: lint-baselines
paths:
  - "packages/server/materialization_allowlists.mjs"
  - "packages/server/driveless_file_url_baseline.mjs"
  - ".trivyignore.yaml"
  - "eslint.config.mjs"
  - "packages/*/eslint.config.mjs"
  - "packages/*/src/**"
  - "scripts/ci/docs-only.mjs"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Allowlists and baselines only shrink. A diff that adds to an allowlist or baseline here, to
`CHECKED_DOCS`, an inline `eslint-disable` for a `publisher/*` rule, or a `.trivyignore.yaml` entry
without an `expired_at` and a stated compensating control, says why the rule cannot be kept. CI
passes these by design, so the review is the only check.
