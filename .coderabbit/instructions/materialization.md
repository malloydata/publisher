---
id: materialization
paths:
  - "packages/server/src/service/materialization/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Standalone, the opt-in scheduler drives one-phase builds. Under a control plane the host drives
two-phase builds, the scheduler stays off and skips packages with a `manifestLocation`,
`forceRefresh` does nothing and `reseed` rebuilds (docs/materialization.md). Flag a change that lets
the scheduler or a local run act on a host-driven package. Deleting a materialization removes
records, not tables.
