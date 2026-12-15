---
id: sdk
paths:
  - "packages/sdk/**"
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

Published as `@malloy-publisher/sdk` and embedded by other applications. Removing or renaming an
export or prop, or changing a default, is breaking; the old one stays, marked `@deprecated`. Flag
the dashboard, explorer or renderer imported into `client-entry.ts` or `text-entry.ts`, and data
fetching that skips `useQueryWithApiError`/`useMutationWithApiError` or drops the query's `signal`.

Package markdown is rendered through `Prose` (raw HTML off, images as alt text, links
scheme-checked), never with a markdown library directly, and a `message` handler checks
`event.source`.
