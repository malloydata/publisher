---
"@malloy-publisher/server": minor
---

`detail.legacyReason` is removed from an extract's `409 SOURCE_REFUSED`

**[breaking]** 0.25.0 folded `EXTRACT_AWAITING_BUILD`, `EXTRACT_REFUSED` and `EXTRACT_EXPIRED` into `409 SOURCE_REFUSED` and kept the old reason on the body's `detail.legacyReason` (v1 `details.legacyReason`, MCP `details.detail.legacyReason`) for one minor. That field is gone; the body has no `detail`. **What to do:** branch on `finding.code` and the `extract` object: `load-table-unbuilt` with an `extract` is an extract not built here (worth one retry on another replica), the extract's own `extract-*` code is one refused when the package loaded, and `load-table-expired` is one past its freshness bound. The eval skills' scripts no longer read the field; they still read a pre-0.25 top-level `EXTRACT_*` reason. See [docs/upgrading-to-0.26.md](../docs/upgrading-to-0.26.md).
