---
"@malloy-publisher/server": minor
---

A hand-written `#(extract)` reads its origin's types and collations at load

**[breaking] A hand-written `#(extract)` is now described at its origin when its package loads, as a generated one already was, so the extract outcome rule decides it the same way.** With no generation bound, a finding of the origin's state fails the package's load. Those findings are `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported` and `extract-origin-incompatible`. With a generation bound, the extract keeps serving that generation with a warning, and its builds fail. An origin that cannot be reached never fails the load: with nothing bound, that extract alone is refused (409 `EXTRACT_REFUSED`), and with a generation bound it keeps serving it, warned. Before, a hand-written extract's types and collations were read only at build, so a new extract over a case-insensitive column loaded and then failed every build. `/status` now reports an extract refused by an origin-state finding as `refused`, with its `finding`, as its readers are refused.

**Who is affected:** packages with a hand-written extract whose origin column needs an acknowledgement, such as a case-insensitive column with no `#(column) compare="exact"`, or a numeric with no precision. **What to do:** fix the line the load error names; see docs/extracts.md, "Findings". A chained extract, which reads another extract's copy, is not described.
