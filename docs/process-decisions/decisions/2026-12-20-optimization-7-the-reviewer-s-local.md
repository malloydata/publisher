---
date: 2026-12-20
---

2026-12-20, optimization 7: the reviewer's local checks are derived from the diff (drift,
typecheck and lint always; the specs it touches; each changed module's own spec; the specs
importing a changed module, one hop out). `review-tier.mjs --run` runs them and writes the result
block the marker carries; the merge check derives the list again at the pinned sha and refuses a
block that differs or records a failure. A low-tier PR merges on the block alone.
