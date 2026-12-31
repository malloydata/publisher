---
"@malloy-publisher/server": patch
---

A stored source declared after an emoji is read from its table

**[fix] A `#(materialize)` source is built and read with an emoji above it in its file.** When a model file held an emoji, or another character outside Unicode's basic plane, a `#(materialize)` source declared after it was built but answered live, with the warning `served-copy-not-served`. A stored source built on another one was not built (`materialize-not-built`). Results were correct, only slower. **What to do:** nothing. A table that is already built keeps its name and is read from now on, and a source that was not built is built by the next run. One limit stays: a source with more such characters above it than its own declaration has characters still does not read its table. It is answered live, or refused with `load-table-withdrawn` when it sets `freshness.fallback="refuse"`.
