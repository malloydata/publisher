---
"@malloy-publisher/server": patch
---

`get_context` no longer gives an undocumented extension its parent's `#(doc)`

**[fix] A source that extends or renames another and writes no annotation of its own reports no doc of its own.** Malloy copies the parent's notes onto such a source, so `get_context` described, say, `open_orders is orders extend { where: status = 'open' }` with `orders`' "Every order, one row each.", on its card and in the package index. A note now counts as a source's own only when it is written above that source's own statement; one written above a statement that defines several sources is still each one's. A source with its own annotation was already right. **What to do:** document an extension with a `#(doc)` of its own where it needs one.

Fixes #1497
