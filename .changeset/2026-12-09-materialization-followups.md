---
"@malloy-publisher/server": minor
---

Stricter `#(extract)` keys, and follow-up fixes to extracts and stored tables

**[change] A key written under an `#(extract)` key that takes one value fails the load.** `refresh.extra="x"`, or any key written under `into=`, `refresh=`, `watermark=`, `merge_key=`, `lookback=`, `freshness.window=` or `freshness.max=`, was read silently and did nothing. It now fails the load as `extract-unknown-key`, naming the key as written: `refresh.extra= is not read on #(extract): refresh= takes one value, not keys of its own`.

**What to do.** Remove the key the message names. A package that loaded before and now fails has such a key; nothing it did changes when it is removed.
