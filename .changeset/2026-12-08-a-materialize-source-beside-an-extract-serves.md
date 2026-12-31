---
"@malloy-publisher/server": patch
---

A `#(materialize)` source answers from its table when its file declares an extract, or an extract reads it

A model that read a file declaring an `#(extract)` (its own file, or one it imports) had no served copy, so a `#(materialize)` source in it built its table but every query answered live, with nothing in the path report's `considered`. The served copy now starts from each such file as the package's compile reads it, with the extract's target answered from its stored copy, so the source answers from its table and the target still never answers live.
