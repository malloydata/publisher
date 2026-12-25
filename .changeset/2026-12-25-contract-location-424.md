---
"@malloy-publisher/server": patch
---

A `contractLocation` that cannot be used answers 424, and `contractHash` is accepted

**[breaking] A publish, manifest bind or reload that names a `contractLocation` this server cannot use answers 424 instead of 400, with the same `reason`: `CONTRACT_UNREADABLE` or `CONTRACT_LOCATION_NOT_ALLOWED`.** An `https://` link other than a plain Azure blob URL is now `CONTRACT_LOCATION_NOT_ALLOWED` too. A malformed location is still a 400. **What to do:** branch on `reason`, not on the status.

A manifest bind also accepts `contractHash`, which it refused as an unknown field. No route checks it yet. An `https://` link sent with one is ignored, as if no contract were named, and a warning is logged.
