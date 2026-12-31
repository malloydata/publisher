---
"@malloy-publisher/server": patch
---

A package put back on its own store after a refused bind no longer names the refused manifest

When a bind of a host manifest was refused after it had moved the package, and the package had bound no manifest before, it was put back on the tables this server's own store holds. Its status then read `bound` but still named the refused manifest in `boundManifestUri` and `boundManifestDigest`, so a host confirming a bind by digest could take the refused build as bound. A bind of the store's tables now clears both: the package reports `bound` with no manifest.
