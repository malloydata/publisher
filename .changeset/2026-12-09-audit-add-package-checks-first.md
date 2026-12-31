---
"@malloy-publisher/server": patch
---

Registering a package from a directory runs the publish checks before the package is served

**[fix] A package that `POST …/packages` refuses with a 400 (no `location`) is never served, not even briefly.** The publish checks (explores, persistence policy, load gates) now run on the loaded package before it is committed, as they already did for a publish from a location. Before, the package was served and announced to retrieval indexing until the refusal unloaded it.
