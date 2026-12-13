---
"@malloy-publisher/server": patch
---

A file-level gate note in an imported file is refused through every importer

**[fix] An importer's own `##` notes no longer hide an imported file's `##(authorize)`.** A file-level `##(authorize)`, a near-miss spelling of it, or a retired `##` route in an imported file is refused when an importer loads, including an importer that declares `##` notes of its own. Before, such an importer loaded without the refusal. The imported file is already refused when it loads on its own, so a package that loads today is unaffected unless it imports a model from outside the package.
