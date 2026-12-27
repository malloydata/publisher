---
"@malloy-publisher/server": patch
---

A reload keeps a manifest PATCH that lands during it, and never brings back a deleted package

A reload of a package installed from a `location` reinstalls it and keeps the manifest it binds. It read that `manifestLocation` before taking the package lock and applied it after. A PATCH of `manifestLocation` that landed between the two was undone, and the package went back to the previous manifest's tables until the next PATCH. A package deleted between the two was installed again. The reload now reads the package under the lock it swaps under: it keeps the manifest the package binds at that moment, and it answers 404 for a package that has been deleted.
